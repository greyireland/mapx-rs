mod redis_store;

pub use redis_store::RedisStore;

use std::borrow::Borrow;
use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use dashmap::DashMap;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{Error, Key};

const CHANNEL_CAP: usize = 10_000;
const OP_SET: &str = "set";
const OP_DEL: &str = "del";

pub trait PubSubStore: Send + Sync + 'static {
    fn set(&self, key: &str, value: &str) -> impl Future<Output = Result<(), Error>> + Send;
    fn del(&self, key: &str) -> impl Future<Output = Result<(), Error>> + Send;
    fn load_all(&self) -> impl Future<Output = Result<Vec<(String, String)>, Error>> + Send;
    fn publish(&self, topic: &str, msg: &str) -> impl Future<Output = Result<(), Error>> + Send;
    fn subscribe(
        &self,
        topic: &str,
    ) -> impl Future<Output = Result<mpsc::Receiver<String>, Error>> + Send;
}

impl<S: PubSubStore> PubSubStore for Arc<S> {
    fn set(&self, key: &str, value: &str) -> impl Future<Output = Result<(), Error>> + Send {
        S::set(self, key, value)
    }
    fn del(&self, key: &str) -> impl Future<Output = Result<(), Error>> + Send {
        S::del(self, key)
    }
    fn load_all(&self) -> impl Future<Output = Result<Vec<(String, String)>, Error>> + Send {
        S::load_all(self)
    }
    fn publish(&self, topic: &str, msg: &str) -> impl Future<Output = Result<(), Error>> + Send {
        S::publish(self, topic, msg)
    }
    fn subscribe(
        &self,
        topic: &str,
    ) -> impl Future<Output = Result<mpsc::Receiver<String>, Error>> + Send {
        S::subscribe(self, topic)
    }
}

#[derive(Serialize, Deserialize)]
pub struct Item<V> {
    #[serde(rename = "Op")]
    pub op: String,
    #[serde(rename = "Key")]
    pub key: String,
    #[serde(rename = "Val")]
    pub val: Option<V>,
}

enum Msg<V> {
    Item(Item<V>),
    Shutdown,
}

pub struct SyncMap<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    inner: Arc<DashMap<K, V>>,
    tx: mpsc::Sender<Msg<V>>,
    handle: Mutex<Option<JoinHandle<()>>>,
    cancel: CancellationToken,
}

impl<K, V> SyncMap<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub async fn new(client: redis::Client, key: &str, is_pub: bool) -> Result<Self, Error> {
        Self::with_store(RedisStore::new(client, key).await?, key, is_pub).await
    }

    pub async fn with_store(
        store: impl PubSubStore,
        key: &str,
        is_pub: bool,
    ) -> Result<Self, Error> {
        let inner = Arc::new(DashMap::new());
        let topic = format!("{key}_topic");

        load(&store, &inner, key).await?;

        let store = Arc::new(store);
        let cancel = CancellationToken::new();

        if !is_pub {
            let sub_rx = store.subscribe(&topic).await?;
            tokio::spawn(handle_sync(
                Arc::clone(&inner),
                sub_rx,
                cancel.clone(),
                topic.clone(),
            ));
        }

        let (tx, rx) = mpsc::channel(CHANNEL_CAP);
        let handle = tokio::spawn(fsync(store, rx, is_pub, topic));

        Ok(Self {
            inner,
            tx,
            handle: Mutex::new(Some(handle)),
            cancel,
        })
    }

    pub fn set(&self, key: K, val: V) {
        let sk = key.to_key();
        self.inner.insert(key, val.clone());
        let msg = Msg::Item(Item {
            op: OP_SET.to_string(),
            key: sk,
            val: Some(val),
        });
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(msg) {
            warn!("syncmap ch full, drop set");
        }
    }

    pub fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.get(key).map(|r| r.value().clone())
    }

    pub fn has<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.contains_key(key)
    }

    pub fn del<Q>(&self, key: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let Some((k, _)) = self.inner.remove(key) else {
            return;
        };
        let msg = Msg::Item(Item {
            op: OP_DEL.to_string(),
            key: k.to_key(),
            val: None,
        });
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(msg) {
            warn!("syncmap ch full, drop del");
        }
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn items(&self) -> HashMap<K, V> {
        self.inner
            .iter()
            .map(|r| (r.key().clone(), r.value().clone()))
            .collect()
    }

    pub async fn close(&self) {
        let handle = self.handle.lock().unwrap().take();
        let Some(handle) = handle else {
            return;
        };
        let _ = self.tx.send(Msg::Shutdown).await;
        let _ = handle.await;
        self.cancel.cancel();
    }
}

async fn load<K, V>(
    store: &impl PubSubStore,
    inner: &DashMap<K, V>,
    key: &str,
) -> Result<(), Error>
where
    K: Key,
    V: DeserializeOwned,
{
    let start = Instant::now();
    let pairs = store.load_all().await?;
    for (k, v) in pairs {
        let key_k = match K::from_key(&k) {
            Ok(key_k) => key_k,
            Err(e) => {
                warn!(err = %e, key = k, "decode key err");
                continue;
            }
        };
        match serde_json::from_str(&v) {
            Ok(val) => {
                inner.insert(key_k, val);
            }
            Err(e) => warn!(err = %e, key = k, "unmarshal err"),
        }
    }
    info!(key, count = inner.len(), time = ?start.elapsed(), "load map finish");
    Ok(())
}

async fn handle_sync<K, V>(
    inner: Arc<DashMap<K, V>>,
    mut rx: mpsc::Receiver<String>,
    cancel: CancellationToken,
    topic: String,
) where
    K: Key,
    V: DeserializeOwned + Send + Sync + 'static,
{
    info!(topic, "start subscribe");
    loop {
        let data = tokio::select! {
            _ = cancel.cancelled() => return,
            data = rx.recv() => match data {
                Some(data) => data,
                None => return,
            },
        };
        let item: Item<V> = match serde_json::from_str(&data) {
            Ok(item) => item,
            Err(e) => {
                warn!(err = %e, data, "unmarshal err");
                continue;
            }
        };
        let key_k = match K::from_key(&item.key) {
            Ok(key_k) => key_k,
            Err(e) => {
                warn!(err = %e, key = item.key, "decode key err");
                continue;
            }
        };
        match item.op.as_str() {
            OP_SET => {
                let Some(val) = item.val else {
                    warn!(key = item.key, "set without val");
                    continue;
                };
                inner.insert(key_k, val);
            }
            OP_DEL => {
                inner.remove(&key_k);
            }
            _ => warn!(op = item.op, "unknown op"),
        }
    }
}

async fn fsync<V>(
    store: impl PubSubStore,
    mut rx: mpsc::Receiver<Msg<V>>,
    is_pub: bool,
    topic: String,
) where
    V: Serialize + Send + Sync + 'static,
{
    while let Some(msg) = rx.recv().await {
        let item = match msg {
            Msg::Item(item) => item,
            Msg::Shutdown => return,
        };
        match item.op.as_str() {
            OP_SET => {
                let buf = match serde_json::to_string(&item.val) {
                    Ok(buf) => buf,
                    Err(e) => {
                        warn!(err = %e, key = item.key, "marshal err");
                        continue;
                    }
                };
                if let Err(e) = store.set(&item.key, &buf).await {
                    warn!(err = %e, key = item.key, "set err");
                    continue;
                }
            }
            OP_DEL => {
                if let Err(e) = store.del(&item.key).await {
                    warn!(err = %e, key = item.key, "del err");
                    continue;
                }
            }
            _ => continue,
        }
        if is_pub {
            let buf = match serde_json::to_string(&item) {
                Ok(buf) => buf,
                Err(e) => {
                    warn!(err = %e, key = item.key, "marshal err");
                    continue;
                }
            };
            if let Err(e) = store.publish(&topic, &buf).await {
                warn!(err = %e, key = item.key, "publish err");
            }
        }
    }
}
