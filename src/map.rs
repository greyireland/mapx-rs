use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Instant;

use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use dashmap::DashMap;
use serde::de::DeserializeOwned;
use serde::Serialize;
use tracing::{info, warn};

use crate::kv::{RedbStore, Store};
use crate::{Error, Key};

const CHANNEL_CAP: usize = 10_000;

enum Op<V> {
    Set { key: String, val: V },
    Del { key: String },
    Shutdown,
}

pub struct Map<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + 'static,
{
    inner: Arc<DashMap<K, V>>,
    tx: Sender<Op<V>>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl<K, V> Map<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + 'static,
{
    pub fn new(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::with_store(RedbStore::new(path, true)?)
    }

    pub fn with_store(store: impl Store) -> Result<Self, Error> {
        let inner = Arc::new(DashMap::new());
        load(&store, &inner)?;

        let (tx, rx) = bounded(CHANNEL_CAP);
        let handle = std::thread::spawn(move || flusher(store, rx));

        Ok(Self {
            inner,
            tx,
            handle: Mutex::new(Some(handle)),
        })
    }

    pub fn set(&self, key: K, val: V) {
        let sk = key.to_key();
        self.inner.insert(key, val.clone());
        let op = Op::Set { key: sk, val };
        if let Err(TrySendError::Full(_)) = self.tx.try_send(op) {
            warn!("map ch full, drop set");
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
        let op = Op::Del { key: k.to_key() };
        if let Err(TrySendError::Full(_)) = self.tx.try_send(op) {
            warn!("map ch full, drop del");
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

    pub fn close(&self) {
        let Some(handle) = self.handle.lock().unwrap().take() else {
            return;
        };
        let _ = self.tx.send(Op::Shutdown);
        let _ = handle.join();
    }
}

impl<K, V> Drop for Map<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + 'static,
{
    fn drop(&mut self) {
        self.close();
    }
}

const BATCH_MAX: usize = 1000;

fn flusher<V: Serialize>(store: impl Store, rx: Receiver<Op<V>>) {
    loop {
        let first = match rx.recv() {
            Ok(op) => op,
            Err(_) => return,
        };
        let mut shutdown = matches!(first, Op::Shutdown);
        let mut batch = Vec::new();
        if !shutdown {
            batch.push(first);
        }
        while !shutdown && batch.len() < BATCH_MAX {
            match rx.try_recv() {
                Ok(Op::Shutdown) => shutdown = true,
                Ok(op) => batch.push(op),
                Err(_) => break,
            }
        }
        flush_batch(&store, batch);
        if shutdown {
            return;
        }
    }
}

fn flush_batch<V: Serialize>(store: &impl Store, batch: Vec<Op<V>>) {
    let mut merged: HashMap<String, Option<Vec<u8>>> = HashMap::new();
    for op in batch {
        match op {
            Op::Set { key, val } => match serde_json::to_vec(&val) {
                Ok(buf) => {
                    merged.insert(key, Some(buf));
                }
                Err(e) => warn!(err = %e, key, "marshal err"),
            },
            Op::Del { key } => {
                merged.insert(key, None);
            }
            Op::Shutdown => {}
        }
    }
    if merged.is_empty() {
        return;
    }
    let mut sets = Vec::new();
    let mut dels = Vec::new();
    for (key, val) in merged {
        match val {
            Some(buf) => sets.push((key.into_bytes(), buf)),
            None => dels.push(key.into_bytes()),
        }
    }
    if let Err(e) = store.apply(&sets, &dels) {
        warn!(err = %e, sets = sets.len(), dels = dels.len(), "flush batch err");
    }
}

fn load<K, V>(store: &impl Store, inner: &DashMap<K, V>) -> Result<(), Error>
where
    K: Key,
    V: DeserializeOwned,
{
    let start = Instant::now();
    let pairs = store.scan_prefix(b"")?;
    for (k, v) in pairs {
        let raw = String::from_utf8_lossy(&k);
        let key = match K::from_key(&raw) {
            Ok(key) => key,
            Err(e) => {
                warn!(err = %e, key = %raw, "decode key err");
                continue;
            }
        };
        match serde_json::from_slice(&v) {
            Ok(val) => {
                inner.insert(key, val);
            }
            Err(e) => warn!(err = %e, key = %raw, "unmarshal err"),
        }
    }
    info!(count = inner.len(), time = ?start.elapsed(), "load map");
    Ok(())
}
