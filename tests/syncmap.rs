#![cfg(feature = "sync")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;

use mapx::syncmap::{PubSubStore, SyncMap};
use mapx::Error;

#[derive(Default)]
struct MockStore {
    data: Mutex<HashMap<String, String>>,
    subs: Mutex<Vec<mpsc::Sender<String>>>,
}

impl PubSubStore for MockStore {
    async fn set(&self, key: &str, value: &str) -> Result<(), Error> {
        self.data
            .lock()
            .unwrap()
            .insert(key.to_string(), value.to_string());
        Ok(())
    }

    async fn del(&self, key: &str) -> Result<(), Error> {
        self.data.lock().unwrap().remove(key);
        Ok(())
    }

    async fn load_all(&self) -> Result<Vec<(String, String)>, Error> {
        Ok(self
            .data
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    async fn publish(&self, _topic: &str, msg: &str) -> Result<(), Error> {
        let subs: Vec<_> = self.subs.lock().unwrap().clone();
        for tx in subs {
            let _ = tx.send(msg.to_string()).await;
        }
        Ok(())
    }

    async fn subscribe(&self, _topic: &str) -> Result<mpsc::Receiver<String>, Error> {
        let (tx, rx) = mpsc::channel(10_000);
        self.subs.lock().unwrap().push(tx);
        Ok(rx)
    }
}

async fn wait_for(mut cond: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition not met within 5s");
}

#[tokio::test]
async fn pub_sub_between_instances() {
    let store = Arc::new(MockStore::default());
    let writer: SyncMap<String, String> = SyncMap::with_store(Arc::clone(&store), "test", true)
        .await
        .unwrap();
    let reader: SyncMap<String, String> = SyncMap::with_store(Arc::clone(&store), "test", false)
        .await
        .unwrap();

    writer.set("k1".to_string(), "v1".to_string());
    wait_for(|| reader.get("k1") == Some("v1".to_string())).await;

    writer.set("k1".to_string(), "v2".to_string());
    wait_for(|| reader.get("k1") == Some("v2".to_string())).await;

    writer.del("k1");
    wait_for(|| !reader.has("k1")).await;

    writer.close().await;
    reader.close().await;
}

#[tokio::test]
async fn load_on_startup() {
    let store = Arc::new(MockStore::default());
    let writer: SyncMap<String, i32> = SyncMap::with_store(Arc::clone(&store), "test", true)
        .await
        .unwrap();
    for i in 0..100 {
        writer.set(format!("key{i}"), i);
    }
    writer.del("key0");
    writer.close().await;
    assert_eq!(store.data.lock().unwrap().len(), 99);

    let reader: SyncMap<String, i32> = SyncMap::with_store(Arc::clone(&store), "test", false)
        .await
        .unwrap();
    assert_eq!(reader.len(), 99);
    assert_eq!(reader.get("key42"), Some(42));
    assert_eq!(reader.get("key0"), None);
    reader.close().await;
}

#[tokio::test]
async fn close_flushes_pending() {
    let store = Arc::new(MockStore::default());
    let m: SyncMap<String, i32> = SyncMap::with_store(Arc::clone(&store), "test", false)
        .await
        .unwrap();
    for i in 0..1000 {
        m.set(format!("key{i}"), i);
    }
    m.close().await;
    assert_eq!(store.data.lock().unwrap().len(), 1000);
}

#[tokio::test]
async fn basic_ops() {
    let store = Arc::new(MockStore::default());
    let m: SyncMap<String, String> = SyncMap::with_store(store, "test", true).await.unwrap();

    assert!(m.is_empty());
    m.set("k".to_string(), "v".to_string());
    assert!(m.has("k"));
    assert_eq!(m.get("k"), Some("v".to_string()));
    assert_eq!(m.get("missing"), None);
    assert_eq!(m.len(), 1);
    assert_eq!(m.items()["k"], "v");

    m.del("k");
    assert!(!m.has("k"));
    m.close().await;
}

#[tokio::test]
#[ignore = "requires local redis at 127.0.0.1:6379"]
async fn redis_integration() {
    let key = format!(
        "mapx_test_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let client = redis::Client::open("redis://127.0.0.1:6379/0").unwrap();

    let writer: SyncMap<String, String> = SyncMap::new(client.clone(), &key, true).await.unwrap();
    let reader: SyncMap<String, String> = SyncMap::new(client.clone(), &key, false).await.unwrap();

    writer.set("k1".to_string(), "v1".to_string());
    wait_for(|| reader.get("k1") == Some("v1".to_string())).await;

    writer.del("k1");
    wait_for(|| !reader.has("k1")).await;

    for i in 0..100 {
        writer.set(format!("key{i}"), format!("val{i}"));
    }
    writer.close().await;

    let late: SyncMap<String, String> = SyncMap::new(client.clone(), &key, false).await.unwrap();
    assert_eq!(late.len(), 100);
    assert_eq!(late.get("key42"), Some("val42".to_string()));

    reader.close().await;
    late.close().await;

    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let _: () = redis::AsyncCommands::del(&mut conn, &key).await.unwrap();
}
