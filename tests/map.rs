#![cfg(feature = "kv")]

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use mapx::Map;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Data {
    name: String,
    age: i32,
}

fn data(i: i32) -> Data {
    Data {
        name: "test".to_string(),
        age: i,
    }
}

#[test]
fn basic_ops() {
    let dir = tempfile::tempdir().unwrap();
    let m: Map<String, Data> = Map::new(dir.path().join("test.db")).unwrap();

    assert!(m.is_empty());
    for i in 0..100 {
        m.set(format!("key{i}"), data(i));
    }
    assert_eq!(m.len(), 100);
    assert_eq!(m.get("key42"), Some(data(42)));
    assert_eq!(m.get("missing"), None);
    assert!(m.has("key0"));
    assert!(!m.has("missing"));

    m.del("key0");
    assert!(!m.has("key0"));
    assert_eq!(m.len(), 99);

    let items = m.items();
    assert_eq!(items.len(), 99);
    assert_eq!(items["key42"], data(42));
}

#[test]
fn persist_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    {
        let m: Map<String, Data> = Map::new(&path).unwrap();
        for i in 0..1000 {
            m.set(format!("key{i}"), data(i));
        }
        m.del("key0");
        m.close();
    }
    let m: Map<String, Data> = Map::new(&path).unwrap();
    assert_eq!(m.len(), 999);
    assert_eq!(m.get("key42"), Some(data(42)));
    assert_eq!(m.get("key999"), Some(data(999)));
    assert_eq!(m.get("key0"), None);
}

#[test]
fn drop_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    {
        let m: Map<String, String> = Map::new(&path).unwrap();
        m.set("k".to_string(), "v".to_string());
    }
    let m: Map<String, String> = Map::new(&path).unwrap();
    assert_eq!(m.get("k"), Some("v".to_string()));
}

#[test]
fn address_keys_persist() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let addr1: [u8; 20] = [0xaa; 20];
    let addr2: [u8; 20] = [0xbb; 20];
    {
        let m: Map<[u8; 20], u64> = Map::new(&path).unwrap();
        m.set(addr1, 100);
        m.set(addr2, 200);
        m.del(&addr2);
        m.close();
    }
    let m: Map<[u8; 20], u64> = Map::new(&path).unwrap();
    assert_eq!(m.len(), 1);
    assert_eq!(m.get(&addr1), Some(100));
    assert_eq!(m.get(&addr2), None);
}

#[test]
fn concurrent_ops() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let m: Arc<Map<String, i32>> = Arc::new(Map::new(&path).unwrap());

    let mut handles = Vec::new();
    for t in 0..8 {
        let m = Arc::clone(&m);
        handles.push(std::thread::spawn(move || {
            for i in 0..500 {
                let key = format!("t{t}-{i}");
                m.set(key.clone(), i);
                assert_eq!(m.get(&key), Some(i));
                if i % 2 == 0 {
                    m.del(&key);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(m.len(), 8 * 250);
    m.close();

    let reopened: Map<String, i32> = Map::new(&path).unwrap();
    assert_eq!(reopened.len(), 8 * 250);
    assert_eq!(reopened.get("t0-1"), Some(1));
    assert_eq!(reopened.get("t0-0"), None);
}
