use std::path::Path;

use redb::{Database, Durability, ReadableDatabase, TableDefinition};

use super::Store;
use crate::Error;

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("default");
const CACHE_BYTES: usize = 16 << 20;

pub struct RedbStore {
    db: Database,
    fsync: bool,
}

impl RedbStore {
    pub fn new(path: impl AsRef<Path>, fsync: bool) -> Result<Self, Error> {
        let db = Database::builder().set_cache_size(CACHE_BYTES).create(path).map_err(redb::Error::from)?;
        let txn = db.begin_write().map_err(redb::Error::from)?;
        txn.open_table(TABLE).map_err(redb::Error::from)?;
        txn.commit().map_err(redb::Error::from)?;
        Ok(Self { db, fsync })
    }

    fn write_txn(&self) -> Result<redb::WriteTransaction, Error> {
        let mut txn = self.db.begin_write().map_err(redb::Error::from)?;
        if !self.fsync {
            let _ = txn.set_durability(Durability::None);
        }
        Ok(txn)
    }
}

impl Store for RedbStore {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        let txn = self.write_txn()?;
        {
            let mut table = txn.open_table(TABLE).map_err(redb::Error::from)?;
            table.insert(key, value).map_err(redb::Error::from)?;
        }
        txn.commit().map_err(redb::Error::from)?;
        Ok(())
    }

    fn apply(&self, sets: &[super::KvPair], dels: &[Vec<u8>]) -> Result<(), Error> {
        let txn = self.write_txn()?;
        {
            let mut table = txn.open_table(TABLE).map_err(redb::Error::from)?;
            for (k, v) in sets {
                table
                    .insert(k.as_slice(), v.as_slice())
                    .map_err(redb::Error::from)?;
            }
            for k in dels {
                table.remove(k.as_slice()).map_err(redb::Error::from)?;
            }
        }
        txn.commit().map_err(redb::Error::from)?;
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let txn = self.db.begin_read().map_err(redb::Error::from)?;
        let table = txn.open_table(TABLE).map_err(redb::Error::from)?;
        let v = table.get(key).map_err(redb::Error::from)?;
        Ok(v.map(|g| g.value().to_vec()))
    }

    fn del(&self, key: &[u8]) -> Result<(), Error> {
        let txn = self.write_txn()?;
        {
            let mut table = txn.open_table(TABLE).map_err(redb::Error::from)?;
            table.remove(key).map_err(redb::Error::from)?;
        }
        txn.commit().map_err(redb::Error::from)?;
        Ok(())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<super::KvPair>, Error> {
        let txn = self.db.begin_read().map_err(redb::Error::from)?;
        let table = txn.open_table(TABLE).map_err(redb::Error::from)?;
        let mut out = Vec::new();
        for item in table.range(prefix..).map_err(redb::Error::from)? {
            let (k, v) = item.map_err(redb::Error::from)?;
            if !k.value().starts_with(prefix) {
                break;
            }
            out.push((k.value().to_vec(), v.value().to_vec()));
        }
        Ok(out)
    }

    fn flush(&self) -> Result<(), Error> {
        let txn = self.db.begin_write().map_err(redb::Error::from)?;
        txn.commit().map_err(redb::Error::from)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new_store() -> (RedbStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::new(dir.path().join("test.redb"), true).unwrap();
        (store, dir)
    }

    #[test]
    fn set_get_del() {
        let (store, _dir) = new_store();
        for i in 0..100 {
            let k = format!("key{i}");
            let v = format!("value{i}");
            store.set(k.as_bytes(), v.as_bytes()).unwrap();
            assert_eq!(store.get(k.as_bytes()).unwrap(), Some(v.into_bytes()));
        }
        assert_eq!(store.get(b"missing").unwrap(), None);

        store.del(b"key0").unwrap();
        assert_eq!(store.get(b"key0").unwrap(), None);
        store.del(b"missing").unwrap();
    }

    #[test]
    fn apply_and_scan() {
        let (store, _dir) = new_store();
        let sets: Vec<_> = (0..100)
            .map(|i| {
                (
                    format!("key{i:03}").into_bytes(),
                    format!("value{i}").into_bytes(),
                )
            })
            .collect();
        store.apply(&sets, &[]).unwrap();

        let all = store.scan_prefix(b"").unwrap();
        assert_eq!(all.len(), 100);
        assert_eq!(all[0].0, b"key000");
        assert_eq!(all[99].1, b"value99");

        store
            .apply(
                &[(b"key100".to_vec(), b"value100".to_vec())],
                &[b"key000".to_vec(), b"key001".to_vec()],
            )
            .unwrap();
        assert_eq!(store.scan_prefix(b"").unwrap().len(), 99);
        assert_eq!(store.get(b"key000").unwrap(), None);
        assert_eq!(store.get(b"key100").unwrap(), Some(b"value100".to_vec()));
    }

    #[test]
    fn scan_prefix_filters() {
        let (store, _dir) = new_store();
        store.set(b"a1", b"1").unwrap();
        store.set(b"a2", b"2").unwrap();
        store.set(b"b1", b"3").unwrap();

        let a = store.scan_prefix(b"a").unwrap();
        assert_eq!(a.len(), 2);
        let b = store.scan_prefix(b"b").unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].1, b"3");
    }

    #[test]
    fn reopen_keeps_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.redb");
        {
            let store = RedbStore::new(&path, true).unwrap();
            store.set(b"k", b"v").unwrap();
            store.flush().unwrap();
        }
        let store = RedbStore::new(&path, true).unwrap();
        assert_eq!(store.get(b"k").unwrap(), Some(b"v".to_vec()));
    }
}
