mod redb_store;

pub use redb_store::RedbStore;

use crate::Error;

pub type KvPair = (Vec<u8>, Vec<u8>);

pub trait Store: Send + Sync + 'static {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Error>;
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;
    fn del(&self, key: &[u8]) -> Result<(), Error>;
    fn apply(&self, sets: &[KvPair], dels: &[Vec<u8>]) -> Result<(), Error>;
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KvPair>, Error>;
    fn flush(&self) -> Result<(), Error>;
}
