use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[cfg(feature = "kv")]
    #[error("store error: {0}")]
    Store(#[from] redb::Error),

    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("key error: {0}")]
    Key(String),

    #[cfg(feature = "sync")]
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
}
