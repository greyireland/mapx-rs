use std::time::Duration;

use futures_util::StreamExt;
use redis::aio::MultiplexedConnection;
use redis::AsyncCommands;
use tokio::sync::mpsc;
use tracing::warn;

use super::PubSubStore;
use crate::Error;

pub struct RedisStore {
    client: redis::Client,
    conn: MultiplexedConnection,
    key: String,
}

impl RedisStore {
    pub async fn new(client: redis::Client, key: &str) -> Result<Self, Error> {
        // redis 默认 response_timeout=500ms / connection_timeout=1s。对跨区(高延迟)
        // 共享 syncmap:初次全量加载走多轮 HSCAN,单批响应在 ~80ms 链路上会超 500ms
        // → "redis error: timed out"。放宽到足够大的有界值(仍能在真死链上最终报错重连)。
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(10)))
            .set_response_timeout(Some(Duration::from_secs(30)));
        let conn = client.get_multiplexed_async_connection_with_config(&config).await?;
        Ok(Self {
            client,
            conn,
            key: key.to_string(),
        })
    }
}

impl PubSubStore for RedisStore {
    async fn set(&self, key: &str, value: &str) -> Result<(), Error> {
        let mut conn = self.conn.clone();
        conn.hset::<_, _, _, ()>(&self.key, key, value).await?;
        Ok(())
    }

    async fn del(&self, key: &str) -> Result<(), Error> {
        let mut conn = self.conn.clone();
        conn.hdel::<_, _, ()>(&self.key, key).await?;
        Ok(())
    }

    async fn load_all(&self) -> Result<Vec<(String, String)>, Error> {
        // Manual HSCAN cursor loop with a large COUNT. The high-level `hscan`
        // helper uses the default COUNT (10) → ~len/10 round trips, which is
        // minutes for a 100k-entry map across a high-latency (cross-region) link.
        // COUNT=10000 streams it in ~len/10000 batches (a handful of round trips)
        // while keeping each response small enough to dodge the single-response
        // timeout a full HGETALL hits over the same link.
        let mut conn = self.conn.clone();
        let mut out = Vec::new();
        let mut cursor: u64 = 0;
        loop {
            let (next, batch): (u64, Vec<String>) = redis::cmd("HSCAN")
                .arg(&self.key)
                .arg(cursor)
                .arg("COUNT")
                .arg(10000)
                .query_async(&mut conn)
                .await?;
            let mut it = batch.into_iter();
            while let (Some(k), Some(v)) = (it.next(), it.next()) {
                out.push((k, v));
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        Ok(out)
    }

    async fn publish(&self, topic: &str, msg: &str) -> Result<(), Error> {
        let mut conn = self.conn.clone();
        conn.publish::<_, _, ()>(topic, msg).await?;
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<mpsc::Receiver<String>, Error> {
        let (tx, rx) = mpsc::channel(10_000);
        let client = self.client.clone();
        let topic = topic.to_string();
        tokio::spawn(async move {
            loop {
                match client.get_async_pubsub().await {
                    Ok(mut pubsub) => match pubsub.subscribe(&topic).await {
                        Ok(()) => {
                            let mut stream = pubsub.on_message();
                            while let Some(msg) = stream.next().await {
                                let payload = match msg.get_payload::<String>() {
                                    Ok(p) => p,
                                    Err(e) => {
                                        warn!(err = %e, topic, "bad payload");
                                        continue;
                                    }
                                };
                                if tx.send(payload).await.is_err() {
                                    return;
                                }
                            }
                            warn!(topic, "pubsub stream closed, reconnecting");
                        }
                        Err(e) => warn!(err = %e, topic, "subscribe err"),
                    },
                    Err(e) => warn!(err = %e, topic, "pubsub connect err"),
                }
                if tx.is_closed() {
                    return;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(rx)
    }
}
