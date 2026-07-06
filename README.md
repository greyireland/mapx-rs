# mapx

High performance memory map with disk synchronization.

Rust 版 [greyireland/mapx](https://github.com/greyireland/mapx)：读写全部走内存并发
Map（DashMap），后台异步持久化，启动时自动加载回内存。适合"数据量放得进内存、
读写要快、重启不丢"的场景。

两个变体：

| 类型 | 持久化后端 | 运行时 | 场景 |
|---|---|---|---|
| `Map<V>` | 本地 [redb](https://github.com/cberner/redb)（嵌入式 KV） | 无（纯同步） | 单机持久化 |
| `SyncMap<V>` | Redis Hash + Pub/Sub | tokio | 多实例间单写多读同步 |

## 安装

```toml
[dependencies]
mapx = { path = "../mapx-rs" }                          # Map<V>，默认 feature
mapx = { path = "../mapx-rs", features = ["sync"] }     # 加上 SyncMap<V>
```

## 使用

### Map：本地持久化

```rust
use mapx::Map;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
struct Data {
    name: String,
    age: i32,
}

fn main() -> Result<(), mapx::Error> {
    let m: Map<String, Data> = Map::new("/tmp/test.db")?;

    m.set("key1".to_string(), Data { name: "test".into(), age: 1 });
    let v = m.get("key1");
    let exists = m.has("key1");
    let count = m.len();
    let all = m.items();
    m.del("key1");

    m.close();
    Ok(())
}
```

- `set`/`del` 立即更新内存，异步批量落盘（有界队列，容量 10000，满时丢弃并告警）。
- `close()` 等待所有排队写入落盘后返回；忘记调用时 `Drop` 兜底。
- 多线程共享：`Arc<Map<K, V>>` 直接 clone，所有方法 `&self`。

### 键类型

key 是泛型 `K: Key`：内存中保持原生类型（哈希、比较零开销），只在持久化 /
网络边界编码为字符串。内置实现：

| K | 编码 | 场景 |
|---|---|---|
| `String` | 恒等 | 默认；磁盘/Redis 格式与 Go 版字节兼容 |
| 整数类型 | 十进制字符串 | 数字 id |
| `Vec<u8>` / `[u8; N]` | 小写 hex（解码容忍 `0x` 前缀） | crypto address、哈希 |

```rust
let m: Map<[u8; 20], u64> = Map::new("/tmp/balances.db")?;
m.set(address, balance);          // 磁盘上存 hex 字符串
let v = m.get(&address);
```

自定义键类型实现 `mapx::Key`（`to_key`/`from_key`）即可。

### SyncMap：Redis 持久化 + 多实例同步

写实例（`is_pub = true`）把变更发布到 Redis Pub/Sub，读实例（`is_pub = false`）
订阅并应用到本地内存，实现单写多读的跨进程同步：

```rust
use mapx::syncmap::SyncMap;

#[tokio::main]
async fn main() -> Result<(), mapx::Error> {
    let client = redis::Client::open("redis://127.0.0.1:6379/0").unwrap();

    // 写实例
    let w: SyncMap<String, String> = SyncMap::new(client.clone(), "mykey", true).await?;
    w.set("k1".to_string(), "v1".to_string());

    // 读实例（通常在另一个进程）
    let r: SyncMap<String, String> = SyncMap::new(client, "mykey", false).await?;
    let v = r.get("k1");

    w.close().await;
    r.close().await;
    Ok(())
}
```

- 数据存 Redis Hash（HSET/HDEL），启动时 HSCAN 全量加载。
- 订阅断线后每秒自动重连重订阅。
- 消息格式与 Go 版 `syncmap` 完全兼容（JSON 字段 `Op`/`Key`/`Val`），
  可与现存 Go 实例混布互通。

## 性能

`cargo bench`（Apple Silicon，redb 后端）：

| 基准 | 延迟 | 吞吐 |
|---|---|---|
| `Map::set`（含异步落盘入队） | 264 ns | 380 万 op/s |
| `Map::get` | 143 ns | 700 万 op/s |
| `Map::has` | 150 ns | 670 万 op/s |
| `Map::set` 8 线程并发 | — | 合计 1140 万 op/s |
| redb 单条写（fsync） | 4.6 ms | 217 op/s |
| redb 批量 1000 条写（fsync） | 5.4 ms/批 | 18.4 万 op/s |

热路径（`set`/`get`）只碰 DashMap 和无锁队列，不等待任何 IO。最后两行解释了
为什么刷盘必须批量：fsync 事务的开销是毫秒级固定成本，批量合并 1000 条只比
单条慢 17%，落盘吞吐差 **850 倍**——刷盘线程每轮排空队列合并提交，正是利用
这一点。

## 测试

```bash
cargo test                     # Map + kv（无外部依赖）
cargo test --features sync     # 加 SyncMap（基于内存 mock，无需 Redis）
cargo test --features sync -- --ignored   # 真实 Redis 集成测试，需本地 6379
cargo bench                    # 基准测试
```

## 设计

详见 [DESIGN.md](DESIGN.md)。相对 Go 版的主要差异：

- 批量刷盘（单事务合并，吞吐提升两个数量级）
- `close()` 保证落盘完整；`get` 返回 `Option<V>`；构造失败返回 `Result` 而非 panic
- 订阅任务可取消、断线自动重连
- feature flags 隔离后端依赖：默认只编译 redb，`sync` 才引入 redis + tokio
