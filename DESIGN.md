# mapx-rs 重构方案

将 Go 项目 `github.com/greyireland/mapx` 重构为 Rust 版本。

原项目：带持久化的内存并发 Map 库。三个变体共用同一模式：内存并发 map 承担读写 +
有界 channel 异步刷盘（满了丢弃并告警）+ 启动时全量加载回内存。

| Go 模块 | 后端 | Rust 对应 |
|---|---|---|
| `mapx.Map[V]` | Pebble (LSM) | `Map<V>` + redb（纯同步） |
| `syncmap.SyncMap[V]` | Redis Hash + Pub/Sub | `SyncMap<V>` + redis-rs（async） |

不移植 `gormdb.GormMap`（MySQL 版）。

两个变体都并发安全：DashMap 分片锁，实例用 `Arc` 跨线程共享，多线程同时读写，
语义与 Go 版一致。

同步/异步对性能的影响：热路径（set/get/del）是纯内存操作 + 非阻塞入队，
不经过 IO，同步异步吞吐无差别。async 的代价是 tokio 运行时和 API 复杂度，
收益（海量并发 IO）本库用不上。因此 `Map<V>` 用 `std::thread` +
`crossbeam-channel` 做纯同步实现，不依赖 tokio；仅 `SyncMap<V>` 因 redis-rs
异步接口才需要 tokio。

## 1. 依赖选型

2026-07 调研结论（star 数 / 维护状态为当时数据）：

- **redb 替代 Pebble**：纯 Rust 嵌入式 KV 中社区最强（4.6k stars，持续活跃，
  文件格式承诺稳定）。B+tree 架构，单条写入和随机读优于 LSM 系（fjall/rocksdb），
  匹配本库写入模式。曾候选 fjall（2.2k stars，活跃，但社区更小）、
  rocksdb（C++ 绑定编译重）、sled（2024 停更，排除）。
- **redis-rs 替代 go-redis**：官方事实标准（4.2k stars，v1.x 稳定版，持续发版）。
  曾候选 fred，因 2025-02 后无维护而排除；fred 内置的断线重订阅在
  RedisStore::subscribe 里用重连循环自行实现（约 30 行）。
- **不引入 async_trait**：Rust 1.75+ trait 原生支持 RPITIT，
  `PubSubStore` 用 `impl Future + Send` 返回类型以支持 tokio::spawn。

```toml
[dependencies]
dashmap = "6"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tracing = "0.1"
thiserror = "2"

# feature = "kv"（默认）
redb = { version = "4", optional = true }
crossbeam-channel = { version = "0.5", optional = true }

# feature = "sync"
redis = { version = "1.3", optional = true, features = ["tokio-comp"] }
tokio = { version = "1", optional = true, features = ["rt-multi-thread", "sync", "macros", "time"] }
tokio-util = { version = "0.7", optional = true }
futures-util = { version = "0.3", optional = true }
```

两个后端用 feature flags（`kv` / `sync`）隔离，使用方只编译需要的依赖
（对应 go.mod 把 pebble/redis/gorm 全量拖入的问题）。

## 2. 工程结构

```
mapx-rs/
├── Cargo.toml
└── src/
    ├── lib.rs
    ├── error.rs          # thiserror 定义 Error
    ├── map.rs            # Map<V>：DashMap + kv::Store + 批量刷盘线程
    ├── kv/
    │   ├── mod.rs        # Store trait
    │   └── redb_store.rs # RedbStore
    └── syncmap/
        ├── mod.rs        # SyncMap<V> + PubSubStore trait
        └── redis_store.rs# RedisStore (redis-rs)
```

## 3. 核心设计

### 3.1 kv::Store trait（对应 kv/store.go）

```rust
pub trait Store: Send + Sync + 'static {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Error>;
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;
    fn del(&self, key: &[u8]) -> Result<(), Error>;
    fn apply(&self, sets: &[KvPair], dels: &[Vec<u8>]) -> Result<(), Error>;
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KvPair>, Error>;
    fn flush(&self) -> Result<(), Error>;
}
```

与 Go 版差异：

- `get` 返回 `Option<Vec<u8>>`，miss 不是错误。
- `PSet` 换成 `apply(sets, dels)`：单事务混合批量写，服务于批量刷盘。
- `Keys(pattern, limit, withvalues)` 简化为 `scan_prefix`（limit 原本未实现）。
- `PGet` 原实现有 bug（部分 key 缺失时返回脏数据 + 最后一个 err），不保留。
- redb 是同步 API，trait 保持同步。fsync=false 时用 `Durability::None`。

### 3.2 Map<V>（对应 map.go）

纯同步实现，无 tokio。一条后台 `std::thread` 消费 `crossbeam-channel`
有界队列（容量 10000）。

**批量刷盘**（相对 Go 版逐条落盘的改进）：刷盘线程每次阻塞取 1 个 op 后，
非阻塞排空队列（最多 1000 个），按 key 合并（last-wins），一个 redb 事务
提交全部 sets + dels。单条写入需 fsync 的 B+tree 事务 ~ms 级，批量合并后
吞吐提升两个数量级以上（实测 6000 op 测试从 52s → 0.2s），channel
被打满而丢弃的概率也大幅降低。

关键决策：

- **并发安全**：DashMap 分片锁；`Arc<Map<V>>` 跨线程共享，所有方法 `&self`。
- **泛型约束编译期化**：`V: Serialize + DeserializeOwned + Clone + Send`，
  Go 版运行期的序列化失败在编译期排除。
- **构造函数返回 Result**：替代 Go 版 panic。
- **关闭语义**：`close()` 发送 Shutdown 消息（FIFO 保证在它之前入队的 op
  全部落盘）并 join 刷盘线程；`Drop` 自动调用 close——修复 Go 版
  `Map.Close()` 不等刷盘完成的问题。
- **丢弃语义保留**：`try_send` 满时 `tracing::warn`，与 Go 版一致。
- **get 返回 `Option<V>`**：替代 Go 的 `(V, bool)`。

### 3.3 SyncMap<V>（对应 syncmap/）

```rust
pub trait PubSubStore: Send + Sync + 'static {
    fn set(&self, key: &str, value: &str) -> impl Future<Output = Result<(), Error>> + Send;
    fn del(&self, key: &str) -> impl Future<Output = Result<(), Error>> + Send;
    fn load_all(&self) -> impl Future<Output = Result<Vec<(String, String)>, Error>> + Send;
    fn publish(&self, topic: &str, msg: &str) -> impl Future<Output = Result<(), Error>> + Send;
    fn subscribe(&self, topic: &str) -> impl Future<Output = Result<mpsc::Receiver<String>, Error>> + Send;
}
```

- 保留原有语义：load 完成后才启动订阅 task（避免竞态覆盖）；仅存储成功后才
  publish；写者 (is_pub=true) 不订阅；topic = `{key}_topic`。
- `Item` 的 JSON 字段名保持 `Op`/`Key`/`Val`，与 Go 版**线上格式兼容**，
  Rust 实例可与现存 Go 实例互通。
- RedisStore：HSET/HDEL/HSCAN/PUBLISH + 订阅重连循环（断线 1s 后自动重连
  重订阅，替代 fred 的内置能力）。
- 订阅 task 用 `CancellationToken` 支持退出（Go 版 handleSync 永不退出）；
  `close().await` 走 Shutdown 消息，保证 pending 写全部落库。
- 对 `Arc<S>` 有 blanket impl，多实例可共享同一 store（也方便 mock 测试）。

### 3.4 键抽象（Key trait）

`Map<K, V>` / `SyncMap<K, V>` 的 key 是泛型 `K: Key`，为适配 crypto address
等二进制键：

```rust
pub trait Key: Clone + Eq + Hash + Send + Sync + 'static {
    fn to_key(&self) -> String;
    fn from_key(s: &str) -> Result<Self, Error>;
}
```

- 内存中保持原生 K（DashMap 直接哈希，无编码开销），仅在持久化/网络边界
  编码为 String。`String` 是恒等编码，磁盘与 Redis 线上格式仍与 Go 版兼容。
- 内置实现：`String`（恒等）、整数（十进制）、`Vec<u8>`/`[u8; N]`
  （小写 hex，解码容忍 `0x` 前缀、拒绝非 ASCII）。
- 查询方法（get/has/del）用 `K: Borrow<Q>` 泛型，K=String 时可直接传 `&str`。
- 已知行为分歧：`del` 在 key 不存在于内存时不再向存储发删除（无法从 `&Q`
  编码出字符串 key）。内存是全量副本，只有 load 时解码失败被跳过的 key
  会因此无法清除。

## 4. 错误与日志

- thiserror：`Error::Store(redb)`、`Error::Serde`、`Error::Redis`，`#[from]` 转换。
- 刷盘循环内部错误与 Go 版一致：`tracing::warn!` 后继续，不中断。
- 构造/load 阶段错误向上返回 Result。

## 5. 测试

`cargo test --features sync`，共 13 个：

- `src/kv/redb_store.rs`（4）：set/get/del、apply 批量+混合、前缀过滤、重开保留数据
- `tests/map.rs`（4）：基本操作、写入→close→重开数据完整（含 del）、
  Drop 自动刷盘、8 线程并发读写 + 重开校验
- `tests/syncmap.rs`（5）：基本操作、双实例 pub/sub 同步（set/更新/del）、
  启动加载、close 刷盘完整性（均基于内存 MockStore）；
  `redis_integration` 标记 `#[ignore]`，需本地 Redis 时
  `cargo test --features sync -- --ignored` 运行

## 6. 与 Go 版的行为差异汇总

| 点 | Go 版 | Rust 版 |
|---|---|---|
| load 失败 | panic | 构造函数返回 Err |
| Close | 仅 close(ch)，不等刷盘 | close() 等待全部落盘；Map 还有 Drop 兜底 |
| 刷盘方式 | 逐条写 | 批量合并单事务（last-wins） |
| Get miss | (零值, false) | None |
| 序列化失败 | 运行期 warn 跳过 | 编译期 trait bound 排除 |
| PGet 部分失败 | 返回脏数据 + 最后一个 err | 接口移除 |
| Keys limit 参数 | 存在但未实现 | 移除 |
| 订阅 task | 永不退出、断线不重连 | CancellationToken 可取消、自动重连重订阅 |
