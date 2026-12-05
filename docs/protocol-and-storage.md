# Kafka 协议 100% 兼容方案与高性能存储引擎设计

本文档拆解 RustKafka 最核心的两大技术壁垒：**字节级精确的 Kafka 协议兼容引擎** 与 **原生零拷贝 Segment 存储引擎**。

---

## 第一部分：Kafka 协议 100% 兼容架构（`rk-protocol` & `rk-coordinator`）

### 1.1 Schema 驱动代码生成：杜绝手工编解码 Bug

Apache Kafka 官方在仓库 `clients/src/main/resources/common/message/` 中以结构化 JSON 维护了全部 70+ API 的协议定义（含字段类型、生效版本 `versions`、灵活版本 `flexibleVersions`、标签字段 `taggedVersions`、可空版本 `nullableVersions` 与默认值）。

RustKafka 采用**官方 Schema 驱动的代码生成架构**，彻底避免手工维护数百个协议版本带来的兼容隐患：

```mermaid
flowchart LR
    Specs["specs/kafka-3.9-4.0/*.json (官方协议定义)"] --> Gen["rk-protocol-gen (构建期代码生成器)"]
    Gen --> Structs["生成 Rust Request/Response 结构体"]
    Gen --> Codec["生成版本感知 Encode/Decode (含 Compact/Varint/TaggedFields)"]
    Gen --> ApiTable["生成 ApiVersions 能力声明表与分发枚举"]
    Structs --> Proto["rk-protocol Crate"]
    Codec --> Proto
    ApiTable --> Proto
    Golden["Apache Kafka 实抓 Wire 字节黄金测试集"] -.->|"逐字节比对校验"| Proto
```

关键工程细节：

1. **零拷贝反序列化**：消息体核心字段（如 `ProduceRequest` 中的 `records` 原始字节流）直接切片为 `bytes::Bytes`（引用计数零拷贝视图），不在网络解码阶段拷贝或解压消息载荷。
2. **协议头与版本协商严格对齐**：
   * 完整支持 `RequestHeader v0/v1/v2` 与 `ResponseHeader v0/v1`（自动识别灵活版本下的 `TAG_BUFFER`）。
   * 严格遵循 Kafka `ApiVersions` 降级规则：当未知或高版本客户端发送 `ApiVersionsRequest v3+` 时，即使超过服务端最高支持版本，也按规范回退使用 `ResponseHeader v0` 返回 `UNSUPPORTED_VERSION (35)` 并携带服务端支持范围，确保所有新版客户端自动降级握手成功。
3. **未知 Tagged Fields 容忍**：解析灵活版本（Flexible Version）消息时安全跳过客户端携带的未知可选 Tag，向后兼容未来客户端小版本升级。
4. **错误码 100% 一致**：完整映射 Kafka 官方全部 120+ 错误码（`-1` 到 `120+`）及其可重试语义（Retriable），确保客户端自动重试、元数据刷新和切主逻辑与官方 Broker 完全一致。

---

### 1.2 全量 Kafka API 分阶段兼容矩阵

为兼顾落地速度与最终 100% 协议完备性，将 Kafka 全部 API 划分为 3 个明确阶段（代码生成覆盖全量结构体，Broker 业务实现按 P0 → P1 → P2 逐期交付）：

| 阶段 | 分类 | 覆盖的 Kafka API Keys（含关键版本范围） | 对应生态能力 |
| :--- | :--- | :--- | :--- |
| **P0：核心读写与消费组** | 握手与路由 | `ApiVersions (18)`, `Metadata (3)` | 全语言客户端连接与自动拓扑发现 |
| | 生产与消费 | `Produce (0)`, `Fetch (1)`, `ListOffsets (2)` | 标准生产/消费、时间与位移检索 |
| | 经典消费组 | `FindCoordinator (10)`, `JoinGroup (11)`, `Heartbeat (12)`, `LeaveGroup (13)`, `SyncGroup (14)`, `OffsetCommit (8)`, `OffsetFetch (9)`, `ListGroups (16)`, `DescribeGroups (15)`, `DeleteGroups (42)` | 完整消费组 Rebalance（Eager + Cooperative Sticky + Static Membership）、位移提交与监控 |
| | 基础管理 | `CreateTopics (19)`, `DeleteTopics (20)`, `CreatePartitions (37)`, `DeleteRecords (21)` | `kafka-topics.sh`、Topic 自动创建、生命周期管理 |
| **P1：企业级事务、安全与运维** | 幂等与事务（EOS） | `InitProducerId (22)`, `AddPartitionsToTxn (24)`, `AddOffsetsToTxn (25)`, `EndTxn (26)`, `WriteTxnMarkers (27)`, `TxnOffsetCommit (28)`, `DescribeTransactions (65)`, `ListTransactions (66)`, `DescribeProducers (61)` | 幂等写、跨分区原子事务、`read_committed` 隔离级别 |
| | 认证与鉴权 | `SaslHandshake (17)`, `SaslAuthenticate (36)`, `DescribeAcls (29)`, `CreateAcls (30)`, `DeleteAcls (31)`, `DescribeUserScramCredentials (50)`, `AlterUserScramCredentials (51)` | SASL PLAIN / SCRAM-SHA-256/512 / OAUTHBEARER 与细粒度 ACL |
| | 配置与副本管理 | `DescribeConfigs (32)`, `AlterConfigs (33)`, `IncrementalAlterConfigs (44)`, `AlterReplicaLogDirs (34)`, `DescribeLogDirs (35)`, `DescribeCluster (60)`, `ElectLeaders (43)`, `AlterPartitionReassignments (45)`, `ListPartitionReassignments (46)`, `OffsetDelete (47)` | 动态改配、扩缩容分区迁移、Kafka UI / AKHQ 全功能管理 |
| | 内部复制协议 | `OffsetForLeaderEpoch (23)` 及内部控制面 RPC | 副本 Epoch 截断与数据一致性保障 |
| **P2：新一代协议与全量治理** | KIP-848 新版消费组 | `ConsumerGroupHeartbeat (68)`, `ConsumerGroupDescribe (69)` | Kafka 4.0 新一代服务端驱动无停顿 Rebalance |
| | 配额与令牌 | `DescribeClientQuotas (48)`, `AlterClientQuotas (49)`, `CreateDelegationToken (38)`, `RenewDelegationToken (39)`, `ExpireDelegationToken (40)`, `DescribeDelegationToken (41)` | 租户限流与委托令牌 |
| | 集群诊断与高级特性 | `DescribeQuorum (55)`, `UpdateFeatures (57)`, `ListClientMetricsResources (75)`, `GetTelemetrySubscriptions (71)`, `PushTelemetry (72)`, `ShareGroup* (KIP-932 可选)` | KIP-714 客户端遥测指标、Feature Flags 与 Queue 语义 |

---

### 1.3 RecordBatch v2 直通与压缩处理

Kafka 0.11+ 的核心消息封装格式是 **RecordBatch v2（Magic = 2）**：

* **默认零解压直通（Pass-Through Storage）**：
  * 当 Producer 上传的 RecordBatch 压缩算法与 Topic 配置一致（默认 `compression.type=producer`）且时间戳类型为 `CreateTime` 时，Broker **不解压、不反序列化内部单条 Record**！
  * Broker 仅校验 Batch 头部长度、Magic=2、硬件加速 **CRC32C**（`crc32fast` SIMD）、`lastOffsetDelta`、`producerId/epoch/baseSequence`，随后直接原地改写 8 字节 `baseOffset`（以及必要时的 `partitionLeaderEpoch`），整块追加写入磁盘。
  * **收益**：避免 100% 的服务端解压/再压缩 CPU 消耗，这是逼近网卡和 NVMe 线速的关键前提。
* **多压缩算法支持**：内置纯 Rust 或高性能原生绑定支持 `None`、`Gzip`（`flate2`）、`Snappy`（`snap`）、`LZ4`（`lz4_flex`，严格遵循 Kafka 自定义 LZ4 framing 与 xxHash32 校验细节）、`Zstd`（`zstd`），仅在 Topic 强制重压缩、Log Compaction 或客户端请求旧版 v0/v1 降级读时才触发编解码。

---

### 1.4 消费组与事务核心状态机（`rk-coordinator`）

1. **Consumer Group Coordinator**：
   * 复用与 Kafka 一致的内部 Compacted Topic **`__consumer_offsets`**（默认 50 分区，按 `hash(group_id) % 50` 路由到对应 Leader Broker，天然水平扩展）。
   * 完整实现 Classic 状态机（`Empty → PreparingRebalance → CompletingRebalance → Stable → Dead`），支持 `member_id` 首轮握手校验（KIP-394 防风暴）、静态成员（`group.instance.id` 避免重启抖动）及 Cooperative Incremental Rebalance。
   * 预留并分阶段实现 KIP-848 服务端分配器（`uniform` / `range`），消除传统 Rebalance 全局 STW。
2. **Idempotent Producer & Transaction Coordinator（EOS）**：
   * **幂等性**：每个 Partition 维护轻量 `ProducerStateManager`（每个活跃 `producer_id` 保存最近 5 个 Batch 的 `(base_seq, last_seq, offset)` 滑动窗口），精确拦截重复写入（`DUPLICATE_SEQUENCE_NUMBER` 静默返回原 Offset）和乱序写入（`OUT_OF_ORDER_SEQUENCE_NUMBER`）。
   * **事务两阶段提交**：内部 Compacted Topic **`__transaction_state`** 持久化事务状态机（`Empty → Ongoing → PrepareCommit/PrepareAbort → CompleteCommit/CompleteAbort`），Coordinator 向涉及分区并发下发 `ControlBatch`（Commit/Abort Marker），并维护每个分区的 **LSO（Last Stable Offset）** 与 `.txnindex` 中止事务列表，使 `isolation.level=read_committed` 消费者永不读到未提交或已回滚数据。

---

## 第二部分：高性能存储引擎设计（`rk-storage`）

### 2.1 磁盘目录与 Segment 文件布局

为了保证数据直观可排查、迁移友好且支持零拷贝读取，存储布局采用经典的追加 Segment 结构，并针对 Rust 工程做精简优化：

```text
<data-dir>/
├── meta.properties                     # cluster_id, node_id, format_version
├── .rustkafka_cleanshutdown            # 正常停机标记（启动时免全段扫描）
├── __cluster_metadata-0/               # 控制面 Raft WAL 与快照
└── <topic-name>-<partition-id>/        # 如 orders-0/
    ├── partition.metadata              # topic_id (UUID) 与目录归属校验
    ├── leader-epoch-checkpoint         # (epoch, start_offset) 映射，防副本分叉
    ├── 00000000000000000000.log        # 原始 Kafka RecordBatch v2 连续帧
    ├── 00000000000000000000.index      # 稀疏位移索引：(rel_offset: u32, pos: u32) 8B/条
    ├── 00000000000000000000.timeindex  # 稀疏时间索引：(timestamp: i64, rel_offset: u32) 12B/条
    ├── 00000000000000000000.txnindex   # 已中止事务区间（仅存在回滚事务时生成）
    └── 00000000000000000000.snapshot   # ProducerId 幂等状态快照（加速重启恢复）
```

> **为什么 `.log` 直接存 Kafka RecordBatch v2？**  
> 因为存储帧与网络协议帧字节级完全一致，消费端历史回溯可以直接通过操作系统内核 `sendfile()` 把 `.log` 的字节区间原封不动推入 TCP 发送队列，省掉内核→用户态→解析→重编码→内核的 4 次拷贝。

---

### 2.2 写入热路径优化（高吞吐 + 极低尾延迟）

```mermaid
flowchart LR
    Reqs["多个并发 Produce Batch"] --> Drain["Partition Actor 批量 Drain"]
    Drain --> Validate["SIMD CRC32C + Epoch + 幂等序列号校验"]
    Validate --> Patch["原地写入 BaseOffset / LeaderEpoch"]
    Patch --> Write["单次 pwritev 顺序追加 (Group Commit)"]
    Write --> Sync["按策略刷盘 (Async / Periodic / Strict fdatasync)"]
    Sync --> Index["更新稀疏 .index / .timeindex (每 4KB 一条)"]
    Index --> HotRing["写入不可变热尾内存环 (Hot-Tail Ring)"]
```

核心优化手段：

1. **自动 Group Commit**：高并发下自然将 1~64 个生产请求合并为一次向量写（`pwritev`）与单次 `fdatasync`，将单次磁盘 IO 摊薄到数十个请求上，同时兼顾强持久化与高 IOPS。
2. **可配置的持久化策略（默认兼顾企业安全与高性能）**：
   * `replicated-async`（**集群模式默认**，与 Kafka 一致）：写入 OS Page Cache 后依靠多副本跨节点复制（`acks=all` + `min.insync.replicas=2`）保证单机掉电不丢数据，避免每次写入卡在 `fdatasync` 上，吞吐直接逼近硬件上限。
   * `periodic`（**单机模式默认**）：写入 Page Cache，后台每 `100ms` 或每 `4MB` 批量 `fdatasync`，在单机无副本下将断电丢数窗口压缩到极小，同时保持超高写入性能。
   * `strict-sync`（金融强一致单机可选）：每次 Group Commit 后执行 `fdatasync`（或在 Linux `io_uring` + `O_DIRECT` + `DSYNC` 模式下直接落盘）。
3. **可插拔 I/O 抽象（`StorageIo` Trait）**：
   * **`PosixIo`（默认跨平台后端）**：基于 `pwritev` / `pread` + Linux `sendfile()`，支持 macOS、Linux、容器环境零依赖直接运行。
   * **`IoUringIo`（Linux 5.10+ 可选高性能后端）**：通过 `io_uring` 提交批量异步读写与 `O_DIRECT` 旁路 Page Cache，彻底消除内核页缓存抖动（Page Cache Pollution）导致的 P99.9 写入毛刺。

---

### 2.3 读取热路径优化（热尾内存环 + 零拷贝）

1. **热尾内存环（Per-Partition Hot-Tail Ring Cache）**：
   * 绝大多数在线业务消费者紧跟生产者末尾（Lag 极小）。传统 Kafka 依赖 OS Page Cache，但当大批量历史回溯发生时，回溯流量会污染 Page Cache 把热尾数据挤出内存。
   * RustKafka 在应用层为活跃分区维护受全局 `MemoryLimiter` 严格管制的 **不可变热尾环形缓冲**（仅存 `Bytes` 切片引用，无重复拷贝）。实时消费直接命中热尾环，**零系统调用、不受历史回溯干扰**，彻底消灭“回溯任务拖垮在线消费 P99 延迟”的经典生产故障。
2. **稀疏索引二分 + 热区缓存优化**：
   * `.index` 借鉴 Kafka 经典冷热分区二分查找（优先在尾部热区 8KB 内二分，避免大索引文件跨页缺页中断），查找复杂度近 $O(1)$。
3. **历史追赶零拷贝 + `POSIX_FADV_DONTNEED`**：
   * 历史大跨度消费走 Linux `sendfile()` 零拷贝，并支持在顺序读完旧 Segment 后通过 `fadvise(DONTNEED)` 提示内核及时回收旧页，防止历史回溯打爆宿主 Page Cache。
4. **文件描述符池化（FD LRU Cache）**：
   * 单机万级分区时，非活跃历史 Segment 的文件描述符自动按 LRU 关闭，按需重开，避免突破系统 `ulimit -n` 限制。

---

### 2.4 崩溃恢复、日志保留与 Log Compaction

1. **秒级故障恢复（抗撕裂写）**：
   * 正常优雅停机写入 `.rustkafka_cleanshutdown` 标记与最新 Producer Snapshot，下次启动无需扫描 `.log`，实现 **< 100ms 冷启动**。
   * 异常掉电/被 `kill -9` 重启时，仅从活跃 Segment 的最后安全检查点向后逐帧校验 `length + magic + CRC32C`：发现未写完的撕裂帧（Torn Write）直接精确 `ftruncate` 截断，并自动重建不一致的 `.index` / `.timeindex`，保证日志永远处于完整帧边界。
2. **日志保留策略（Retention）**：
   * 支持 `retention.ms`、`retention.bytes` 与显式 `DeleteRecords`（逻辑推进 `log_start_offset`），采用延迟删除（先重命名 `.deleted` 等待在途 `sendfile` 引用释放再 `unlink`），确保零悬空读错误。
3. **后台日志压缩（Log Compaction）**：
   * 支持 `cleanup.policy=compact` 与 `compact,delete`，用于 `__consumer_offsets`、`__transaction_state` 及业务 CDC/状态流 Topic。
   * 独立低优先级后台 Cleaner 线程带 I/O 速率限流（`log.cleaner.io.max.bytes.per.second`），防止 Compaction 抢占在线业务磁盘带宽；完整保留最新 Key、有效 Tombstone（遵循 `delete.retention.ms`）以及事务控制标记。

---

### 2.5 性能工程现实分析与可验证 SLO 基准

以下给出与 Apache Kafka 3.9（相同硬件：如 16 vCPU / 32GB RAM / NVMe SSD / 10GbE NIC，3 节点集群 & 单机对比）的务实工程预期指标，将在 M4/M5 阶段通过自动化压测脚本逐项验证：

| 压测场景 | 瓶颈本质 | 预期相对 Kafka 表现 | 核心原因 |
| :--- | :--- | :--- | :--- |
| **大包顺序写/读（1MB Batch, 10GbE）** | 网卡/NVMe 硬件带宽 | **1.2x – 2.0x 吞吐，逼近线速；CPU 降 50%** | 零拷贝 `sendfile` + Batch 直通 + 无 JVM 序列化开销 |
| **小消息高并发写（100B–1KB, 轻批/无批）** | 系统调用、锁竞争、GC | **2x – 5x 吞吐（极端无批场景可达 5x–10x）** | 分区单写者无锁 + 自动 Group Commit + 零对象分配 |
| **万级分区高连接压测（10,000 分区）** | JVM 线程/堆内存/元锁 | **吞吐 3x+，内存占用降 75%+** | 轻量协程 Actor + FD 池化 + `ArcSwap` 无锁元数据 |
| **持续高负载下 P99 / P99.9 端到端延迟** | JVM GC STW + PageCache 抖动 | **P99 < 2ms, P99.9 < 5ms（降低 5x–10x）** | 零 GC + 热尾内存环隔离回溯流量 + `io_uring` |
| **冷启动与空载常驻内存（单机）** | JVM 启动与最小堆开销 | **启动 < 100ms，空载 RSS < 30MB** | 原生静态二进制 |
