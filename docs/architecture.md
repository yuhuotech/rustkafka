# 系统总体架构设计

本文档定义 RustKafka 的运行时分层、控制面/数据面分离机制、高并发低锁执行模型、内存背压边界以及 Rust Workspace 模块划分。

---

## 1. 架构设计原则

1. **单一静态二进制，无外部强依赖**：一个 `rustkafka` 可执行文件同时包含 Broker、Controller、CLI 管理工具与嵌入式 Web 控制台；无需 JVM，无需 ZooKeeper。
2. **控制面与数据面彻底隔离**：元数据一致性（Topic、分区分配、ISR、ACL、配置）走独立的小体量控制面 Raft Quorum；消息收发（Produce / Fetch）走分区级数据面热路径，避免元数据抖动或全局锁拖慢消息吞吐。
3. **逻辑与 I/O 严格解耦（Sans-I/O 优先）**：协议编解码、Consumer Group 状态机、事务状态机、Raft 状态机、分区副本状态机全部设计为纯 Rust 确定性逻辑模块，不直接操作真实 Socket 或磁盘文件，既便于达成 **≥ 80% 单测覆盖率**，也支持确定性故障仿真测试（DST）。
4. **全链路有界资源与显式背压**：连接数、在途请求字节数、热尾缓存、每分区队列长度全部受全局预算控制，超限时通过 TCP 读暂停与 Kafka 标准 `throttle_time_ms` 优雅限流，杜绝 OOM 崩溃。
5. **跨平台开箱即用 + Linux 生产极限加速**：底层 I/O 通过 Trait 抽象，在 macOS/Linux 上默认使用标准 POSIX 异步/阻塞池零门槛运行；在 Linux 生产环境自动启用 `sendfile` 内核零拷贝，并支持可选 `io_uring` + `O_DIRECT` 引擎。

---

## 2. 系统总体分层架构

```mermaid
flowchart TD
    Clients["Kafka 客户端生态 (Java / librdkafka / franz-go / rdkafka / kcat / CLI)"]

    subgraph Edge["1. 网络接入与安全层 (rk-net)"]
        Listener["TCP / TLS / mTLS 监听器 (rustls)"]
        Auth["SASL 认证与 ACL 鉴权 (PLAIN / SCRAM / OAUTH)"]
        Quota["全局内存预算与客户端限流 (Backpressure & Quotas)"]
    end

    subgraph Proto["2. Kafka 协议层 (rk-protocol)"]
        Framer["零拷贝帧解析与路由 (Bytes / ApiKey + Version)"]
        Codec["Schema 生成编解码器 (v0..v17 + Flexible Tagged Fields)"]
    end

    subgraph Core["3. Broker 核心业务层 (rk-broker)"]
        Router["请求分发器 (Dispatcher)"]
        Coord["协调器集群 (GroupCoordinator / TxnCoordinator)"]
        Admin["管理与元数据查询 (Metadata / Admin API)"]
        DataPlane["数据面路由 (Partition Manager + Purgatory 延迟队列)"]
    end

    subgraph ControlPlane["4. 控制面集群层 (rk-controller + rk-raft)"]
        Raft["Controller Quorum (Raft 元数据共识)"]
        MetaCache["只读本地元数据快照 (ArcSwap 无锁读取)"]
    end

    subgraph Storage["5. 分区存储与复制引擎 (rk-storage + rk-replication)"]
        PartActor["分区单写者 Actor (Group Commit + 热尾环形缓存)"]
        ISR["Epoch-Fenced 副本同步 (Leader/Follower + HW/LSO)"]
        Log["Segment 追加日志 (RecordBatch v2 + Offset/Time 索引 + Compaction)"]
        IoBackend["可插拔 I/O 后端 (POSIX + Linux sendfile / io_uring)"]
    end

    subgraph Ops["6. 运维与可观测层 (rk-admin-http + rk-metrics)"]
        Metrics["Prometheus /metrics + OpenTelemetry"]
        WebUI["内置轻量 Web 控制台 + /healthz"]
    end

    Clients --> Listener
    Listener --> Auth --> Quota --> Framer --> Codec --> Router
    Router --> Coord
    Router --> Admin
    Router --> DataPlane
    Admin --> Raft
    Coord --> DataPlane
    Raft --> MetaCache
    MetaCache -.->|"无锁订阅元数据"| Router
    MetaCache -.->|"无锁订阅元数据"| DataPlane
    DataPlane --> PartActor
    PartActor --> ISR
    PartActor --> Log --> IoBackend
    Ops -.->|"只读指标与状态"| Core
    Ops -.->|"只读指标与状态"| ControlPlane
```

---

## 3. 核心并发模型：Tokio + Partition-Owned 单写者架构

### 3.1 为什么不采用“每连接直接加锁写分区”？

传统多线程 Broker 若由每个连接线程通过 `Mutex<PartitionLog>` 争抢写锁，会在高并发生产者连接、大批量小消息场景下产生严重的锁争用（Lock Contention）与 CPU 缓存行颠簸（Cache-Line Bouncing），同时难以把多个并发请求合并为一次磁盘 `pwritev` + `fsync`（Group Commit）。

### 3.2 主推执行模型设计

RustKafka 基于 **Tokio 多线程运行时**（网络 I/O 与协调任务）+ **Partition-Owned 分区单写者 Actor 模型** + **专用阻塞/异步磁盘 I/O 池**：

```mermaid
flowchart LR
    C1["连接 Task 1 (Produce)"] -->|"Bounded MPSC"| PA["Partition Actor (topic-A-p0 唯一所有者)"]
    C2["连接 Task 2 (Produce)"] -->|"Bounded MPSC"| PA
    C3["连接 Task 3 (Produce)"] -->|"Bounded MPSC"| PA
    PA -->|"合并 Batch (Group Commit)"| Wal["批量顺序追加 pwritev"]
    Wal --> Ring["热尾内存环 (Hot-Tail Ring)"]
    Ring -.->|"零磁盘 I/O 直读"| F1["连接 Task 4 (Fetch 实时消费)"]
    Wal -.->|"历史数据 sendfile 零拷贝"| F2["连接 Task 5 (Fetch 追赶消费)"]
```

关键机制：

1. **连接 Task（Per-Connection Async Task）**：
   * 每个客户端 TCP 连接由一个轻量 Tokio Task 负责读帧、鉴权、解码、分发请求与写回响应。
   * 遵循 Kafka 协议要求的 **Per-Connection In-Flight 保序（Pipelining）**：连接内支持 `max.in.flight.requests.per.connection`（默认最多 5~64 个并发在途请求），响应按请求到达顺序写回 Socket。
2. **Partition Actor（单写者无锁所有权）**：
   * 每个本地 Partition 拥有唯一的写者 Actor，完全独占该分区的活跃 Segment 写句柄、Offset 分配器、Producer Sequence 状态表与热尾内存环，**热路径零 `Mutex` 争用**。
   * **自动 Group Commit**：当多个生产者的 `Produce` 请求同时到达通道时，Partition Actor 一次 `drain` 最多 $N$ 个待写批次（例如上限 4MB 或队列空即止），校验 CRC/Epoch/序列号后执行单次 `pwritev` 向量写和可选单次 `fsync`，吞吐与延迟双赢。
   * **高分区扩展（万级分区不膨胀线程）**：Partition Actor 是极轻量的状态机/协程（空闲分区不常驻大缓冲区，冷分区按需延迟加载文件描述符并受 FD LRU 池管理），单机可轻松承载 **10,000+ 分区**。
3. **无锁元数据快照（`ArcSwap<ClusterMetadata>`）**：
   * 控制面 Raft 每次提交新元数据后，在后台构建不可变的 `Arc<ClusterMetadata>` 快照并通过原子指针交换发布。
   * 数据面每次 `Produce`/`Fetch`/`Metadata` 路由仅执行一次无锁原子读（纳秒级），彻底消除读写锁争抢。
4. **Purgatory（延迟响应池，对应 Kafka DelayedOperationPurgatory）**：
   * 用于 `Produce(acks=all)` 等待 ISR 追平、`Fetch(min_bytes, max_wait_ms)` 等待新数据到达、以及 `JoinGroup`/`SyncGroup` Rebalance 屏障。
   * 基于高效时间轮（Timing Wheel）+ 分区事件通知（`tokio::sync::Notify` / 回调列表）实现，零轮询空转。

---

## 4. 控制面与数据面请求全链路

### 4.1 写请求路径（`Produce`, `acks=all`）

```mermaid
sequenceDiagram
    participant P as Producer Client
    participant Net as Connection Task
    participant Mem as Memory Budget
    participant PA as Partition Leader Actor
    participant Log as Segment Log
    participant Fol as Follower Broker
    participant Purg as Purgatory

    P->>Net: ProduceRequest (RecordBatch v2)
    Net->>Mem: 申请帧内存配额 (超限时暂停 Socket 读)
    Net->>PA: 投递 WriteCmd (含 Bytes 零拷贝切片)
    PA->>PA: 批量 Drain + 校验 LeaderEpoch / ProducerSeq / CRC32C
    PA->>Log: 分配 BaseOffset + 批量追加 pwritev + 写入热尾缓存
    PA->>Purg: 注册延迟完成句柄 (等待 HW >= target_offset)
    Fol->>PA: Replica FetchRequest (批量拉取新 Batch)
    PA-->>Fol: 返回 RecordBatch 数据
    Fol->>PA: 下一次 Fetch 汇报新 LEO
    PA->>PA: 推进 High Watermark (HW)
    PA->>Purg: 唤醒已满足 HW 的延迟写请求
    Purg-->>Net: 返回 ProduceResponse (BaseOffset + ErrorCode=0)
    Net->>Mem: 释放帧内存配额
    Net-->>P: 写回响应
```

### 4.2 读请求路径（`Fetch` 双通道加速）

* **热尾直读通道（Hot-Tail Fast Path）**：消费者处于日志尾部（消费延迟低，绝大多数实时流场景），直接从分区的**不可变热尾环形缓存（`Bytes` 零拷贝引用）**组装响应，**零磁盘系统调用**，P99 延迟亚毫秒级。
* **历史零拷贝通道（Cold-Read Zero-Copy Path）**：消费者回溯历史数据时，若客户端为明文 TCP 且处于 Linux，直接通过 Offset 索引定位 `(fd, file_offset, len)`，先写入 Kafka 响应头，再调用内核 **`sendfile()`** 将 Segment 磁盘页直接送入网卡缓冲，**零用户态内存拷贝**；TLS 连接或 macOS 平台走预分配池化 `pread` 分块传输。

---

## 5. 企业级内存管理与背压机制

Kafka 集群生产故障中最常见的问题之一是慢消费者或突发大流量导致 Broker 内存被打爆（OOM Kill）。RustKafka 从第一天起内置三级确定性背压：

1. **全局字节级内存预算（`MemoryLimiter`）**：
   * 启动时根据系统可用内存自动计算（如默认占物理内存 25% 用于网络请求与热尾缓存，或由配置指定）。
   * 每个进入的 TCP 请求在读取完整 Frame Body 前，必须向 `MemoryLimiter` 申请对应字节数的 `Permit`；响应发送完毕自动归还（RAII Drop 保证永不泄漏）。
   * 当全局预算耗尽时，连接读取端自然暂停读取（TCP 接收窗口降为 0，利用 TCP 原生流控反压客户端），绝不无限堆积内存。
2. **分区级有界队列（Bounded Channel）**：
   * 每个 Partition Actor 输入队列具备独立字节与消息数上限；单一热点 Topic 磁盘写慢时，只反压写入该分区的连接，或触发 `REQUEST_TIMED_OUT`，不拖垮其他健康 Topic。
3. **Kafka 标准客户端配额（Client Quotas）**：
   * 基于滑动窗口令牌桶统计每个 `(user, client_id)` 的 `producer_byte_rate` / `consumer_byte_rate` / `request_percentage`，超限时返回精确的 `throttle_time_ms` 并延迟响应，与 Kafka 原生配额行为 100% 一致。

---

## 6. Rust Workspace 模块划分（Cargo Workspace）

为保证编译速度、清晰的依赖方向（严禁循环依赖）以及独立可测试性，项目按职责拆分为职责单一的 Crate：

```text
rustkafka/
├── Cargo.toml                      # Workspace 根配置、统一依赖版本与 lints (forbid unsafe_code)
├── rustfmt.toml                    # 统一格式化配置 (edition 2024, max_width = 100)
├── CONTRIBUTING.md                 # 工程规范、模块边界、安全约束与本地门禁指南
├── docs/                           # 设计、架构、测试、审计与工程重构文档
├── specs/                          # Apache Kafka 官方协议 JSON Schema（200 份，版本锁定）
├── crates/
│   ├── rk-common/                  # 基础类型、ErrorCode 宏、系统时钟、原子持久化 fs 原语与受限正则
│   ├── rk-config/                  # 零配置模型 (schema/loader/redact/validate/doctor) 与硬件画像
│   ├── rk-protocol-gen/            # 构建期代码生成器 (spec/naming/codegen)：解析 specs/*.json
│   ├── rk-protocol/                # 生成的 77 API 编解码、wire/frame/compression、record_batch/{header,builder,legacy,control}
│   ├── rk-storage/                 # 分段日志 log/{write,read,maintenance,compaction_ops,tiered_ops}、FD 缓存与 tiered/{local,s3,sigv4}
│   ├── rk-metadata/                # 集群元数据状态机 (model/acl/command/cache + apply/* 子模块)
│   ├── rk-raft/                    # OpenRaft 控制面封装 (types/rpc/log_store/state_machine/chaos/network/node)
│   ├── rk-replication/             # 数据面副本状态机 (leader/truncation/shutdown, Epoch Fencing, HW/ELR)
│   ├── rk-coordinator/             # 消费组 group/{classic,kip848,offsets}、事务 transaction/*、Share share/* 与 Streams 状态机
│   ├── rk-security/                # TLS/mTLS、DER 解析、SASL、jwks/{http,verify}、kerberos/*、ACL 与令牌桶 Quotas
│   ├── rk-broker/                  # Broker 运行时 (connection/maintenance/tiered/inter_broker_client) 与按领域拆分的 77 API dispatcher/*
│   ├── rk-admin-http/              # 管理 HTTP 与内置 Web UI (dto/auth + handlers/{health,topics,messages,groups,cluster})
│   ├── rk-cli/                     # 统一 CLI (args/client + commands/{start,topic,group,cluster,config,perf})
│   └── rk-server/                  # 最终单一静态二进制入口 `rustkafka`
└── tests/
    ├── compat/                     # 官方多语言客户端端到端协议兼容测试集
    └── benchmarks/                 # 对比 Apache Kafka 的压测脚本与配置
```

> **测试金字塔分层（v0.1.9 起全面落实）**：各 Crate 的 `src/` 内仅保留轻量、毫秒级确定性单元测试；涉及磁盘持久化、多节点 Raft/ISR 故障转移、HTTP/CLI 端到端与混沌恢复的重量级集成测试统一拆入各 Crate 独立的 `tests/*.rs` 集成测试目标（如 `rk-broker/tests/` 下按协议/安全/复制/事务/共享队列/分层存储/混沌拆分为 7 个独立测试二进制），在默认 `ulimit -n 256` 环境下也可零句柄耗尽稳定并发通过。

### 模块依赖拓扑（严格有向无环图 DAG）

```mermaid
flowchart BT
    common["rk-common"]
    pgen["rk-protocol-gen"]
    proto["rk-protocol"]
    storage["rk-storage"]
    raft["rk-raft"]
    meta["rk-metadata"]
    repl["rk-replication"]
    coord["rk-coordinator"]
    sec["rk-security"]
    cfg["rk-config"]
    broker["rk-broker"]
    http["rk-admin-http"]
    cli["rk-cli"]
    srv["rk-server"]

    pgen -.->|"build-dep"| proto
    common --> proto
    common --> storage
    common --> raft
    common --> meta
    common --> cfg
    proto --> storage
    proto --> repl
    proto --> coord
    proto --> sec
    meta --> raft
    meta --> repl
    meta --> coord
    meta --> sec
    storage --> repl
    storage --> broker
    raft --> broker
    repl --> broker
    coord --> broker
    sec --> broker
    cfg --> broker
    broker --> http
    broker --> cli
    http --> srv
    cli --> srv
```

> **测试友好设计收益**：`rk-protocol`、`rk-metadata`、`rk-coordinator`、`rk-replication`、`rk-storage` 的核心逻辑均不依赖真实网络和操作系统时钟（全部通过 Trait 注入），可在毫秒级内完成数千条单元测试与属性测试，从架构层面保障 **≥ 80% 单测覆盖率** 不是事后补救，而是日常开发的自然产物。
