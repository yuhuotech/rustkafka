# 部署模式、傻瓜式开箱体验与企业级高可用设计

Apache Kafka 在生产与开发中最常被诟病的痛点不是功能不足，而是**部署复杂、配置项爆炸（200+ 参数）、排障成本高**。本文档定义 RustKafka 如何通过“零配置默认值 + 硬件自适配 + 单二进制一体化体验”实现傻瓜式开箱即用，同时满足企业级高可用、安全与可观测性标准。

---

## 1. 三种部署模式：同一套二进制，一键切换

| 运行模式 | 适用场景 | 一键启动命令 | 内部机制 |
| :--- | :--- | :--- | :--- |
| **Standalone（单机默认）** | 本地开发、边缘计算、中小规模单机生产 | `rustkafka start` | 内置单节点控制面 Raft + 本地数据面直写，数据持久化至 `./data`，启动 < 100ms，自动开放 `:9092`（Kafka）与 `:18080`（Web 控制台/指标） |
| **Ephemeral（临时/嵌入式）** | 自动化集成测试、CI、快速试用 | `rustkafka start --ephemeral`（或 Rust 库嵌入） | 使用临时目录/内存后端，随机或指定端口，进程退出自动零残留清理 |
| **Cluster（多节点高可用集群）** | 生产级高可用、多副本容灾、弹性扩缩容 | 首节点 `--cluster` + 其余节点 `--join <seed>` | 控制面 3/5 节点自动组成 Raft Quorum，数据面多副本 Epoch-Fenced ISR 同步，支持单机在线平滑扩容至集群 |

### 1.1 极简集群拉起示例（对比 Kafka KRaft 的繁琐配置）

传统 Kafka KRaft 搭建 3 节点集群需要：手动生成 Cluster UUID → 每台机器执行 `kafka-storage.sh format` → 精确拼写 `controller.quorum.voters` 与 `process.roles` → 配置 `listeners` / `advertised.listeners` / `inter.broker.listener.name` 等 15+ 项必填参数。

RustKafka 只需要 **3 条直观命令**（或一份 10 行 TOML 配置）：

```bash
# 节点 1（初始化集群，自动生成 Cluster ID 并成为初始 Controller Voter）
rustkafka start --cluster --node-id 1 --advertise 10.0.0.1

# 节点 2（加入节点 1，自动校验 Cluster ID 并自动晋升为第 2 个 Voter）
rustkafka start --cluster --node-id 2 --advertise 10.0.0.2 --join 10.0.0.1:9093

# 节点 3（加入后自动组成 3 节点高可用 Controller Quorum，第 4+ 节点默认作为纯 Broker 扩容）
rustkafka start --cluster --node-id 3 --advertise 10.0.0.3 --join 10.0.0.1:9093
```

对应的极简配置文件 `rustkafka.toml`（所有高级参数均有安全智能默认值，按需才写）：

```toml
# 生产级 3 节点集群最小配置（完整可读，无需记忆 200+ 参数）
mode = "cluster"
node_id = 1
data_dirs = ["/var/lib/rustkafka/data"]
advertise_host = "10.0.0.1"
rack = "az-a"                                 # 可选：机架/可用区感知容灾
seed_nodes = ["10.0.0.1:9093", "10.0.0.2:9093", "10.0.0.3:9093"]

[defaults]
replication_factor = 3                        # 默认副本数（单机自动降为 1）
min_insync_replicas = 2                       # 默认最小同步副本数
retention = "7d"                              # 支持人类可读单位: 7d / 12h / 100GB

[security]
tls = false                                   # 开启时只需填 cert/key 路径
auth = "none"                                 # none | scram | plain | oauth

# 资深运维按需覆写底层参数，日常使用完全不需要关注
# [advanced]
# memory_budget = "8GB"
# io_backend = "auto"                         # auto (Linux优先io_uring/sendfile) | posix | io_uring
```

> **配置校验与防呆保护**：启动时严格校验配置冲突（例如 `replication_factor > 节点数` 给出明确提示、`advertise_host` 误填 `0.0.0.0` 立即拦截告警、所有环境变量 `RUSTKAFKA_*` 均支持容器/K8s 注入并可打印最终生效配置 `rustkafka config show`）。

---

## 2. 硬件自适应调优与内置工具箱

### 2.1 容器感知的自动调优引擎（`rk-config`）

启动时自动探测运行环境（**兼容 Docker / Kubernetes cgroup v1 & v2 配额**，不会像旧版 JVM 那样误读宿主机物理内存导致容器 OOM）：

* **CPU 核数探测**：自动设定 Tokio Worker 线程数与专用磁盘 I/O 池并发度。
* **内存限额探测**：按可用内存自动划分全局 `MemoryLimiter` 预算（默认 25%）与热尾环形缓存上限（默认 15%），剩余内存自然留给 OS Page Cache 加速 `sendfile`。
* **磁盘与平台探测**：Linux 5.10+ 自动启用 `sendfile`（并在支持且开启时启用 `io_uring`）；macOS/旧内核无缝使用 POSIX 路径；单机默认 `periodic` 刷盘，集群默认 `replicated-async`。

### 2.2 一体化 CLI 与嵌入式 Web 控制台

单一二进制内直接集成高速运维工具（启动仅 10ms，替代 Kafka 每次启动耗时 2–3 秒的 Shell/JVM 脚本）：

* `rustkafka doctor`：一键环境体检（检查 `ulimit -n`、磁盘剩余空间、挂载文件系统、端口占用、NTP 时钟偏移、跨节点网络连通性、配置合法性），直接给出可执行的修复建议。
* `rustkafka topic list / create / describe / delete`：Topic 管理（底层走标准 Kafka 协议，也 100% 兼容原生 `kafka-topics.sh` 和 `kcat`）。
* `rustkafka group list / describe / reset-offsets`：消费组 Lag 实时查看与位点重置。
* `rustkafka perf produce / consume`：内置基准压测工具，一键验证当前机器实测吞吐与 P99 延迟。
* **内置轻量 Web 控制台（`:18080`）**：通过编译期静态资源嵌入二进制，零额外部署即可通过浏览器查看节点状态、Topic/分区分布、消费组 Lag、实时消息抽样与集群指标（生产环境可通过配置关闭或挂接认证）。

---

## 3. 企业级高可用与容灾设计

### 3.1 双平面高可用协作机制

```mermaid
flowchart TD
    subgraph CP["控制面：Controller Quorum (3 或 5 节点 Raft)"]
        C1["Controller Leader (Node 1)"]
        C2["Controller Follower (Node 2)"]
        C3["Controller Follower (Node 3)"]
        C1 <-->|"Raft AppendEntries + Heartbeat"| C2
        C1 <-->|"Raft AppendEntries + Heartbeat"| C3
    end

    subgraph DP["数据面：Broker 节点与分区副本"]
        B1["Broker 1: orders-p0 (Leader, Epoch=5)"]
        B2["Broker 2: orders-p0 (Follower, ISR)"]
        B3["Broker 3: orders-p0 (Follower, ISR)"]
        B2 -->|"Batch Replica Fetch"| B1
        B3 -->|"Batch Replica Fetch"| B1
    end

    B1 -.->|"注册心跳 / AlterPartition (ISR变更)"| C1
    B2 -.->|"注册心跳 / 拉取元数据增量"| C1
    B3 -.->|"注册心跳 / 拉取元数据增量"| C1
```

核心高可用保障：

1. **控制面故障切换（秒级无感）**：
   * 3 节点容忍 1 节点宕机，5 节点容忍 2 节点宕机；Controller Leader 宕机后 Raft 在 `< 1s` 内自动选出新 Leader 并加载内存元数据状态机，**期间不影响现有数据面分区的正常收发**。
   * 单机模式运行 1 节点控制面 Raft，因此单机在线升级为 3 节点集群只需通过控制面成员变更（Raft Joint Consensus / AddVoter）即可完成，**零数据迁移、零停机**。
2. **数据面零丢数保证（Epoch Fencing + ISR + ELR）**：
   * **强一致写入语义**：当客户端配置 `acks=all` 且 Topic 配置 `min.insync.replicas=2`（3 副本）时，消息必须落到至少 2 个 ISR 副本且同步推进 High Watermark（HW）后才向生产者返回成功；即使 Leader 瞬间断电，数据仍完整保留在存活 ISR 中。
   * **Epoch 隔离防脑裂（KIP-101）**：每次选主递增 `leader_epoch`，旧 Leader 恢复后通过 `OffsetForLeaderEpoch` 比对发现 Epoch 过期，立即丢弃未提交分叉尾巴并退化为 Follower，杜绝网络分区恢复后产生日志分叉或“幽灵消息”。
   * **Eligible Leader Replicas（ELR，对齐 KIP-966）**：在级联故障导致 ISR 临时缩容至 1 又发生宕机的极端场景下，记录并保留具备最新 HW 的合格候选副本集合（ELR），大幅降低集群不可用概率而不牺牲数据一致性（默认禁止 `unclean.leader.election`）。
3. **机架/可用区感知放置（Rack-Aware Placement）**：
   * 创建 Topic 或重平衡分区时，自动确保同一分区的多个副本分布在不同的 `rack`（如 `az-a` / `az-b` / `az-c`），单一可用区断电不影响集群读写。
4. **优雅停机与滚动升级（Controlled Shutdown）**：
   * 收到 `SIGTERM`/`SIGINT` 时，Broker 通知 Controller 提前将自身承载的所有 Partition Leader 平滑转移至健康 ISR 副本，等待在途请求完成、刷盘并写入 `.rustkafka_cleanshutdown` 后退出，实现滚动升级期间业务零报错。
5. **JBOD 多盘隔离（坏盘不拖垮整机）**：
   * 支持配置多个 `data_dirs`（挂载多块独立 NVMe 盘）。单块磁盘出现 `EIO` 读写故障时，仅将该磁盘对应的本地副本标记为 `Offline` 并通知 Controller 触发其他节点选主接管，Broker 其余健康磁盘上的分区继续正常服务。

---

## 4. 企业级安全与可观测性

### 4.1 安全体系（`rk-security`）

* **传输层加密（TLS / mTLS）**：基于纯 Rust `rustls` 实现（无 OpenSSL C 库版本与漏洞隐患），支持客户端链路与集群内部节点间链路独立开启 TLS/mTLS，支持证书文件热更新（无需重启 Broker）。
* **多模式认证（SASL）**：
  * `SASL/PLAIN`（配合 TLS 使用）
  * `SASL/SCRAM-SHA-256` & `SASL/SCRAM-SHA-512`（凭据加密存储于控制面 Raft，支持标准 `AlterUserScramCredentials` 动态增删用户）
  * `SASL/OAUTHBEARER`（JWKS / OIDC JWT 验签，适配企业统一 SSO/IAM）
* **细粒度授权（Kafka ACL）**：完整实现 Kafka 标准 `(Principal, Host, ResourceType, ResourceName, PatternType=LITERAL|PREFIXED, Operation, PermissionType=ALLOW|DENY)` 规则模型，DENY 优先，支持集群动态生效与审计日志。

### 4.2 可观测性（`rk-admin-http`）

* **Prometheus 原生 `/metrics`**：覆盖吞吐（BytesIn/BytesOut/MessagesIn）、端到端与分区级直方图延迟（P50/P95/P99/P99.9）、UnderReplicatedPartitions、OfflinePartitionsCount、ISR 扩缩次数、Raft Commit 延迟、全局内存预算使用率、热尾缓存命中率、各客户端限流时间。
* **健康探针（K8s Ready）**：`/healthz`（进程存活）、`/readyz`（完成恢复、加入集群且元数据已同步）。
* **结构化日志与链路追踪**：基于 `tracing` 输出人类可读（单机终端默认）或 JSON 格式（集群/生产默认）日志，按需开启 OpenTelemetry OTLP 导出。
