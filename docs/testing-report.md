# RustKafka 测试与兼容性验证报告

> **评估口径**：本文档基于真实代码与实测运行结果编写，**不虚标、不隐藏缺口**，旨在帮助评估者在决定是否试用或迁移至 RustKafka 之前，清晰了解：**已经测了什么、哪些场景已实跑通过、哪些场景尚未覆盖或存在已知边界，以及如何在本机一键复现全部测试**。
>
> **最近一次全量验证环境**：macOS (ARM64) · `rustc 1.99.1` (Edition 2024, `#![forbid(unsafe_code)]`) · Docker `apache/kafka` `3.9.2`–`4.4.0` · OpenJDK 25 / Maven · Go 1.26.3 · Python 3.14.4 · Node.js 26.0.0。

---

## 1. 测试结果总览

| 验证层次 | 测试范围与工具 | 实测结果 | 覆盖核心指标 |
|---|---|---|---|
| **L1. 单元测试与代码质量** | `cargo test --workspace` + `clippy -D warnings` + `cargo-llvm-cov` | **全部通过**（0 warning） | 全仓库行覆盖率 **84.60%**（12,408 / 14,666 行，门禁 ≥ 80%） |
| **L2. 跨版本 × 多协议栈兼容矩阵** | **7 个 Broker 目标**（Apache Kafka `3.9.2`–`4.4.0` + `RustKafka`）× **7 套客户端套件**（6 套独立协议栈） | **49 / 49 组全部 PASS** | 单目标 **97** 用例，全矩阵累计 **679** 项测试（Kafka 3.9 按版本特性跳过 KIP-848 共 6 项，其余 673 项实跑全绿） |
| **L3. 真实客户端安全、压缩与重启持久化** | Java / Go / Python / Rust 真实外部客户端直连 RustKafka | **全部 PASS**（Phase 1–3） | TLS + mTLS、SASL（PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER）、ACL 越权拦截、Delegation Token、Log Compaction、停机重启恢复 |
| **L4. 本机 3 节点集群与混沌故障转移** | 本机 3 节点 RustKafka 集群（`:39092/:39093/:39094`）× Java / Go / Python / Rust | **全部 PASS**（29 秒） | 3 Broker + 3 Raft Voters、`RF=3`/`min.insync.replicas=2`、跨节点路由/消费组/EOS 事务、**硬杀 Node 3 (`SIGKILL`) 自动切主零丢失 + 重启自动追平恢复 ISR=3** |

---

## 2. L1：工作区单元测试与 LLVM 行覆盖率明细

通过 `./scripts/coverage.sh`（基于 `cargo-llvm-cov`）执行全仓库 14 个 Crate 的单元与集成测试，强制校验总行覆盖率 **≥ 80%**：

- `cargo test --workspace`：14 个 Crate 全部通过（含 TCP 端到端协议套件、真实 3 节点内存集群 `acks=all` 复制、Admin HTTP/Web UI/Prometheus、CLI 全命令测试）
- `cargo clippy --workspace --all-targets -- -D warnings`：**0 warning**
- 内存安全基线：全仓库启用 `#![forbid(unsafe_code)]`，**0 行 `unsafe` 代码**
- 核心模块实测行覆盖率摘要（总计 **84.60%**，12,408 / 14,666 行）：

| Crate | 主要职责 | 行覆盖率 |
|---|---|---|
| `rk-replication` | Leader 水位推进、ISR 缩扩容、KIP-101 截断与优雅切主 | **99.09%** |
| `rk-protocol-gen` | Kafka 官方 JSON Schema 代码生成器（186 份 Schema） | **93.65%** |
| `rk-storage` (`manager`/`log`/`segment`/`compaction`/`index`) | 分段日志、稀疏索引、日志压缩、损坏恢复、JBOD 管理 | **85.85% – 100.00%** |
| `rk-admin-http` | 内置 Web 控制台、健康探针 `/readyz`、Prometheus `/metrics` | **92.31%** |
| `rk-protocol` (`lib`/`wire`/`compression`/`record_batch`) | 帧编解码、CRC32C、5 种压缩、RecordBatch v2 | **83.33% – 96.55%** |
| `rk-security` (`acl`/`quota`/`sasl`/`tls`) | ACL 鉴权、配额限流、PLAIN/SCRAM/OAUTHBEARER、TLS/mTLS | **70.99% – 98.37%** |
| `rk-broker` (`dispatcher`/`broker`/`purgatory`) | 55 个 Kafka API 路由分发、长轮询 Purgatory、连接管理 | **69.44% – 100.00%** |
| `rk-raft` | 基于 `openraft` 的控制面 Raft 共识与 Leader 透明转发 | **70.19%** |

---

## 3. L2：跨版本 × 6 套独立协议栈兼容性矩阵（49/49 PASS）

为避免“只测同一种底层库导致盲区”，我们覆盖了全球生产环境 95% 以上客户端所依赖的 **6 套完全独立的底层 Kafka 协议栈**（包括偏爱老版本非 flexible 帧头的存量客户端）：

### 3.1 参与验证的 6 套独立协议栈（7 个测试套件）

| 套件标识 | 语言与客户端库 | 底层协议栈 | 生态代表范围 | 单目标用例数 | 测试源码 |
|---|---|---|---|---:|---|
| `java` | Apache Kafka `kafka-clients 3.9.1` | 官方 Java 协议栈 | Java / Scala / Kotlin / Spring / Flink / Spark | **22** | [`KafkaCompatTest.java`](../tests/compat/java/src/test/java/io/rustkafka/compat/KafkaCompatTest.java) |
| `go` | `twmb/franz-go v1.18.1` | 现代纯 Go 协议栈 | 现代 Go 微服务 | **16** | [`compat_test.go`](../tests/compat/go/compat_test.go) |
| `go-sarama` | `IBM/sarama v1.62.0` | 经典纯 Go 协议栈 | 存量 Go / 云原生生态 | **10** | [`sarama_compat_test.go`](../tests/compat/go-sarama/sarama_compat_test.go) |
| `python` | `confluent-kafka 2.16.2` | `librdkafka 2.16.0` (C) | C / C++ / Python / PHP(`php-rdkafka`) / .NET / Ruby | **17** | [`test_kafka_compat.py`](../tests/compat/python/test_kafka_compat.py) |
| `python-ng` | `kafka-python-ng 2.2.3` | 纯 Python 协议栈 | 无 C 依赖的数据/AI 脚本与老项目 | **8** | [`test_kafka_python_ng.py`](../tests/compat/python/test_kafka_python_ng.py) |
| `rust` | `rdkafka 0.37` | `librdkafka 2.16.0` (C) | Rust 生态与异步客户端 | **14** | [`compat.rs`](../tests/compat/rust/tests/compat.rs) |
| `node` | `kafkajs 2.2.4` | 纯 JS 独立协议栈 | Node.js / TypeScript 微服务（大量老版本 API） | **10** | [`compat.test.mjs`](../tests/compat/node/compat.test.mjs) |
| **合计** | **5 门语言 / 7 套客户端** | **6 套独立底层实现** | — | **97 / 目标** | [`run_matrix.sh`](../tests/compat/run_matrix.sh) |

### 3.2 7 个 Broker 目标实测矩阵（49/49 PASS）

| Broker 目标 | 版本 / 镜像 | 端口 | `java` (22) | `go` (16) | `go-sarama` (10) | `python` (17) | `python-ng` (8) | `rust` (14) | `node` (10) |
|---|---|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| `kafka-3.9` | `apache/kafka:3.9.2` | `:29092` | PASS* | PASS | PASS | PASS* | PASS | PASS* | PASS |
| `kafka-4.0` | `apache/kafka:4.0.2` | `:29093` | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| `kafka-4.1` | `apache/kafka:4.1.2` | `:29094` | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| `kafka-4.2` | `apache/kafka:4.2.2` | `:29095` | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| `kafka-4.3` | `apache/kafka:4.3.2` | `:29096` | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| `kafka-4.4` | `apache/kafka:4.4.0` | `:29097` | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| **`rustkafka`** | `target/release/rustkafka` | `:29098` | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** |

> `*` 注：Apache Kafka `3.9.2` 尚未启用 GA 版 KIP-848 协议，因此 `kafka-3.9` 上自动跳过 Java/Python/Rust 各 2 项 KIP-848 用例（共 6 项）；Kafka `4.0`–`4.4` 与 `rustkafka` 上全部 **97/97 项用例零跳过实跑通过**。

### 3.3 单节点场景覆盖明细表

| 场景大类 | 已验证的具体操作与断言 | 覆盖套件 |
|---|---|---|
| **集群与元数据** | `ApiVersions` 版本协商、`DescribeCluster`、`DescribeLogDirs`、Broker 级 `DescribeConfigs`、`ListPartitionReassignments`、`ElectLeaders`、按 **TopicId (UUID)** 查询（KIP-516） | Java, Go, Sarama, Python, Py-NG, Rust, Node |
| **Topic 生命周期与配置** | 建/查/列/删 Topic、建主题自定义配置、重复建主题报错（`TopicExists`）、扩容分区（`CreatePartitions` 3→5）、配置修改与删除（`IncrementalAlterConfigs` / `AlterConfigs`） | 全部 7 套 |
| **生产全路径** | `acks=0 / 1 / all`、全 5 种压缩（`none / gzip / snappy / lz4 / zstd`）、自定义 Timestamp、自定义 Headers、**重复 Header Key 保序**、Tombstone（`value=null`）、`null` Key、**空字符串 `""` 与 `null` 区分**、200 条异步批量（`linger.ms` + 回调）、**512KB 大消息 SHA-256 / 逐字节校验**、Key 哈希分区确定性 FIFO 保序 | 全部 7 套（注：Node/Py-NG 测内置无额外原生扩展依赖的 `none` + `gzip`，其余 5 套测全 5 种压缩） |
| **幂等与事务（EOS）** | 幂等生产（`enable.idempotence=true`）、`DescribeProducers`、单 Topic 与**跨 Topic 原子事务提交**、事务性偏移提交（`SendOffsetsToTransaction`）、事务中止回滚、`read_committed` 严格过滤中止消息、**`read_uncommitted` vs `read_committed` 实测对比**、`ListTransactions` / `DescribeTransactions`、**僵尸生产者隔离（`ProducerFenced` 及旧版 `EndTxn v0` 降级 `INVALID_PRODUCER_EPOCH`）** | Java, Go, Sarama, Python, Rust, Node |
| **消费与消费组** | 手动 `assign` / `seek` / `seekToBeginning` / `seekToEnd`、高低水位查询、`offsetsForTimes`（含**单 Batch 内精确消息级时间戳定位**）、Consumer 长轮询即时唤醒（`fetch.min.bytes` + `fetch.max.wait.ms`）、Classic 消费组提交与断点续读、**多消费者在线 Rebalance 与单实例退出自动接管**、**静态成员（`group.instance.id`）重启续读与显式摘除（`RemoveMembersFromConsumerGroup`）**、`pause`/`resume`、自动提交与 `auto.offset.reset=latest`/`none`、**正则订阅（Regex/Pattern）**、消费组 Admin（`List`/`Describe`/`AlterOffsets`/`DeleteOffsets`/`DeleteGroups`） | 全部 7 套 |
| **KIP-848 新消费协议** | `group.protocol=consumer`（`ConsumerGroupHeartbeat v0/v1`）单消费者收发与提交、**双消费者在线分片 Rebalance 与故障接管** | Java, Python (`librdkafka`), Rust (`librdkafka`) |
| **运维与边界错误码** | `DeleteRecords` 推进低水位、Client Quotas 增查删、非法 Topic 名（`InvalidTopicException`）、非递增分区数（`InvalidPartitions`）、未知 Topic（`UnknownTopicOrPartition`）、Topic 级 `max.message.bytes` 超限拦截（`MessageTooLarge`）、删除活跃消费组（`NonEmptyGroup`） | 全部 7 套 |

---

## 4. L3：真实外部客户端安全认证、日志压缩与重启持久化验证

通过 [`tests/compat/run_security_and_durability.sh`](../tests/compat/run_security_and_durability.sh) 针对 RustKafka 运行 3 个独立阶段（全部 PASS）：

| 阶段 | 验证场景 | 参与的真实客户端 | 正向与负向断言 | 结果 |
|---|---|---|---|:-:|
| **Phase 1：SASL + ACL + Token** | `SASL/PLAIN`、`SASL/SCRAM-SHA-256`、`SASL/SCRAM-SHA-512`（经 `AlterUserScramCredentials` 动态下发）、`SASL/OAUTHBEARER` (HS256 JWT)、ACL 授权、`DelegationToken` 全生命周期 | Java, Go (`franz-go`), Python (`confluent-kafka`), Rust (`rdkafka`) | 错误密码/错误 JWT 签名均被拒（`SaslAuthenticationFailed`）；无 ACL 权限 Topic 实测返回 `TopicAuthorizationFailed`；有权限读写与 Token 创建/查询/续期/吊销全部通过 | **PASS** |
| **Phase 2：TLS + mTLS** | 使用临时 CA + SAN 服务端证书 + 客户端证书强制 `require_client_cert = true` | Java (PKCS12), Go (`crypto/tls`), Python (`OpenSSL`), Rust (`OpenSSL`) | 缺少客户端证书的连接被 TLS 握手拒绝；携带合法证书的四语言客户端端到端建主题、生产、消费通过 | **PASS** |
| **Phase 3：日志压缩与重启持久化** | `cleanup.policy=compact`（`segment_size = 4KB`, `delete.retention.ms = 0`）+ 完整停机后同 `--data-dir` 重启 | Python (`confluent-kafka`) | 封存段完成日志压缩（同 Key 保留最新值、历史旧值与 Tombstone 清理）；Broker 停机重启后，全部 Topic 元数据、历史消息与**已提交消费组位点 100% 保留零丢失** | **PASS** |

---

## 5. L4：本机 3 节点集群与真实 `SIGKILL` 混沌故障转移验证

通过 [`scripts/cluster-3node.sh`](../scripts/cluster-3node.sh) 在本机以 3 组端口部署真实 3 节点 RustKafka 集群（`127.0.0.1:39092 / 39093 / 39094`），并由 [`tests/compat/run_cluster_matrix.sh`](../tests/compat/run_cluster_matrix.sh) 仅以单入口 `127.0.0.1:39092` 引导四门语言完成实测（29 秒全绿）：

- **拓扑与共识校验（Java / Go / Python / Rust）**：`DescribeCluster` 返回 3 个活跃 Broker（3 个机架 `rack-a/b/c`）与活跃 Controller，`DescribeMetadataQuorum` 返回 3 个 Raft Voters。
- **多副本分布与 `acks=all` 跨节点路由**：创建 `partitions=6, replication.factor=3, min.insync.replicas=2` 主题，验证 6 个分区的 Leader 均匀分布在全部 3 个节点且所有分区 `ISR=3`，单种子引导后客户端自动路由至 3 个节点完成 `acks=all` 生产与消费。
- **跨节点消费组与跨节点 EOS 事务**：Classic 与 KIP-848 消费组在 3 节点集群正常消费与提交；跨 3 节点 6 分区的 EOS 事务（Commit + Abort + `read_committed`）通过远端 `WriteTxnMarkers` RPC 原子生效，无中止数据泄漏。
- **分区重分配与选主**：在 3 节点集群上执行 `AlterPartitionReassignments` 与 `ElectLeaders(PREFERRED)` 验证通过。
- **真实 `SIGKILL` 硬宕机故障转移与重启恢复**：
  1. 写入 30 条 `acks=all` 预置数据后，直接 `kill -9` 硬杀 Node 3；
  2. Controller 在约 3 秒内探测到 Node 3 失联并自动执行 `FenceBroker`，原 Node 3 领衔分区自动切主至 Node 1/2，所有分区 `ISR` 缩减为 2；
  3. 宕机期间继续以 `acks=all` 写入 30 条新数据（满足 `min.insync.replicas=2`），校验全部 60 条数据零丢失；
  4. 重启 Node 3 后，自动跳过重复 `add_learner` 重新加入集群、追平全部 60 条日志并自动恢复 `ISR=3`。

---

## 6. 测试中实际暴露并根治的 10 个真实问题

外部真实客户端矩阵直接暴露并推动修复了以下 10 处生产级问题（全部定位根因修复，未做测试降级）：

1. **RecordBatch CRC 算法修正**：由 IEEE CRC32 修正为 Kafka 规范要求的 Castagnoli **CRC32C**（`rk-protocol`）。
2. **KIP-848 `ConsumerGroupHeartbeat` 升级至 v0–v1**：补齐 Kafka 4.0 GA 的 `SubscribedTopicRegex` 字段与空 `server_assignor` 归一化，打通 `librdkafka 2.16` 与 Java 客户端。
3. **Classic 多消费者两阶段 Rebalance 屏障**：补齐 `JoinGroup` 汇聚等待、`SyncGroup` Follower 等待 Leader 下发，并按 `rebalance_timeout_ms` 动态控制等待上限，修复 `kafkajs` 默认 5s 长拉取引发的乒乓。
4. **KIP-588 旧版事务错误码降级**：`EndTxn` / `AddPartitionsToTxn` / `AddOffsetsToTxn` 在 `< v2`（及 `Produce < v8`）下将 `PRODUCER_FENCED (90)` 精确降级为 `INVALID_PRODUCER_EPOCH (47)`，修复老协议栈报未知错误码问题。
5. **Batch 内精确消息级时间戳查找**：`ListOffsets(timestamp)` 命中 Batch 后解码批内记录定位精确 `(timestamp, offset)`。
6. **多节点 `FindCoordinator` 路由统一**：由返回本节点改为确定性路由至活跃 Raft Controller。
7. **跨节点 `EndTxn` 远端 `WriteTxnMarkers` RPC**：事务协调器向远端分区 Leader 发送控制批次标记。
8. **Controller 节点存活探测与重启修复**：新增 Peer TCP 探活自动 `FenceBroker`；修复 `openraft` 重启时因小写 `"not allowed"` 报错导致持久节点重启失败的问题；重启节点跳过已有 voter 的 `add_learner`。
9. **RFC 5802 SCRAM 动态凭证派生修复**：`AlterUserScramCredentials` 现正确从 `SaltedPassword` 派生 `StoredKey` 与 `ServerKey`。
10. **协议边界与持久化细节**：修复按 TopicId (UUID) 查询被空串 `name` 遮蔽、支持 `LeaveGroup` 按 `group_instance_id` 摘除静态成员、严格校验 Topic 字符集与 Topic 级 `max.message.bytes`、接入后台 `cleanup.policy=compact` 定期压缩与消费位点磁盘持久化。

---

## 7. 未覆盖场景与已知限制（透明声明）

为确保评估者对当前成熟度有完全准确的预期，以下场景**尚未覆盖或处于待完善状态**：

### 7.1 协议与架构功能边界（尚未实现 / 路线图规划）
- **控制面 Controller 宕机时的实时组/事务状态无损迁移**：当前单机/集群的 `GroupCoordinator` 与 `TransactionCoordinator` 运行在活跃 Raft Controller 节点内存中，消费组偏移量已做本地磁盘持久化，但尚未将 `__consumer_offsets` 与 `__transaction_state` 全量通过多副本状态机实时复制到其余 Controller 节点。如果 **Controller 节点自身发生硬宕机** 触发切主，进行中的未提交事务或内存态消费组需由客户端重新建组/重试。
- **Kafka 4.x 新兴/可选扩展特性**：不支持 Kafka 4.0+ 预览版队列协议 **Share Groups (KIP-932)** 与 **分层存储 Tiered Storage (KIP-405)**。
- **远古协议包袱**：不支持 Kafka 0.x / 1.x 的 Magic v0/v1 消息格式写入（现代客户端默认均为 RecordBatch v2）。
- **认证与跨机房生态**：暂未实现 **Kerberos / GSSAPI**（已支持并实测 PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER / TLS / mTLS / ACL / Delegation Token）；暂未测试跨地域 MirrorMaker 2。

### 7.2 尚未完成的测试维度
- **正式同硬件性能基准对比（Benchmark）**：尚未在裸机 Linux + NVMe + 10GbE/25GbE 环境下发布与 Apache Kafka 的 OpenMessaging Benchmark / `kafka-producer-perf-test` 正式对比数据（目前仅通过内置 `rustkafka perf` 验证功能链路）。
- **Linux `io_uring` 后端实测**：当前全部验证运行在 macOS ARM64（POSIX I/O 后端），Linux 生产环境 `io_uring` 与 `sendfile` 零拷贝路径尚需在 Linux 6.x 机器上独立回归。
- **长稳压测与复杂网络混沌测试**：尚未完成 24 小时以上长稳浸泡（内存/FD/磁盘满载压力）以及 Jepsen 级网络分区（脑裂、丢包、高延迟抖动、时钟回拨）仿真测试；当前混沌测试覆盖的是单节点 `SIGKILL` 硬杀与重启恢复。
- **重型大数据生态框架集成测试**：尚未直接挂载真实 Apache Flink、Spark Structured Streaming、Kafka Connect、Kafka Streams 与 Debezium 集群跑端到端流水线（它们底层均依赖官方 Java `kafka-clients`，核心协议已覆盖，但仍建议生产迁移前做业务影子流量验证）。

---

## 8. 一键复现全部测试

```bash
# 1. RustKafka 工作区单测 + Clippy 零告警 + LLVM 行覆盖率门禁 (>= 80%)
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
./scripts/coverage.sh

# 2. 启动本机 6 个单节点 Apache Kafka (3.9.2 - 4.4.0) Docker 容器
./tests/compat/docker/kafka.sh up

# 3. 跑通 7 目标 × 7 套客户端 = 49 组全兼容矩阵（也可按 TARGETS / LANGS 按需筛选）
./tests/compat/run_matrix.sh
# 示例：仅跑 RustKafka 与 Kafka 4.4 的 Java + Node + Sarama
TARGETS="kafka-4.4 rustkafka" LANGS="java node go-sarama" ./tests/compat/run_matrix.sh

# 4. 跑通 4 语言安全认证 (TLS/mTLS/SASL/SCRAM/OAUTH/ACL/Token) + 日志压缩 + 重启持久化
./tests/compat/run_security_and_durability.sh

# 5. 跑通本机 3 节点 RustKafka 集群 4 语言全功能 + 真实 SIGKILL 混沌故障转移
./tests/compat/run_cluster_matrix.sh
```
