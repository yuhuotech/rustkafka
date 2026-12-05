# RustKafka 测试与兼容性验证报告

> **评估口径**：本文档基于真实代码与实测运行结果编写，**不虚标、不隐藏缺口**，旨在帮助评估者在决定是否试用或迁移至 RustKafka 之前，清晰了解：**已经测了什么、哪些场景已实跑通过、哪些场景尚未覆盖或存在已知边界，以及如何在本机一键复现全部测试**。
>
> **最近一次全量验证环境**：macOS (ARM64) · `rustc 1.99.1` (Edition 2024, `#![forbid(unsafe_code)]`) · Docker `apache/kafka` `3.9.2`–`4.4.0` · OpenJDK 25 / Maven · Go 1.26.3 · Python 3.14.4 · Node.js 26.0.0。

---

## 1. 测试结果总览

| 验证层次 | 测试范围与工具 | 实测结果 | 覆盖核心指标 |
|---|---|---|---|
| **L1. 单元测试与代码质量** | `cargo test --workspace` + `clippy -D warnings` + `cargo-llvm-cov` | **全部通过**（0 warning） | 全仓库行覆盖率 **84.14%**（17,621 / 20,943 行，门禁 ≥ 80%），59 个已实现 Kafka API，0 `unsafe` |
| **L2. 跨版本 × 多协议栈兼容矩阵** | **7 个 Broker 目标**（Apache Kafka `3.9.2`–`4.4.0` + `RustKafka`）× **7 套客户端套件**（6 套独立协议栈） | **49 / 49 组全部 PASS** | 单目标 **97** 用例，全矩阵累计 **679** 项测试（Kafka 3.9 按版本特性跳过 KIP-848 共 6 项，其余 673 项实跑全绿） |
| **L3. 真实客户端安全、压缩与重启持久化** | Java / Go / Python / Rust 真实外部客户端直连 RustKafka | **全部 PASS**（Phase 1–3） | TLS + mTLS、SASL（PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER）、ACL 越权拦截、Delegation Token、Log Compaction、停机重启恢复 |
| **L4. 本机 3 节点集群与双阶段 `SIGKILL` 混沌故障转移** | 本机 3 节点 RustKafka 集群（`:39092/:39093/:39094`）× Java / Go / Python / Rust | **全部 PASS** | 3 Broker + 3 Raft Voters、`RF=3`/`min.insync.replicas=2`、跨节点路由/消费组/EOS 事务、**硬杀数据节点 Node 3 + 硬杀活跃 Controller Node 1（`SIGKILL`）自动选主、位点零丢失 + 重启恢复 ISR=3** |
| **L5. 极端混沌仿真与前沿协议内核验证** | 内置 `ChaosNetworkController` + `FaultInjectingIo (ENOSPC)` + 协议端到端套件 | **全部 PASS** | 脑裂分区（`[1]` vs `[2,3]` 与 `1-1-1` CP 防护）、盘满 `ENOSPC` 降级与恢复、多轮组合混沌 16/16 线性一致性、KIP-932、KIP-405、OIDC JWKS 热轮转、纯 Rust Kerberos/GSSAPI、RecordBatch v0/v1 |
| **L6. 真实外部基础设施与 Kafka 4.1 官方队列客户端联调** | 真实 **VersityGW S3** + 真实 **MIT `krb5kdc`** + 真实 **Keycloak 26 OIDC** + 官方 **`kafka-clients 4.1.1` `KafkaShareConsumer`** | **4 / 4 全部 PASS** | 严格 AWS SigV4 上传/驱逐/重启后冷段回读；真实 MIT keytab + JDK JGSS 双向握手与 ACL 身份映射；Keycloak RS256 远程 JWKS + `aud` 校验；官方 4.1.1 `KafkaShareConsumer` 并发抢占与显式 ACK/Release/Reject |
| **L7. 四大重型计算生态真实流水线与同机官方基准** | **Kafka Streams 3.9.1** + **Kafka Connect 3.9.2 分布式** + **Apache Flink 1.20.1** + **Apache Spark 3.5.4** + 官方 `kafka-*-perf-test.sh` | **4 / 4 生态全部 PASS** | Streams RocksDB + `EXACTLY_ONCE_V2`（6.58s）、Connect 分布式 REST API（13s）、Flink `EXACTLY_ONCE` 2PC（7.28s）、Spark 两阶段 Checkpoint 续传 + 状态聚合（16.64s）；同机冷启动 35ms vs 7,625ms |

---

## 2. L1：工作区单元测试与 LLVM 行覆盖率明细

通过 `./scripts/coverage.sh`（基于 `cargo-llvm-cov`）执行全仓库 14 个 Crate 的单元与集成测试，强制校验总行覆盖率 **≥ 80%**：

- `cargo test --workspace`：14 个 Crate 全部通过（含 TCP 端到端协议套件、真实 3 节点内存集群 `acks=all` 复制、Admin HTTP/Web UI/Prometheus、CLI 全命令测试）
- `cargo clippy --workspace --all-targets -- -D warnings`：**0 warning**
- 内存安全基线：全仓库启用 `#![forbid(unsafe_code)]`，**0 行 `unsafe` 代码**
- 核心模块实测行覆盖率摘要（总计 **84.14%**，17,621 / 20,943 行）：

| Crate | 主要职责 | 行覆盖率 |
|---|---|---|
| `rk-replication` | Leader 水位推进、`last_caught_up_ms` ISR 缩扩容、KIP-101 截断与优雅切主 | **99.11%** |
| `rk-protocol-gen` | Kafka 官方 JSON Schema 代码生成器（186 份 Schema） | **93.65%** |
| `rk-storage` (`io`/`manager`/`log`/`segment`/`compaction`/`tiered`) | 分段日志、稀疏索引、日志压缩、`ENOSPC` 故障注入与回滚、KIP-405 S3/LocalDir 分层存储 | **66.76% – 100.00%** |
| `rk-admin-http` | 内置 Web 控制台、健康探针 `/readyz`、Prometheus `/metrics` | **92.31%** |
| `rk-protocol` (`lib`/`wire`/`compression`/`record_batch`) | 帧编解码、CRC32C/CRC32 IEEE、5 种压缩、RecordBatch v0/v1/v2 双向转换 | **83.33% – 96.55%** |
| `rk-security` (`acl`/`quota`/`sasl`/`tls`/`jwks`/`kerberos`) | ACL 鉴权、配额限流、PLAIN/SCRAM/OIDC JWKS 热轮转、纯 Rust Kerberos/GSSAPI、TLS/mTLS | **46.54% – 99.02%** |
| `rk-broker` (`broker`/`dispatcher`/`purgatory`/`replication_task`) | 59 个 Kafka API（含 KIP-932）分发、KIP-405 冷读、Controller 崩溃恢复、混沌验证 | **72.49% – 100.00%** |
| `rk-raft` | 基于 `openraft` 的控制面 Raft 共识、Leader 转发、`ChaosNetworkController` 分区仿真 | **78.32%** |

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
- **双阶段真实 `SIGKILL` 硬宕机故障转移与重启恢复**：
  1. **Phase 1（硬杀数据节点 Node 3）**：写入 30 条 `acks=all` 后 `kill -9` Node 3 → Controller 在 ~3 秒内自动 `FenceBroker` 并切主至 Node 1/2（ISR=2）→ 继续写入 30 条 `acks=all`（总 60 条零丢失）→ 重启 Node 3 自动追平恢复 ISR=3。
  2. **Phase 2（硬杀活跃 Raft Controller Node 1）**：直接 `kill -9` 活跃 Raft Leader Node 1 → 剩余 Node 2/3 自动选举新 Controller 并将全部分区切主至 Node 2/3（ISR=2）→ **验证此前 KIP-848 消费组提交的全部 30 条偏移量 100% 保留零丢失** → 继续 `acks=all` 写入 12 条新消息 → 重启 Node 1 自动重新加入集群并追平恢复 ISR=3（Python 全套含双阶段杀主仅 11.95 秒通过）。

---

## 5.5 L5：极端混沌仿真、线性一致性与前沿协议验证

除常规兼容测试外，我们在 `rk-raft`、`rk-storage`、`rk-security`、`rk-coordinator` 与 `rk-broker` 内置了高保真故障注入与真实加密测试，全部端到端自动化通过：

| 验证项 | 实测覆盖场景 | 对应测试源码 | 结果 |
|---|---|---|---|
| **硬杀活跃 Controller 无缝续跑进行中 EOS 事务** | 3 节点集群中提交消费组位点=42、在原 Controller 开启事务（`InitProducerId`→`AddPartitions`→`Produce(acks=all)`→`TxnOffsetCommit(88)`），中途非优雅硬杀原 Controller → 新 Controller 当选后保留位点=42 并直接受理 `EndTxn(commit)` 完成原子提交（位点推进至 88、`CompleteCommit`） | `e2e_cluster_kill_active_controller_seamless_group_and_txn_failover` | **PASS** |
| **网络分区脑裂防双主 + 1-1-1 全隔离 CP 保护** | `[Node 1 (原主)]` vs `[Node 2, 3]` 双向断网：多数派选出新主持续提交提案，孤立旧主提案被严格拒绝（零脑裂），愈合后旧主自动退位并追平；`1-1-1` 全隔离下全集群 3 节点拒绝提交提案，愈合后自动收敛 | `chaos_network_partition_minority_isolated_no_split_brain_and_total_split_cp_safety` | **PASS** |
| **磁盘写满 `ENOSPC` 受控降级与恢复** | `FaultInjectingIo` 配额触发真实 `ErrorKind::StorageFull (ENOSPC)`：Broker 返回标准 `KafkaStorageError (56)`、原子截断回滚保护历史数据零损坏、不 panic，释放配额后即刻恢复写入 | `e2e_disk_full_enospc_graceful_degradation_and_recovery` | **PASS** |
| **多轮组合混沌 + 线性一致性校验** | 3 节点真集群连续经历 Round 0 基准写 → Round 1 网络隔离原主 + 愈合自动 Unfence 回归 ISR=3 → Round 2 单节点盘满 `ENOSPC` 自动踢出 ISR + 恢复 → Round 3 硬杀活跃 Controller，最终全量读取校验全部 16/16 条客户端确认 `acks=all` 记录偏移与载荷 100% 一致、零丢失零分叉 | `chaos_multi_round_linearizability_partition_disk_full_and_controller_kill` | **PASS** |
| **KIP-932 Share Groups 队列消费** | 启用官方 API Key 76–79（`ShareGroupHeartbeat`/`Describe`/`Fetch`/`Acknowledge`）；验证双消费者并发抢占同一单分区不重叠偏移、`Accept`/`Release`/`Reject`、跨成员非法 ACK 拦截（`InvalidRecordState`）、退组及锁过期自动重投递增 `delivery_count` 与 `max_delivery_count` 归档 | `e2e_kip932_share_groups_concurrent_queue_ack_release_reject_and_leave` | **PASS** |
| **KIP-405 分层存储 + 原生 S3 SigV4** | 启动校验 `AWS4-HMAC-SHA256` 签名的本地 S3 兼容 Server；滚动封存多段后卸载上传至 S3、物理删除本地旧段（`local_log_start_offset > 0`），标准 Kafka `Fetch(offset=0)` 无缝跨越 S3 冷段与本地热段完整读回全部记录；另测 `LocalDirRemoteStorage` | `e2e_kip405_tiered_storage_s3_sigv4_offload_local_eviction_and_transparent_fetch` | **PASS** |
| **OAUTHBEARER 远程 OIDC JWKS 热轮转** | 启动本地真实 OIDC JWKS HTTP 服务；验证 ES256/EdDSA（支持 RS256/384/512, ES256/384, EdDSA）签名及 `iss`/`aud`/`exp` 校验；**服务端热切新 `kid` 公钥后无需重启 Broker 自动刷新并放行** | `oidc_jwks_remote_es256_eddsa_and_zero_downtime_key_rotation` & `e2e_oidc_jwks_and_kerberos_gssapi_sasl_auth` | **PASS** |
| **100% 纯 Rust Kerberos / GSSAPI** | 解析/生成标准 MIT `krb5.keytab` v0x0502、RFC 3962 `aes128/256-cts-hmac-sha1-96` 真加解密、RFC 4120/4121/4752 `AP-REQ`/`AP-REP`/`GSS_Wrap` 完整 3 步双向认证握手、过期/时钟偏移/错密钥/重放攻击拦截 | `kerberos_keytab_aes128_aes256_gssapi_handshake_and_security_guards` & `e2e_oidc_jwks_and_kerberos_gssapi_sasl_auth` | **PASS** |
| **RecordBatch v0 / v1 读写兼容** | MessageSet v0/v1（含 IEEE CRC32 与嵌套 gzip/snappy/lz4）Produce 自动无损升级为 v2 落盘；老版 Fetch v0–v3 自动降级编码为对应 v0/v1（跳过事务控制批次） | `legacy_message_set_v0_and_v1_upconvert_and_downconvert` & `e2e_legacy_message_set_v0_v1_produce_and_fetch` | **PASS** |

---

## 5.6 L6：真实外部基础设施与官方 Kafka 4.1 队列客户端实测

在 L5 内置协议验证之上，我们在本机通过真实 Docker 服务端与官方 Java 客户端完成了 **4 项端到端真实软件栈互操作验证**（一键脚本：[`tests/compat/run_ecosystem_and_infra.sh`](../tests/compat/run_ecosystem_and_infra.sh)）：

| 联调目标 | 真实外部组件与客户端 | 实测验证链路 | 脚本源码 | 结果 |
|---|---|---|---|---|
| **KIP-405 真实 S3 分层存储** | 真实 **VersityGW S3 Server**（严格校验 `AWS4-HMAC-SHA256`）+ `confluent-kafka` | 自动按 2KB 滚动并上传 14 个封存段至真实 S3、物理删除本地旧段（`0..8`）、重启前冷热透明拉回 30/30 条、**完整停机重启 Broker 后验证 `low=0, high=30` 并从 S3 冷段透明消费全部 30/30 条** | [`test_real_s3_tiered.sh`](../tests/compat/infra/test_real_s3_tiered.sh) | **PASS** |
| **真实 MIT Kerberos KDC + Java JGSS** | 真实 **MIT `krb5kdc` + `kadmin.local`** 容器 + 官方 `kafka-clients 3.9.1`（JDK `Krb5LoginModule` / `sun.security.jgss`） | 真实 `kadmin.local` 生成 `kafka/localhost@RUSTKAFKA.LOCAL`、`alice`、`bob` keytab；`alice` 通过真实 TGT + 双向 `AP-REQ`/`AP-REP` + RFC 4121 `GSS_Wrap` 认证建 Topic 并收发 10/10 条；`bob` 认证成功映射为 `User:bob` 后被 ACL 精准拦截 `TopicAuthorizationException` | [`test_real_mit_kerberos.sh`](../tests/compat/infra/test_real_mit_kerberos.sh) | **PASS** |
| **真实 Keycloak 26 OIDC + Java OAUTHBEARER** | 真实 **Keycloak 26.0.0** 容器 + 官方 `kafka-clients 3.9.1`（`OAuthBearerLoginCallbackHandler`） | 客户端按标准 OAuth2 `client_credentials` 向 Keycloak 拉取真实 RS256 Access Token，RustKafka 远程访问 Keycloak `/protocol/openid-connect/certs` JWKS 端点完成公钥验签及 `iss`/`aud`/`exp` 校验；无 `rustkafka` Audience 的其他应用 Token 被精准拒签 | [`test_real_oidc_keycloak.sh`](../tests/compat/infra/test_real_oidc_keycloak.sh) | **PASS** |
| **官方 Kafka 4.1.1 `KafkaShareConsumer`** | 官方 `org.apache.kafka:kafka-clients:4.1.1` `KafkaShareConsumer`（KIP-932 v1 协议） | 双 `KafkaShareConsumer` 并发抢占同一单分区 12 条消息，显式 `AcknowledgeType.ACCEPT` / `RELEASE`（触发重投并再次接受）/ `REJECT`（归档不重投），**0.508s** 全通过 | [`test_share_consumer_4x.sh`](../tests/compat/ecosystem/test_share_consumer_4x.sh) | **PASS** |

---

## 5.7 L7：四大重型大数据计算生态流水线与同机官方基准实测

### 5.7.1 四大重型计算与集成生态端到端流水线（全部 PASS）

| 生态框架 | 真实版本与运行形态 | 实测端到端流水线场景 | 脚本源码 | 耗时 / 结果 |
|---|---|---|---|---|
| **Apache Kafka Streams** | 官方 `kafka-streams 3.9.1` + RocksDB | ① 有状态 WordCount（自动建内部 Repartition + Compacted Changelog Topic + RocksDB StateStore + `DeleteRecords`）；② **`processing.guarantee=exactly_once_v2`** 有状态 `reduce` 聚合 + `read_committed` 校验（`acct-A=55, acct-B=550`） | [`test_kafka_streams.sh`](../tests/compat/ecosystem/test_kafka_streams.sh) | **6.58s / PASS** |
| **Apache Kafka Connect（分布式模式）** | 官方 `apache/kafka:3.9.2` `connect-distributed.sh` 容器 + REST API (`:8083`) | 自动创建并初始化 `connect-configs`/`connect-offsets`/`connect-status` 3 个内部 Topic、走 `protocol_type="connect"` 组协调，通过 REST API 注册 `FileStreamSourceConnector` 与 `FileStreamSinkConnector`，校验双 Connector `RUNNING`、批 1（15 行）+ 实时追加（10 行）端到端 25/25 字节级一致 | [`test_kafka_connect_distributed.sh`](../tests/compat/ecosystem/test_kafka_connect_distributed.sh) | **13s / PASS** |
| **Apache Flink** | 官方 `flink-streaming-java 1.20.1` + `flink-connector-kafka 3.4.0-1.20`（JDK 17 MiniCluster） | `KafkaSource`（3 分区读取）→ 有状态 `keyBy().sum(1)` → `KafkaSink`（**`DeliveryGuarantee.EXACTLY_ONCE` 两阶段提交 2PC + Checkpoint**）→ `read_committed` 校验全量 12/12 条事务提交结果（`alpha=60, beta=120, gamma=90`） | [`test_flink_kafka.sh`](../tests/compat/ecosystem/test_flink_kafka.sh) | **7.28s / PASS** |
| **Apache Spark Structured Streaming** | 官方 `spark-sql 3.5.4` + `spark-sql-kafka-0-10_2.12:3.5.4`（JDK 17 `local[2]`） | ① 两阶段微批 + **同一 `checkpointLocation` 断点续传**（Phase 1 写 0..9 → Phase 2 追加 10..19 → 输出严格 20/20 零重复零漏读）；② 有状态流式聚合 `groupBy(dept).count()` 校验 `dept-a=10, dept-b=10` | [`test_spark_kafka.sh`](../tests/compat/ecosystem/test_spark_kafka.sh) | **16.64s / PASS** |

### 5.7.2 本机同口径官方性能工具基准对比（macOS ARM64 POSIX I/O）

通过 [`tests/compat/run_perf_compare.sh`](../tests/compat/run_perf_compare.sh) 在本机 Apple Silicon（macOS ARM64，单 JVM 官方压测工具 `apache/kafka:4.2.2` 自带 `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh`，200,000 条 × 1KB ≈ 195 MB，6 分区，`acks=1`，`batch.size=65536`，`linger.ms=5`，双方均使用操作系统 Page Cache 异步刷盘语义）实测对比：

> **客观说明**：下表为**本机 macOS ARM64 POSIX I/O 单压测客户端**对比数据（且 RustKafka 需额外经过一跳 Docker-to-Host 网桥），仅反映开发机单机相对表现，**不代表 Linux 裸机 `io_uring` + NVMe 多客户端极限压测**。

| 实测指标（200,000 × 1KB，6 分区） | RustKafka (release) | Apache Kafka 4.2.2 (KRaft) | 对比表现 |
|---|---:|---:|---:|
| **冷启动就绪耗时** | **35 ms** | 7,625 ms | **快 218×** |
| **Producer 吞吐（`acks=1`）** | **144,928 msg/s (141.53 MB/s)** | 106,440 msg/s (103.94 MB/s) | **+36%** |
| **Producer 延迟（avg / p50 / p95 / p99）** | **2.11 / 1 / 5 / 10 ms** | 8.45 / 6 / 25 / 34 ms | **低 3.4× – 6×** |
| **Consumer 端到端吞吐（含 Rebalance）** | **121,286 msg/s (118.44 MB/s)** | 65,104 msg/s (63.58 MB/s) | **快 1.86×** |
| **Consumer 纯 Fetch 吞吐** | **162,075 msg/s (158.28 MB/s)** | 92,851 msg/s (90.67 MB/s) | **快 1.75×** |
| **Consumer Rebalance 耗时** | **415 ms** | 918 ms | **快 2.2×** |
| **压测后进程内存占用（RSS）** | **323 MB**（含热尾缓存） | 401.6 MiB | **低 ~20%** |

---

## 6. 测试中实际暴露并根治的 21 个真实问题

外部真实客户端矩阵、高保真混沌测试以及真实外部设施（MIT KDC / VersityGW S3 / Kafka 4.1 客户端）直接暴露并推动修复了以下 21 处生产级问题（全部定位根因修复，未做测试降级）：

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
11. **`ClusterMetadata` 持久状态机 JSON 键类型修复**：将 `remote_segments` 与 `group_offsets` 从以 `TopicPartition` 结构体作 Map Key 改为嵌套 `BTreeMap<String, BTreeMap<PartitionId, ...>>`，根治持久化集群写入 `raft_sm.json` 时 `serde_json` 失败阻塞 Raft 选举的问题。
12. **脑裂退位旧主禁止转发陈旧 `FenceBroker`**：新增仅限本地 Leader 执行的 `ControllerRaftNode::propose_if_leader`，彻底杜绝网络分区愈合后旧主把错误怀疑转发给新主反手 fence 新主的隐患。
13. **网络分区愈合后自动 Unfence 恢复**：探活循环覆盖全部已注册节点（含 `fenced=true` 节点）并增加本节点自检 `BrokerHeartbeat`，分区愈合后自动解除 fence 并追平回归 ISR。
14. **盘满/卡死 Follower 精准缩容（`last_caught_up_ms`）**：修正 `rk-replication` 中原先无条件重置 `last_fetch_ms` 导致盘满仍发 Fetch 的副本永不退出 ISR 的内核缺陷，严格按 Kafka 规范仅在追平 `leader_leo` 时刷新 `last_caught_up_ms`。
15. **集群全节点 `ClusterId` 强一致复制**：引导阶段通过 Raft 提案 `MetadataCommand::SetClusterId` 同步给所有加入节点，解决客户端切主连向多节点时 `librdkafka` 报 `different ClusterId` 的隐患。
16. **选主窗口内 `Metadata.controller_id` 严格返回 `-1`**：在 Raft 选举切换瞬间返回标准 `NO_CONTROLLER (-1)` 并在 `FenceBroker` 清理失效控制器 ID，避免 `librdkafka` 死盯已死旧 Controller 导致管理请求超时。
17. **KIP-405 Broker 重启后冷段 `EARLIEST` 偏移与透明 `Fetch`**：在 `dispatcher/data.rs` 引入结合 Raft `remote_segments` 的 `effective_log_start_offset` 与 `has_remote_offset`，并按 `offload_interval_ms` 调度后台上传，彻底打通本地旧段驱逐并重启 Broker 后的 `ListOffsets(EARLIEST)` 与 offset 0 冷读。
18. **RFC 4121 `GSS_Wrap` 无加密模式 `EC` 与 `RRC` 修正**：经真实 MIT KDC + JDK `MessageToken_v2` 联调暴露 `Sealed=0` 报文头部 `EC` 必须为校验和长度 `12`（计算校验和时头部 `EC`/`RRC` 置 0）且验签需支持客户端 `RRC` 反旋转，已严格按 RFC 4121 §4.2.4 & §4.2.6.1 根治。
19. **RFC 4121 `GSS_Wrap` Key Usage 修正**：经真实 JDK `WrapToken_v2` 联调暴露无加密 `GSS_Wrap` 仍必须使用 `KG_USAGE_ACCEPTOR_SEAL (22)` / `KG_USAGE_INITIATOR_SEAL (24)`（而非 `GSS_GetMIC` 的 `23/25`），已永久修正。
20. **RFC 4752 `authzid` 完整 Kerberos 主体校验**：JDK `GssKrb5Client` 在安全层协商中携带完整主体名（如 `alice@RUSTKAFKA.LOCAL`），已保留含 Realm 的认证主体并在校验 `authzid` 时精准匹配同时阻止跨 Realm 冒充。
21. **KIP-932 升级至 Apache Kafka 4.1 GA v1 线协议**：实测官方 `kafka-clients 4.1.1` `KafkaShareConsumer` 要求 API 76–79 支持 v1（新增 `MaxRecords` / `BatchSize` / `AcquisitionLockTimeoutMs`，v1 移除 `PartitionMaxBytes`），已升级全部 8 份协议 Schema 与分发逻辑实现 v0/v1 双版本兼容。

---

## 7. 未覆盖场景与已知限制（透明声明）

此前列出的全部可本机验证项——包括高可用极端混沌（Controller 硬杀无缝迁移消费组与事务、网络分区防脑裂、盘满 `ENOSPC` 降级）、5 项前沿协议（KIP-932 v0/v1、KIP-405、纯 Rust Kerberos/GSSAPI、OIDC JWKS、RecordBatch v0/v1）、**三大真实外部基础设施联调（VersityGW S3 / MIT `krb5kdc` / Keycloak 26 OIDC）**、**官方 Kafka 4.1.1 `KafkaShareConsumer`**、**四大重型生态（Kafka Streams EOS v2 / 分布式 Kafka Connect / Apache Flink EOS 2PC / Apache Spark Structured Streaming）**以及**同机官方性能工具对照**——**现已全部在本机真实闭环通过**。

当前仅余以下两类受限于单机 macOS 硬件与时长条件的平台/长稳边界（上线大规模生产前建议在目标 Linux 集群补跑）：

- **Linux 6.x 裸机 `io_uring` + NVMe + 10/25GbE 极限基准**：当前全部验证运行在 macOS ARM64（POSIX I/O 后端），Linux 生产环境的 `io_uring` / `sendfile` 零拷贝后端与多压测机 OpenMessaging Benchmark 正式报告需在目标 Linux 裸机集群上实测产出。
- **7×24 小时多物理机长周期浸泡压测（Soak Test）与真实跨机房网络抖动**：虽然已完成本机 3 节点真进程双阶段 `SIGKILL` 与多轮组合混沌线性一致性验证，但受限于单机与时长，尚未在多台物理机上执行 24–72 小时高吞吐内存/FD/磁盘抖动浸泡测试；另外 Kerberos 当前内置主流的 `aes128/256-cts-hmac-sha1-96` 与 `QOP=auth`（不含已废弃 RC4/DES，企业生产建议搭配 TLS 使用，并按目标 Windows AD / AWS 托管 S3 环境做上线前联调确认）。

---

## 8. 一键复现全部测试

```bash
# 1. RustKafka 工作区单测 + Clippy 零告警 + LLVM 行覆盖率门禁 (>= 80%)
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
./scripts/coverage.sh

# 2. 启动本机 6 个单节点 Apache Kafka (3.9.2 - 4.4.0) Docker 容器并跑通 49 组跨版本兼容矩阵
./tests/compat/docker/kafka.sh up
./tests/compat/run_matrix.sh

# 3. 跑通 4 语言安全认证 (TLS/mTLS/SASL/SCRAM/OAUTH/ACL/Token) + 日志压缩 + 重启持久化
./tests/compat/run_security_and_durability.sh

# 4. 跑通本机 3 节点 RustKafka 集群 4 语言全功能 + 双阶段真实 SIGKILL 混沌故障转移
./tests/compat/run_cluster_matrix.sh

# 5. 跑通真实外部设施 (VersityGW S3 / MIT KDC / Keycloak 26) + 官方 4.1 ShareConsumer + 四大重型生态 (Streams/Connect/Flink/Spark)
./tests/compat/run_ecosystem_and_infra.sh

# 6. 跑通同机官方性能工具基准对比 (RustKafka vs Apache Kafka 4.2.2)
./tests/compat/run_perf_compare.sh
```
