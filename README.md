<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/logo.svg" />
    <img src="docs/assets/logo.svg" alt="RustKafka Logo" width="112" />
  </picture>

  <h1>RustKafka</h1>

  <p>
    <a href="https://www.rust-lang.org/"><img src="https://img.shields.io/badge/Rust-Edition%202024%20%7C%20MSRV%201.90+-orange.svg" alt="Rust" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-blue.svg" alt="License" /></a>
    <a href="Cargo.toml"><img src="https://img.shields.io/badge/unsafe__code-forbid%20(0%20lines)-brightgreen.svg" alt="Unsafe" /></a>
    <a href="docs/testing-report.md"><img src="https://img.shields.io/badge/Line%20Coverage-84.00%25-brightgreen.svg" alt="Coverage" /></a>
    <a href="docs/testing-report.md"><img src="https://img.shields.io/badge/Kafka%203.9--4.4%20Compat-49%2F49%20PASS-brightgreen.svg" alt="Compat Matrix" /></a>
  </p>
</div>

**RustKafka** 是一个使用 100% Safe Rust（`#![forbid(unsafe_code)]`）从零编写的**单一静态二进制**分布式事件流平台，致力于成为 Apache Kafka 的无缝协议兼容替代品：零 JVM、零 ZooKeeper、极简配置、毫秒级冷启动，内置控制面 Raft 共识、数据面 ISR 复制、Web 控制台、Prometheus 指标与 CLI 工具链。

[核心特性](#核心特性) · [安装与使用](#安装与使用) · [当前开发进度](#当前开发进度) · [测试与兼容性](#测试与兼容性) · [架构与目录](#系统架构与模块结构) · [文档导航](#文档导航)

---

## 核心特性

- **单一静态二进制，极简运维**：彻底告别 JVM 调优与 ZooKeeper，单机模式零配置一键启动（`< 100ms` 就绪），自带 `--ephemeral` 临时测试模式，内置 `doctor` 环境自检、Web UI（`:18080`）与 Prometheus `/metrics`。
- **Schema 驱动的 Kafka 协议兼容**：基于 Apache Kafka 官方 **200 份协议 JSON Schema** 通过 `rk-protocol-gen` 构建期自动生成强类型编解码器，现已落地 **77 个 Kafka 4.4.0 API**，完整覆盖 Produce / Fetch（含 **RecordBatch v0/v1/v2** 双向转换）/ Metadata / Classic & **KIP-848** 消费组 / **KIP-932 Share Groups** / **KIP-1071 Streams Groups** / 幂等与 **EOS 事务** / 动态配置 / Quotas / Admin 全链路。
- **开箱即用的多节点高可用**：采用类 KRaft 双平面架构——控制面基于 `openraft` 实现 Raft Quorum、消费组位点与事务状态全量复制与自动选主；数据面实现 Epoch-Fenced ISR 复制、`acks=all` + `min.insync.replicas` 强一致写入、脑裂隔离防护、磁盘 `ENOSPC` 受控降级、Broker 探活自动切主与分区愈合自动 Unfence 追平恢复。
- **原生 RecordBatch 存储与 KIP-405 分层存储**：直接以 Kafka RecordBatch v2 帧落盘（自动无损兼容 v0/v1 写入与老版 Fetch 降级），支持全 5 种压缩、稀疏索引与消息级时间戳查找、CRC32C 校验与损坏截断恢复、后台 `cleanup.policy=compact` 日志压缩、多盘 JBOD 与 **KIP-405 分层对象存储**（内置零重依赖原生 AWS SigV4 S3 客户端与本地目录后端）。
- **企业级安全体系**：原生 `rustls` TLS 1.2/1.3 与双向 mTLS、SASL（`PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` / `OAUTHBEARER` 远程 **OIDC JWKS 公钥动态轮转** / **100% 纯 Rust Kerberos/GSSAPI** 支持标准 MIT `krb5.keytab`）、资源级 ACL 鉴权、Delegation Token 与客户端读写配额限流。
- **100% Safe Rust 与全链路真实生态验证**：工作区全局启用 `#![forbid(unsafe_code)]` 与 `clippy -D warnings`；单元与混沌测试行覆盖率达 **84.00%**，在 **6 套独立客户端协议栈 × Kafka 3.9–4.4（49/49 PASS）**、本机 3 节点双阶段 `SIGKILL`、真实 **VersityGW S3 / MIT KDC / Keycloak 26 OIDC**、官方 **Kafka 4.1.1 `KafkaShareConsumer`**、**Kafka Streams / 分布式 Kafka Connect / Apache Flink / Apache Spark** 以及 **Linux 6.8 云主机同机性能对比与 60.5 GiB 持续耐久性压测**中全部实测通过。

---

## 安装与使用

### 1. 环境要求与从源码编译

- Rust 工具链：`rustc >= 1.90`（Edition 2024）
- 操作系统：Linux / macOS / Windows（已完成 Linux 6.8 x86_64 性能与耐久性实测及 macOS ARM64 全兼容矩阵验证）

```bash
git clone https://github.com/yuhuotech/rustkafka.git
cd rustkafka

# 编译发布版单一可执行文件（输出至 ./target/release/rustkafka）
cargo build --release --bin rustkafka
```

### 2. 单机模式（零配置一键启动）

默认监听 Kafka 协议 `0.0.0.0:9092`、控制面 Raft `0.0.0.0:9093`、Web UI 与监控 `http://127.0.0.1:18080/`，数据持久化到 `./data`：

```bash
./target/release/rustkafka start
```

### 3. 临时测试模式（退出自动清理零残留）

适用于本地开发与 CI 集成测试，数据写入临时目录，进程退出时自动清理：

```bash
./target/release/rustkafka start --ephemeral
```

### 4. 本机一键启动 3 节点高可用集群

仓库内置 [`scripts/cluster-3node.sh`](scripts/cluster-3node.sh)，可在本机通过不同端口一键拉起 **3 节点 / 3 机架（`rack-a/b/c`）/ 3 Raft Voters** 真实集群，并支持单节点启停与 `SIGKILL` 混沌故障演练：

```bash
# 一键拉起干净的 3 节点集群（Bootstrap: 127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094）
./scripts/cluster-3node.sh up --fresh

# 查看集群节点健康状态
./scripts/cluster-3node.sh status

# 混沌故障演练：强制硬杀 Node 3，观察自动切主与 ISR 降级，随后重新拉起自动追平恢复
./scripts/cluster-3node.sh kill-node 3
./scripts/cluster-3node.sh start-node 3

# 优雅停止并清理本地集群数据
./scripts/cluster-3node.sh down --clean
```

| 节点 | Kafka 客户端端口 | Raft 集群端口 | Web UI / `/metrics` | 机架标签 |
| :--- | :--- | :--- | :--- | :--- |
| Node 1 | `127.0.0.1:39092` | `127.0.0.1:39192` | `http://127.0.0.1:38081/` | `rack-a` |
| Node 2 | `127.0.0.1:39093` | `127.0.0.1:39193` | `http://127.0.0.1:38082/` | `rack-b` |
| Node 3 | `127.0.0.1:39094` | `127.0.0.1:39194` | `http://127.0.0.1:38083/` | `rack-c` |

**多机生产部署方式**：在不同主机上通过 `--cluster`、`--node-id`、`--advertise` 与 `--join` 参数即可组建集群：

```bash
# 主机 1 (10.0.0.1)
rustkafka start --cluster --node-id 1 --advertise 10.0.0.1 --rack az-1 --data-dir /var/lib/rustkafka

# 主机 2 (10.0.0.2)
rustkafka start --cluster --node-id 2 --advertise 10.0.0.2 --rack az-2 --data-dir /var/lib/rustkafka --join 10.0.0.1:9093

# 主机 3 (10.0.0.3)
rustkafka start --cluster --node-id 3 --advertise 10.0.0.3 --rack az-3 --data-dir /var/lib/rustkafka --join 10.0.0.1:9093
```

### 5. 内置 CLI、Web UI 与监控端点

无需安装任何 JVM 工具，直接使用单一二进制管理集群（同时也完全兼容官方 `kafka-topics.sh`、`kcat` 等第三方工具）：

```bash
# 启动前环境与配置诊断
./target/release/rustkafka doctor

# 查看合并 TOML + 环境变量 + 硬件自适应调优后的最终生效配置
./target/release/rustkafka config

# Topic 管理（默认连接 --bootstrap 127.0.0.1:9092）
./target/release/rustkafka topic create orders --partitions 3 --replication-factor 1
./target/release/rustkafka topic list
./target/release/rustkafka topic describe orders

# 消费组与集群拓扑巡检
./target/release/rustkafka group list
./target/release/rustkafka cluster info
./target/release/rustkafka cluster quorum

# 内置极速生产压测工具
./target/release/rustkafka perf --topic orders --records 50000 --batch-size 200 --compression lz4
```

HTTP 管理端点（默认监听 `:18080`）：
- Web 控制台：`http://127.0.0.1:18080/`
- 存活 / 就绪探针：`GET /healthz`、`GET /readyz`
- Prometheus 监控指标：`GET /metrics`
- JSON 集群概览接口：`GET /api/v1/overview`

### 6. 极简 TOML 配置文件（可选）

多数场景无需配置文件；如需启用 TLS/mTLS、SASL 认证、ACL 鉴权或调整刷盘策略，仅需少量 TOML 覆盖（通过 `rustkafka start -c rustkafka.toml` 启动，也支持环境变量覆盖）：

```toml
mode = "standalone"           # standalone | ephemeral | cluster
node_id = 1
listen_addr = "0.0.0.0:9092"
advertise_host = "127.0.0.1"
cluster_addr = "0.0.0.0:9093"
http_addr = "0.0.0.0:18080"
data_dirs = ["./data"]

[defaults]
num_partitions = 3
replication_factor = 1
min_insync_replicas = 1
retention = "7d"
auto_create_topics = true

[security]
tls = true
cert_path = "/etc/rustkafka/server.crt"
key_path = "/etc/rustkafka/server.key"
ca_cert_path = "/etc/rustkafka/ca.crt"
require_client_cert = false   # 设为 true 即启用双向 mTLS
auth = "scram"                # none | plain | scram | oauth
acl_enabled = true
super_users = ["User:admin"]

[security.static_users]
admin = "change-me-admin"
app = "change-me-app"

[advanced]
flush_policy = "periodic"     # replicated-async | periodic | strict-sync
segment_size = "1GB"
max_message_size = "16MB"
```

### 7. 主流语言客户端零改造直连

任何标准 Kafka 客户端只需将 `bootstrap.servers` 指向 RustKafka（如 `127.0.0.1:9092` 或 3 节点 `127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094`）即可直接收发消息：

<details>
<summary>Java (<code>kafka-clients</code>) / Go (<code>franz-go</code>) / Python (<code>confluent-kafka</code>) / Node.js (<code>kafkajs</code>) 接入示例</summary>

**Java (`org.apache.kafka:kafka-clients`)**
```java
Properties props = new Properties();
props.put("bootstrap.servers", "127.0.0.1:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
try (var producer = new KafkaProducer<String, String>(props)) {
    producer.send(new ProducerRecord<>("orders", "k1", "hello rustkafka")).get();
}
```

**Go (`github.com/twmb/franz-go`)**
```go
cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"))
if err != nil { panic(err) }
defer cl.Close()
err = cl.ProduceSync(ctx, &kgo.Record{Topic: "orders", Key: []byte("k1"), Value: []byte("hello rustkafka")}).FirstErr()
```

**Python (`confluent-kafka`)**
```python
from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "127.0.0.1:9092"})
p.produce("orders", key=b"k1", value=b"hello rustkafka")
p.flush()
```

**Node.js (`kafkajs`)**
```js
import { Kafka } from "kafkajs";
const kafka = new Kafka({ clientId: "demo", brokers: ["127.0.0.1:9092"] });
const producer = kafka.producer();
await producer.connect();
await producer.send({ topic: "orders", messages: [{ key: "k1", value: "hello rustkafka" }] });
```

</details>

---

## 当前开发进度

> **项目阶段声明**：当前版本为 **`v0.1.9`（在 `v0.1.8` 企业级长稳审计与 77/77 Kafka 4.4.0 API 兼容基线之上，完成全部 14 个 Crate 的企业级开源工程微重构、模块化拆分、依赖清理、测试金字塔重构、CI `rustfmt` 门禁及 20+ 项深层缺陷修复）**，详见 [`docs/engineering-refactor-v0.1.9.md`](docs/engineering-refactor-v0.1.9.md)、[`docs/enterprise-audit-report-v0.1.8.md`](docs/enterprise-audit-report-v0.1.8.md) 与 [`docs/testing-report.md`](docs/testing-report.md)。

| 模块领域 | 当前状态 | 实现详情 |
| :--- | :---: | :--- |
| **协议引擎与代码生成 (`rk-protocol-gen` / `rk-protocol`)** | ✅ 已完成 | 解析 200 份 Kafka 官方 JSON Schema；已实现 **77 个 Kafka 4.4.0 API**（含 **KIP-932 Share Groups** 与 **KIP-1071 Streams Groups**），完整兼容 Kafka `3.9`–`4.4` 及 **RecordBatch v0/v1/v2** 双向转换 |
| **存储引擎与分层存储 (`rk-storage`)** | ✅ 已完成 | 原生 RecordBatch v2 落盘、稀疏偏移/时间戳索引、消息级时间戳定位、5 种压缩、CRC32C 损坏恢复、后台日志压缩（`compact`）、多盘 JBOD、`ENOSPC` 原子回滚、**KIP-405 分层存储（已通过真实 VersityGW S3 重启冷读实测）** |
| **消费组、共享队列与流组协调器 (`rk-coordinator`)** | ✅ 已完成 | Classic Rebalance、静态成员（`group.instance.id`）、**KIP-848**（`ConsumerGroupHeartbeat`）、**KIP-932 Share Groups**（并发抢占/ACK/Release/Reject/超时重投）、**KIP-1071 Streams Groups**，位点全量 Raft 复制 |
| **幂等与 EOS 事务 (`rk-coordinator` / `rk-broker`)** | ✅ 已完成 | 幂等序列号去重、单/跨 Topic 原子事务、`SendOffsetsToTransaction`、`read_committed` 隔离、僵尸生产者隔离、跨节点 `WriteTxnMarkers` RPC、**活跃事务状态全量入 Raft 支持硬杀 Controller 无缝恢复** |
| **控制面 Raft 与数据面复制 (`rk-raft` / `rk-replication`)** | ✅ 已完成 | `openraft` 控制面共识、`ClusterId` 统一复制、Epoch-Fenced ISR/ELR、`last_caught_up_ms` 精准缩容、脑裂防双主、分区愈合自动 Unfence、双阶段硬杀（数据节点 + 活跃 Controller）无缝切主 |
| **企业安全与配额 (`rk-security`)** | ✅ 已完成 | TLS 1.2/1.3 + 双向 mTLS、SASL（`PLAIN` / `SCRAM-SHA-256/512` / `OAUTHBEARER` **已通过真实 Keycloak 26 OIDC JWKS 实测** / **纯 Rust Kerberos/GSSAPI 已通过真实 MIT `krb5kdc` + JDK JGSS 实测**）、ACL、Delegation Token、读写 Quotas |
| **重型生态与运维体验 (`rk-config` / `rk-cli` / `rk-admin-http`)** | ✅ 已完成 | 零配置启动、硬件自适应调优、`--ephemeral`、本机 3 节点集群脚本、Built-in CLI、Web UI、Prometheus `/metrics`；**Kafka Streams EOS v2 / 分布式 Kafka Connect / Flink EOS 2PC / Spark Structured Streaming 全部真实跑通** |
| **Linux 性能基准、5 分钟 Soak 与持久性验证** | ✅ 已完成 | 腾讯云 CVM（Linux 6.8 / 4 vCPU Xeon 8576C / 7.4 GiB）实测 6 项负载全面领先同机 Apache Kafka `4.2.2` 与最新 **`4.4.0`**（vs 4.4.0：W1 +39.2% / W3 +47.8% / W4 延迟低 15× / W5 纯读 2.34× / RSS 低 2.63×）；5 分钟 60.5 GiB Soak 零内存/FD 泄漏；`SIGKILL`/`SIGTERM` 100% 恢复；多物理机 7×24h Soak 与裸机 `io_uring` 待物理集群补测 |

---

## 测试与兼容性

为了让评估者清晰掌握项目真实状态，我们采用 **“不虚标、不隐藏缺口”** 的原则，构建了 **8 层自动化与实机验证体系**。完整细节、每条用例清单与修复的 25 个真实缺陷请参阅 **[`docs/testing-report.md`](docs/testing-report.md)**。

### 1. 八层验证总览

| 验证层次 | 测试范围 | 实测结果 | 关键数据 |
| :--- | :--- | :---: | :--- |
| **L1. 单元测试与覆盖率门禁** | `cargo test --workspace` + `clippy -D warnings` + `cargo-llvm-cov` | **PASS** | 全仓库 LLVM 行覆盖率 **84.00%**（18,122 / 21,575 行，门禁 ≥ 80%），0 warning，0 `unsafe` |
| **L2. 跨版本 × 多协议栈兼容矩阵** | **7 个 Broker**（Apache Kafka `3.9.2`–`4.4.0` + `RustKafka`）× **7 套客户端**（6 套独立底层协议栈） | **49 / 49 PASS** | 单目标 **97** 用例，全矩阵 **679** 项测试（Kafka 3.9 按版本特性跳过 KIP-848 6 项，其余 673 项全部实跑通过） |
| **L3. 真实客户端安全、压缩与重启持久化** | Java / Go / Python / Rust 外部客户端直连 RustKafka | **全部 PASS** | TLS + mTLS、PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER、ACL 越权拦截、Delegation Token、Log Compaction、停机重启恢复 |
| **L4. 本机 3 节点集群与双阶段 `SIGKILL` 混沌** | 3 节点 RustKafka（`:39092–:39094`）× Java / Go / Python / Rust | **全部 PASS** | 3 Broker / 3 Raft Voters、`RF=3` + `min.insync.replicas=2`、跨节点 EOS 事务、**硬杀 Node 3 + 硬杀活跃 Controller Node 1 自动切主、消费位点零丢失 + 重启恢复 ISR=3** |
| **L5. 极端混沌仿真与前沿协议内核验证** | 内置网络分区 + `ENOSPC` 故障注入 + 协议端到端套件 | **全部 PASS** | 脑裂防双主 + 1-1-1 CP 保护、盘满降级恢复、多轮混沌 16/16 线性一致性、KIP-932、KIP-405、OIDC JWKS 热轮转、纯 Rust Kerberos/GSSAPI、RecordBatch v0/v1 |
| **L6. 真实外部基础设施与官方 4.1 队列客户端** | 真实 **VersityGW S3** + 真实 **MIT `krb5kdc`** + 真实 **Keycloak 26 OIDC** + 官方 **Kafka 4.1.1 `KafkaShareConsumer`** | **4 / 4 PASS** | 严格 S3 SigV4 上传/驱逐/重启冷读；真实 MIT keytab + JDK JGSS 双向认证与 ACL；Keycloak RS256 远程 JWKS；官方 4.1.1 共享消费队列（0.51s） |
| **L7. 四大重型计算生态流水线** | **Kafka Streams 3.9.1** + **分布式 Kafka Connect 3.9.2** + **Flink 1.20.1** + **Spark 3.5.4** | **4 / 4 PASS** | Streams EOS v2（6.58s）、Connect REST Source/Sink（13s）、Flink EOS 2PC（7.28s）、Spark Checkpoint 续传（16.64s） |
| **L8. Linux 6.8 性能基准、5 分钟 Soak 与崩溃恢复** | 腾讯云 CVM（4 vCPU Xeon 8576C / 7.4 GiB）同机对比 **Apache Kafka 4.2.2 & 4.4.0** + 60.5 GiB 持续混合压测 + `SIGKILL`/`SIGTERM` | **全部 PASS** | 冷启动 **3 ms** vs 2,446 ms；全 6 项吞吐、均延迟与内存领先最新 Kafka 4.4.0（W1 +39.2%、W4 延迟低 15×、W5 纯读 2.34×、RSS 440 MB vs 1,158 MB）；5 分钟 Soak 零泄漏；硬杀/优雅停机 100% 恢复 |

### 2. 多版本 × 6 套独立协议栈对照矩阵摘要

覆盖生产环境 95%+ 客户端所使用的 **6 套独立底层协议实现**（官方 Java、`franz-go`、`IBM/sarama`、`librdkafka` [覆盖 C/C++/Python/Rust/PHP/.NET]、纯 Python `kafka-python-ng`、纯 JS `kafkajs`）：

| Broker 目标 | `java` (22) | `go` (16) | `go-sarama` (10) | `python` (17) | `python-ng` (8) | `rust` (14) | `node` (10) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `apache/kafka:3.9.2` | PASS* | PASS | PASS | PASS* | PASS | PASS* | PASS |
| `apache/kafka:4.0.2` – `4.4.0` (5 个版本) | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| **`rustkafka` (release)** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** |

> `*` Kafka `3.9.2` 尚未启用 GA 版 KIP-848，故在 3.9 上自动跳过 KIP-848 用例（6 项）；Kafka `4.0`–`4.4` 与 `rustkafka` 全部 **97/97 零跳过全绿**。

### 3. Linux 6.8 云服务器同机性能基准与耐久性实测快照

在腾讯云 CVM（Ubuntu 24.04.5 LTS，Linux 6.8，**4 vCPU Intel Xeon Platinum 8576C**，**7.4 GiB RAM**，ext4 云盘裸写 ~109 MB/s）上，使用官方 Apache Kafka 自带 `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh`（12 分区，`acks=1`，Kafka 4.2.2 & 最新 4.4.0 均分配 `-Xmx3G -Xms3G`）实测结果（完整数据与 macOS 对照见 [`docs/testing-report.md`](docs/testing-report.md)）：

| 实测指标（12 分区，`acks=1`） | RustKafka `v0.1.0` | **RustKafka 优化版（默认 `Periodic` 100ms fsync）** | Apache Kafka `4.2.2`（`-Xmx3G`） | **Apache Kafka `4.4.0`（最新，`-Xmx3G`）** | 优化版 vs Kafka `4.4.0` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **冷启动时间** | 6 ms | **3 ms** | 2,683 ms | 2,446 ms | **快 815×** |
| **W1 单写 (1M × 1KB)** | 124,008 msg/s (avg 187ms) | **220,459 msg/s (avg 3.20ms, p99 38ms)** | 162,206 msg/s (avg 34.1ms, p99 176ms) | 158,428 msg/s (avg 36.6ms, p99 237ms) | **+39.2% / 延迟低 11.4×** |
| **W2 低延迟 (200k × 256B, linger=0)** | 138,217 msg/s (avg 269ms) | **209,644 msg/s (avg 8.39ms, p50 5ms)** | 165,563 msg/s (avg 17.8ms, p50 15ms) | 205,550 msg/s (avg 11.7ms, p50 9ms, p99 36ms) | **+2.0% / 均延迟低 28%** |
| **W3 LZ4 压缩 (1M × 1KB)** | 113,109 msg/s (avg 171ms) | **173,250 msg/s (avg 2.77ms, p99 62ms)** | 141,323 msg/s (avg 29.3ms, p99 430ms) | 117,192 msg/s (avg 77.8ms, p99 752ms) | **+47.8% / p99 低 12.1×** |
| **W4 4 并发写 (2M × 1KB)** | 114,943 msg/s (avg 652–703ms) | **157,196 msg/s (avg 12.6–15.2ms, p99 158–176ms)** | 136,101 msg/s (avg 351–444ms, p99 1.08–1.45s) | 136,323 msg/s (avg 189–235ms, p99 645–750ms) | **+15.3% / 延迟低 15.2×** |
| **W5 单消费冷读 (1M × 1KB)** | 360,231 msg/s (fetch 484 MB/s) | **535,045 msg/s (纯 fetch 682.9 MB/s)** | 107,585 msg/s (纯 fetch 197.2 MB/s) | 129,786 msg/s (纯 fetch 291.7 MB/s) | **4.12× 总吞吐 / 2.34× 纯读** |
| **W6 4 并发消费 (2M × 1KB)** | 253,550 msg/s | **280,308 msg/s (273.7 MB/s)** | 205,318 msg/s (200.5 MB/s) | 199,581 msg/s (194.9 MB/s) | **+40.4%** |
| **压测后 RSS / 峰值 RSS** | 2,792 MB / 2,892 MB | **440 MB / 448 MB** | 1,624 MB / 1,624 MB | 1,158 MB / 1,158 MB | **内存低 2.63×** |

- **5 分钟持续 Soak 耐久性**：70,000 msg/s 持续写入 2,100 万条（20.5 GiB）+ 双消费组实时消费 4,100 万条（40.0 GiB），高频 32 MB 切段（~640 次）与 256 MB/分区自动保留删除（~540 次）下，RSS 全程锁定 **353–378 MB**（峰值止步 **388 MB**），Open FDs 稳在 **300–346**，写入均延迟恒定 **2.1 ms（p99 34–35 ms）**，零内存/句柄泄漏。
- **真实崩溃恢复**：`strict-sync + acks=all + SIGKILL` **5,000/5,000（0 丢数）**；默认 `periodic` 写入飞行中 `SIGKILL` **9,941/9,941（100% 恢复、0 损坏）**；`SIGTERM` 优雅停机 **1 ms** 并完整恢复 **20,000/20,000**。

### 4. 已知边界与未覆盖场景

此前列出的高可用混沌边界、5 项前沿协议、三大真实外部基础设施联调（VersityGW S3 / MIT `krb5kdc` / Keycloak 26 OIDC）、官方 Kafka 4.1.1 `KafkaShareConsumer`、四大重型计算生态（Kafka Streams EOS v2 / 分布式 Kafka Connect / Apache Flink EOS 2PC / Apache Spark Structured Streaming），以及 **Linux 6.8 云主机性能对比、5 分钟 60.5 GiB 持续 Soak 与 `SIGKILL` 崩溃恢复**均已真实跑通。当前仅余两项超大规模物理集群边界（详见 [`docs/testing-report.md#7-未覆盖场景与已知限制透明声明`](docs/testing-report.md#7-未覆盖场景与已知限制透明声明)）：

- **Linux 6.x 物理裸机 `io_uring` 与多机 OpenMessaging Benchmark**：当前 Linux 实测在 4 vCPU 云服务器（POSIX `pread`/`writev` 后端）完成，物理裸机上的 `io_uring` / `sendfile` 与多压测机万兆极限报告待物理集群产出。
- **多物理机 7×24 小时超长周期 Soak 与跨机房网络抖动**：多台独立物理机 24–72 小时跨机房网络抖动浸泡建议在生产预发集群补跑（Kerberos 当前内置主流 `aes128/256-cts-hmac-sha1-96` + `QOP=auth`，建议生产配合 TLS 并按目标 AD/云 S3 环境做上线前联调）。

### 5. 一键复现全部测试

```bash
# L1: 全仓库单元测试、Clippy 与 ≥80% LLVM 行覆盖率门禁
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
./scripts/coverage.sh

# L2: 启动 Docker Kafka 3.9–4.4 并运行 49 组跨版本多协议栈矩阵（需 Docker + JDK/Go/Python/Node）
./tests/compat/docker/kafka.sh up
./tests/compat/run_matrix.sh

# L3: 真实外部客户端 TLS/mTLS + SASL + ACL + Log Compaction + 重启持久化套件
./tests/compat/run_security_and_durability.sh

# L4: 本机 3 节点 RustKafka 集群多语言 + 双阶段 SIGKILL 混沌故障转移套件
./tests/compat/run_cluster_matrix.sh

# L6 & L7: 真实 S3 / MIT KDC / Keycloak 26 + Kafka 4.1 ShareConsumer + Streams / Connect / Flink / Spark
./tests/compat/run_ecosystem_and_infra.sh

# 同机官方性能工具基准对比 (RustKafka vs Apache Kafka 4.2.2)
./tests/compat/run_perf_compare.sh
```

---

## 系统架构与模块结构

```text
  Kafka Clients (Java / Go / Python / Rust / Node / C / PHP / kcat)
         │  TCP / TLS / mTLS (Kafka Wire Protocol)
         ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  rk-broker : 连接管理 · SASL/ACL/Quota 拦截 · 77 API 路由分发    │
  │              Purgatory 长轮询唤醒 · 跨节点 Replication/Txn RPC   │
  ├─────────────────────┬─────────────────────┬─────────────────────┤
  │  rk-protocol        │  rk-coordinator     │  rk-replication     │
  │  200 Schema 代码生成 │  Classic + KIP-848  │  Leader 水位 / ISR  │
  │  RecordBatch v2     │  幂等 & EOS 事务    │  ELR & 优雅切主     │
  ├─────────────────────┴─────────────────────┼─────────────────────┤
  │  rk-storage : 分段日志 · 稀疏索引 · 压缩   │  rk-raft / metadata │
  │               CRC32C 校验 · JBOD          │  OpenRaft 控制面     │
  └───────────────────────────────────────────┴─────────────────────┘
         ▲                                           ▲
         │  rk-cli (内置 CLI & 压测)                 │  rk-admin-http (Web UI & /metrics)
```

Workspace 包含 14 个内聚 Crate（全部启用 `#![forbid(unsafe_code)]`）：

| Crate | 核心职责 |
| :--- | :--- |
| `rk-common` | 公共类型、Kafka ErrorCode 映射与统一错误定义 |
| `rk-config` | 零配置默认推导、硬件画像自适应调优、TOML/ENV 解析与 `doctor` 检查 |
| `rk-protocol-gen` | 读取 `specs/kafka-3.9/`（200 份官方 JSON Schema）生成强类型 Rust 协议编解码 |
| `rk-protocol` | Kafka Wire 帧编解码、CRC32C、5 种压缩算法与 RecordBatch v2 读写 |
| `rk-storage` | 分段日志（Segment）、稀疏偏移/时间戳索引、Log Compaction、损坏恢复与多盘 JBOD |
| `rk-metadata` | 集群元数据状态机（Broker/Topic/Partition/ACL/Quota/SCRAM/Token/Config） |
| `rk-raft` | 基于 `openraft` 的控制面 Raft 共识封装、Leader 透明转发与节点生命周期管理 |
| `rk-replication` | 数据面 Leader/Follower 状态机、高水位推进、ISR/ELR 与 Epoch 截断 |
| `rk-coordinator` | Classic & KIP-848 消费组协调器、位点持久化、幂等生产者与 EOS 事务协调器 |
| `rk-security` | `rustls` TLS/mTLS、SASL（PLAIN/SCRAM/OAUTHBEARER）、ACL 引擎与令牌桶 Quotas |
| `rk-broker` | 核心 Broker 运行时、TCP 接入、77 API 分发器、Purgatory 与后台复制/探活任务 |
| `rk-admin-http` | 基于 `axum` 的内置 Web UI、`/healthz` `/readyz` 探针与 Prometheus `/metrics` |
| `rk-cli` | 内置 CLI 子命令（`start` / `topic` / `group` / `cluster` / `config` / `doctor` / `perf`） |
| `rk-server` | `rustkafka` 最终静态二进制入口 |

---

## 文档导航

- [**工程化重构与质量治理报告 (`docs/engineering-refactor-v0.1.9.md`)**](docs/engineering-refactor-v0.1.9.md) — `v0.1.9` 全仓 14 个 Crate 模块化拆分、依赖治理、测试金字塔重构与审计缺陷修复清单
- [**企业级生产与长稳审计报告 (`docs/enterprise-audit-report-v0.1.8.md`)**](docs/enterprise-audit-report-v0.1.8.md) — `v0.1.8` 零信任逐行源码审核与 P0/P1/P2 全量整改闭环记录
- [**测试与兼容性验证报告 (`docs/testing-report.md`)**](docs/testing-report.md) — 8 层实测结果（含 Linux 6.8 基准与 60.5 GiB Soak）、覆盖率明细、25 个已修复真实缺陷与诚实缺口清单
- [**设计与架构总览 (`docs/README.md`)**](docs/README.md) — 项目定位、性能口径校准与核心架构决策（ADR）
- [**系统总体架构 (`docs/architecture.md`)**](docs/architecture.md) — 分层数据流、并发模型、背压与内存预算设计
- [**Kafka 协议与存储引擎 (`docs/protocol-and-storage.md`)**](docs/protocol-and-storage.md) — 代码生成机制、协议矩阵与 Segment 存储细节
- [**部署模式与高可用 (`docs/cluster-ops-and-dx.md`)**](docs/cluster-ops-and-dx.md) — 单机/集群模式、零配置调优、Raft+ISR 与安全监控
- [**质量保障与演进路线 (`docs/testing-and-roadmap.md`)**](docs/testing-and-roadmap.md) — 测试策略、覆率门禁与后续演进规划

---

## 参与贡献

欢迎提交 Issue、兼容性测试案例或 Pull Request！提交前请阅读 [**贡献与工程规范指南 (`CONTRIBUTING.md`)**](CONTRIBUTING.md) 并确保本地通过以下质量门禁：

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```

---

## 许可证

本项目基于 [Apache License 2.0](LICENSE) 开源。
