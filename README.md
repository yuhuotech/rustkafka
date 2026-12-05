# RustKafka

[![Rust](https://img.shields.io/badge/Rust-Edition%202024%20%7C%20MSRV%201.90+-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Unsafe](https://img.shields.io/badge/unsafe__code-forbid%20(0%20lines)-brightgreen.svg)](Cargo.toml)
[![Coverage](https://img.shields.io/badge/Line%20Coverage-84.60%25-brightgreen.svg)](docs/testing-report.md)
[![Compat Matrix](https://img.shields.io/badge/Kafka%203.9--4.4%20Compat-49%2F49%20PASS-brightgreen.svg)](docs/testing-report.md)

**RustKafka** 是一个使用 100% Safe Rust（`#![forbid(unsafe_code)]`）从零编写的**单一静态二进制**分布式事件流平台，致力于成为 Apache Kafka 的无缝协议兼容替代品：零 JVM、零 ZooKeeper、极简配置、毫秒级冷启动，内置控制面 Raft 共识、数据面 ISR 复制、Web 控制台、Prometheus 指标与 CLI 工具链。

[核心特性](#核心特性) · [安装与使用](#安装与使用) · [当前开发进度](#当前开发进度) · [测试与兼容性](#测试与兼容性) · [架构与目录](#系统架构与模块结构) · [文档导航](#文档导航)

---

## 核心特性

- **单一静态二进制，极简运维**：彻底告别 JVM 调优与 ZooKeeper，单机模式零配置一键启动（`< 100ms` 就绪），自带 `--ephemeral` 临时测试模式，内置 `doctor` 环境自检、Web UI（`:8080`）与 Prometheus `/metrics`。
- **Schema 驱动的 Kafka 协议兼容**：基于 Apache Kafka 官方 **186 份协议 JSON Schema** 通过 `rk-protocol-gen` 构建期自动生成强类型编解码器，现已落地 **55 个 Kafka API**，完整覆盖 Produce / Fetch / Metadata / Classic & **KIP-848** 消费组 / 幂等与 **EOS 事务** / 动态配置 / Quotas / Admin 全链路。
- **开箱即用的多节点高可用**：采用类 KRaft 双平面架构——控制面基于 `openraft` 实现 Raft Quorum 与自动选主，数据面实现 Epoch-Fenced ISR 复制、`acks=all` + `min.insync.replicas` 强一致写入、Broker 失联探测自动切主与重启追平恢复。
- **原生 RecordBatch v2 存储引擎**：直接以 Kafka RecordBatch v2 帧落盘，支持 `none` / `gzip` / `snappy` / `lz4` / `zstd` 全 5 种压缩、稀疏索引与消息级时间戳查找、CRC32C 校验与损坏截断恢复、后台 `cleanup.policy=compact` 日志压缩及多盘 JBOD。
- **企业级安全体系**：原生 `rustls` TLS 1.2/1.3 与双向 mTLS、SASL（`PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` / `OAUTHBEARER` HS256 JWT）、资源级 ACL 鉴权、Delegation Token 与客户端读写配额限流。
- **100% Safe Rust 与可验证质量**：工作区全局启用 `#![forbid(unsafe_code)]` 与 `clippy -D warnings`；单元与集成测试行覆盖率达 **84.60%**，并在 **6 套独立客户端协议栈 × Kafka 3.9–4.4 对照矩阵** 及本机 3 节点混沌故障测试中实跑通过。

---

## 安装与使用

### 1. 环境要求与从源码编译

- Rust 工具链：`rustc >= 1.90`（Edition 2024）
- 操作系统：macOS / Linux（当前主要验证环境为 macOS ARM64 与标准 POSIX 后端）

```bash
git clone https://github.com/yuhuotech/rustkafka.git
cd rustkafka

# 编译发布版单一可执行文件（输出至 ./target/release/rustkafka）
cargo build --release --bin rustkafka
```

### 2. 单机模式（零配置一键启动）

默认监听 Kafka 协议 `0.0.0.0:9092`、控制面 Raft `0.0.0.0:9093`、Web UI 与监控 `http://127.0.0.1:8080/`，数据持久化到 `./data`：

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

HTTP 管理端点（默认监听 `:8080`）：
- Web 控制台：`http://127.0.0.1:8080/`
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
http_addr = "0.0.0.0:8080"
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

> **项目阶段声明**：当前版本为 **`v0.1.0`（完整功能已交付、多协议栈与 3 节点本地混沌实测通过的早期预览版）**，非常适合开发/测试/预发环境评估与协议兼容性验证；在投入大规模关键生产流量前，请务必查阅下文的[已知边界与未覆盖场景](#已知边界与未覆盖场景)以及完整[`docs/testing-report.md`](docs/testing-report.md)。

| 模块领域 | 当前状态 | 实现详情 |
| :--- | :---: | :--- |
| **协议引擎与代码生成 (`rk-protocol-gen` / `rk-protocol`)** | ✅ 已完成 | 解析 186 份 Kafka 官方 JSON Schema；已实现 **55 个 Kafka API** 编解码与分发，兼容 Kafka `3.9`–`4.4` 现代及存量老版本请求帧 |
| **存储引擎与压缩 (`rk-storage`)** | ✅ 已完成 | 原生 RecordBatch v2 落盘、稀疏偏移/时间戳索引、单 Batch 内消息级时间戳定位、5 种压缩、CRC32C 损坏截断恢复、后台日志压缩（`compact`）、多盘 JBOD |
| **消费组协调器 (`rk-coordinator`)** | ✅ 已完成 | Classic Rebalance（`Range` / `RoundRobin` / `CooperativeSticky`）、静态成员（`group.instance.id`）、**KIP-848**（`ConsumerGroupHeartbeat v0/v1`）、消费位点磁盘持久化 |
| **幂等与 EOS 事务 (`rk-coordinator` / `rk-broker`)** | ✅ 已完成 | 幂等序列号去重、单/跨 Topic 原子事务、`SendOffsetsToTransaction`、`read_committed` 隔离、僵尸生产者隔离（含 KIP-588 旧版降级）、跨节点 `WriteTxnMarkers` RPC |
| **控制面 Raft 与数据面复制 (`rk-raft` / `rk-replication`)** | ✅ 已完成 | `openraft` 控制面共识、透明转发至 Leader、Follower 定时拉取复制、Epoch-Fenced ISR/ELR、Broker 探活失联自动切主与重启自动追平 |
| **企业安全与配额 (`rk-security`)** | ✅ 已完成 | TLS 1.2/1.3 + 双向 mTLS、SASL（`PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` / `OAUTHBEARER` HS256 JWT）、ACL 鉴权、Delegation Token、读写速率 Quotas |
| **运维体验 (`rk-config` / `rk-cli` / `rk-admin-http`)** | ✅ 已完成 | 零配置启动、硬件自适应调优、`--ephemeral`、本机 3 节点集群脚本、Built-in CLI、Web 控制台、`/healthz` `/readyz`、Prometheus `/metrics` |
| **Controller 故障时消费组/事务状态全量 Raft 复制** | 🚧 规划中 | 当前 Follower 重启与普通数据节点硬杀切主已打通；消费组/事务活跃态在极端 **Controller 节点单点崩溃** 时的 Raft 状态机复制待完善 |
| **Linux `io_uring` 真机压测与公开对比基准** | 🚧 规划中 | 已预留 `IoBackendKind` 抽象，Linux 裸机 `io_uring` + `sendfile` 零拷贝路径实测与 OpenMessaging Benchmark 对照数据待补充 |
| **KIP-932 Share Groups / KIP-405 分层存储 / Kerberos** | 📋 路线图 | 队列式消费组、S3/对象存储分层卸载、Kerberos/GSSAPI 与 OIDC JWKS 公钥动态轮转 |

---

## 测试与兼容性

为了让评估者清晰掌握项目真实状态，我们采用 **“不虚标、不隐藏缺口”** 的原则，构建了 4 层自动化验证体系。完整细节与每条用例清单请参阅 **[`docs/testing-report.md`](docs/testing-report.md)**。

### 1. 四层验证总览

| 验证层次 | 测试范围 | 实测结果 | 关键数据 |
| :--- | :--- | :---: | :--- |
| **L1. 单元测试与覆盖率门禁** | `cargo test --workspace` + `clippy -D warnings` + `cargo-llvm-cov` | **PASS** | 全仓库 LLVM 行覆盖率 **84.60%**（12,408 / 14,666 行，门禁 ≥ 80%），0 warning，0 `unsafe` |
| **L2. 跨版本 × 多协议栈兼容矩阵** | **7 个 Broker**（Apache Kafka `3.9.2`–`4.4.0` + `RustKafka`）× **7 套客户端**（6 套独立底层协议栈） | **49 / 49 PASS** | 单目标 **97** 用例，全矩阵 **679** 项测试（Kafka 3.9 按版本特性跳过 KIP-848 6 项，其余 673 项全部实跑通过） |
| **L3. 真实客户端安全、压缩与重启持久化** | Java / Go / Python / Rust 外部客户端直连 RustKafka | **全部 PASS** | TLS + mTLS、PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER、ACL 越权拦截、Delegation Token、Log Compaction、停机重启恢复 |
| **L4. 本机 3 节点集群与混沌故障转移** | 3 节点 RustKafka（`:39092–:39094`）× Java / Go / Python / Rust | **全部 PASS** | 3 Broker / 3 Raft Voters、`RF=3` + `min.insync.replicas=2`、跨节点 EOS 事务、**`SIGKILL` 硬杀 Node 3 自动切主零丢失 + 重启恢复 ISR=3** |

### 2. 多版本 × 6 套独立协议栈对照矩阵摘要

覆盖生产环境 95%+ 客户端所使用的 **6 套独立底层协议实现**（官方 Java、`franz-go`、`IBM/sarama`、`librdkafka` [覆盖 C/C++/Python/Rust/PHP/.NET]、纯 Python `kafka-python-ng`、纯 JS `kafkajs`）：

| Broker 目标 | `java` (22) | `go` (16) | `go-sarama` (10) | `python` (17) | `python-ng` (8) | `rust` (14) | `node` (10) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `apache/kafka:3.9.2` | PASS* | PASS | PASS | PASS* | PASS | PASS* | PASS |
| `apache/kafka:4.0.2` – `4.4.0` (5 个版本) | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| **`rustkafka` (release)** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** |

> `*` Kafka `3.9.2` 尚未启用 GA 版 KIP-848，故在 3.9 上自动跳过 KIP-848 用例（6 项）；Kafka `4.0`–`4.4` 与 `rustkafka` 全部 **97/97 零跳过全绿**。

### 3. 已知边界与未覆盖场景

为避免误导选型，以下为当前明确**尚未覆盖或存在边界**的领域（详见 [`docs/testing-report.md#7-未覆盖场景与已知限制透明声明`](docs/testing-report.md#7-未覆盖场景与已知限制透明声明)）：

- **高可用边界**：普通数据节点 `SIGKILL` 切主与恢复已实测通过；但**同时硬杀活跃 Raft Controller 节点**时的实时消费组/活跃事务状态无缝迁移、网络分区（脑裂）及磁盘写满等极端混沌场景尚未做 Jepsen 级长周期压测。
- **未实现的新特性/生态协议**：KIP-932 Share Groups、KIP-405 Tiered Storage（分层对象存储）、Kerberos/GSSAPI、OAUTHBEARER 远程 OIDC JWKS 公钥校验、RecordBatch v0/v1 写路径（仅按现代 RecordBatch v2 写入）。
- **尚未验证的平台与性能基准**：Linux 裸机 `io_uring` + `sendfile` 路径与大规模（万级分区 / 数十 GB 日志 / 24h+ Soak）稳定性压测尚未公开实测数据；现阶段不对吞吐量做未经真机复测的倍率宣称。
- **未单独运行端到端用例的语言生态**：C/C++、PHP (`php-rdkafka`)、.NET、Ruby 通过同底层 `librdkafka 2.16.0` 的 Python/Rust 套件间接验证；Kafka Streams / Kafka Connect / Schema Registry 全生态集成测试尚未纳入矩阵。

### 4. 一键复现全部测试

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

# L4: 本机 3 节点 RustKafka 集群多语言 + SIGKILL 混沌故障转移套件
./tests/compat/run_cluster_matrix.sh
```

---

## 系统架构与模块结构

```text
  Kafka Clients (Java / Go / Python / Rust / Node / C / PHP / kcat)
         │  TCP / TLS / mTLS (Kafka Wire Protocol)
         ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  rk-broker : 连接管理 · SASL/ACL/Quota 拦截 · 55 API 路由分发    │
  │              Purgatory 长轮询唤醒 · 跨节点 Replication/Txn RPC   │
  ├─────────────────────┬─────────────────────┬─────────────────────┤
  │  rk-protocol        │  rk-coordinator     │  rk-replication     │
  │  186 Schema 代码生成 │  Classic + KIP-848  │  Leader 水位 / ISR  │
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
| `rk-protocol-gen` | 读取 `specs/kafka-3.9/`（186 份官方 JSON Schema）生成强类型 Rust 协议编解码 |
| `rk-protocol` | Kafka Wire 帧编解码、CRC32C、5 种压缩算法与 RecordBatch v2 读写 |
| `rk-storage` | 分段日志（Segment）、稀疏偏移/时间戳索引、Log Compaction、损坏恢复与多盘 JBOD |
| `rk-metadata` | 集群元数据状态机（Broker/Topic/Partition/ACL/Quota/SCRAM/Token/Config） |
| `rk-raft` | 基于 `openraft` 的控制面 Raft 共识封装、Leader 透明转发与节点生命周期管理 |
| `rk-replication` | 数据面 Leader/Follower 状态机、高水位推进、ISR/ELR 与 Epoch 截断 |
| `rk-coordinator` | Classic & KIP-848 消费组协调器、位点持久化、幂等生产者与 EOS 事务协调器 |
| `rk-security` | `rustls` TLS/mTLS、SASL（PLAIN/SCRAM/OAUTHBEARER）、ACL 引擎与令牌桶 Quotas |
| `rk-broker` | 核心 Broker 运行时、TCP 接入、55 API 分发器、Purgatory 与后台复制/探活任务 |
| `rk-admin-http` | 基于 `axum` 的内置 Web UI、`/healthz` `/readyz` 探针与 Prometheus `/metrics` |
| `rk-cli` | 内置 CLI 子命令（`start` / `topic` / `group` / `cluster` / `config` / `doctor` / `perf`） |
| `rk-server` | `rustkafka` 最终静态二进制入口 |

---

## 文档导航

- [**测试与兼容性验证报告 (`docs/testing-report.md`)**](docs/testing-report.md) — 4 层实测结果、覆盖率明细、已修复协议问题与诚实缺口清单
- [**设计与架构总览 (`docs/README.md`)**](docs/README.md) — 项目定位、性能口径校准与核心架构决策（ADR）
- [**系统总体架构 (`docs/architecture.md`)**](docs/architecture.md) — 分层数据流、并发模型、背压与内存预算设计
- [**Kafka 协议与存储引擎 (`docs/protocol-and-storage.md`)**](docs/protocol-and-storage.md) — 代码生成机制、协议矩阵与 Segment 存储细节
- [**部署模式与高可用 (`docs/cluster-ops-and-dx.md`)**](docs/cluster-ops-and-dx.md) — 单机/集群模式、零配置调优、Raft+ISR 与安全监控
- [**质量保障与演进路线 (`docs/testing-and-roadmap.md`)**](docs/testing-and-roadmap.md) — 测试策略、覆率门禁与后续演进规划

---

## 参与贡献

欢迎提交 Issue、兼容性测试案例或 Pull Request！提交前请确保本地通过以下质量门禁：

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

---

## 许可证

本项目基于 [Apache License 2.0](LICENSE) 开源。
