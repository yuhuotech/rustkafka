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

  <p>
    <strong>English</strong> · <a href="README_CN.md">简体中文</a>
  </p>
</div>

**RustKafka** is a **single static binary** distributed event streaming platform written from scratch in 100% Safe Rust (`#![forbid(unsafe_code)]`), designed as a drop-in Kafka-protocol-compatible replacement for Apache Kafka: zero JVM, zero ZooKeeper, minimal configuration, millisecond cold starts, with built-in control-plane Raft consensus, data-plane ISR replication, an embedded Web Console, Prometheus metrics, and a native CLI toolchain.

[Key Features](#key-features) · [Installation and Usage](#installation-and-usage) · [Development Status](#development-status) · [Testing and Compatibility](#testing-and-compatibility) · [Architecture and Workspace Layout](#architecture-and-workspace-layout) · [Documentation](#documentation)

---

## Key Features

- **Single Static Binary, Effortless Operations**: No JVM tuning and no ZooKeeper. Starts standalone with zero configuration in `< 100ms`, includes an `--ephemeral` auto-cleaning test mode, built-in `doctor` diagnostics, an embedded Web UI (`:18080`), and native Prometheus `/metrics`.
- **Schema-Driven Kafka Protocol Compatibility**: Strongly typed wire codecs generated at build time by `rk-protocol-gen` from **200 official Apache Kafka JSON schemas**, implementing **77 Kafka 4.4.0 APIs** end-to-end across Produce / Fetch (including bidirectional **RecordBatch v0/v1/v2** conversion), Metadata, Classic & **KIP-848** Consumer Groups, **KIP-932 Share Groups**, **KIP-1071 Streams Groups**, Idempotent Producers & **EOS Transactions**, Dynamic Configs, Quotas, and Admin APIs.
- **Out-of-the-Box Multi-Node High Availability**: KRaft-style dual-plane design — an `openraft` control plane replicating cluster metadata, consumer offsets, and active transaction state with automatic leader election; and an Epoch-Fenced ISR data plane with `acks=all` + `min.insync.replicas` durability, split-brain fencing, controlled `ENOSPC` disk degradation, broker liveness failover, and automatic catch-up/unfencing on recovery.
- **Native RecordBatch Storage & KIP-405 Tiered Storage**: Persists native Kafka RecordBatch v2 frames directly on disk (with lossless v0/v1 ingest and legacy Fetch down-conversion), supporting all 5 compression codecs, sparse offset/timestamp indexes with record-level timestamp lookup, CRC32C verification and corruption recovery, background `cleanup.policy=compact` log compaction, multi-disk JBOD, and **KIP-405 Tiered Storage** (zero-heavy-SDK native AWS SigV4 S3 client and local directory backend).
- **Enterprise Security Stack**: Native `rustls` TLS 1.2/1.3 & mutual TLS (mTLS), SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER` with live remote **OIDC JWKS key rotation**, and **100% pure-Rust Kerberos/GSSAPI** supporting standard MIT `krb5.keytab`), resource-level ACL enforcement, Delegation Tokens, and client read/write quotas.
- **100% Safe Rust & Real-World Ecosystem Verification**: Workspace-wide `#![forbid(unsafe_code)]` and `clippy -D warnings`; **84.00%** LLVM line coverage across unit and chaos tests; verified across **6 independent client wire stacks × Kafka 3.9–4.4 (49/49 PASS)**, local 3-node dual-phase `SIGKILL` chaos drills, real **VersityGW S3 / MIT KDC / Keycloak 26 OIDC**, official **Kafka 4.1.1 `KafkaShareConsumer`**, **Kafka Streams / Distributed Kafka Connect / Apache Flink / Apache Spark**, and **Linux 6.8 cloud head-to-head benchmarks plus a 60.5 GiB continuous soak test**.

---

## Installation and Usage

### 1. Prerequisites and Building from Source

- Rust toolchain: `rustc >= 1.90` (Edition 2024)
- Operating systems: Linux / macOS / Windows (verified with Linux 6.8 x86_64 benchmarks/soak and macOS ARM64 full compatibility matrix)

```bash
git clone https://github.com/yuhuotech/rustkafka.git
cd rustkafka

# Build the single release binary (outputs ./target/release/rustkafka)
cargo build --release --bin rustkafka
```

### 2. Standalone Mode (Zero-Config Single Command)

Listens by default on Kafka `0.0.0.0:9092`, Raft control plane `0.0.0.0:9093`, and Web Console / metrics `http://127.0.0.1:18080/`, persisting data to `./data`:

```bash
./target/release/rustkafka start
```

### 3. Ephemeral Test Mode (Zero-Residual Auto Cleanup)

Ideal for local development and CI integration pipelines — writes to an isolated temporary directory and cleans up automatically on exit:

```bash
./target/release/rustkafka start --ephemeral
```

### 4. Local 3-Node High-Availability Cluster

The bundled [`scripts/cluster-3node.sh`](scripts/cluster-3node.sh) launches a real **3-node / 3-rack (`rack-a/b/c`) / 3 Raft voters** cluster on localhost, including single-node stop/start and `SIGKILL` chaos drills:

```bash
# Start a clean 3-node cluster (Bootstrap: 127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094)
./scripts/cluster-3node.sh up --fresh

# Inspect cluster health
./scripts/cluster-3node.sh status

# Chaos drill: hard-kill Node 3, observe failover & ISR shrink, then restart to catch up
./scripts/cluster-3node.sh kill-node 3
./scripts/cluster-3node.sh start-node 3

# Graceful shutdown and cleanup
./scripts/cluster-3node.sh down --clean
```

| Node | Kafka Client Addr | Raft Cluster Addr | Web UI / `/metrics` | Rack Label |
| :--- | :--- | :--- | :--- | :--- |
| Node 1 | `127.0.0.1:39092` | `127.0.0.1:39192` | `http://127.0.0.1:38081/` | `rack-a` |
| Node 2 | `127.0.0.1:39093` | `127.0.0.1:39193` | `http://127.0.0.1:38082/` | `rack-b` |
| Node 3 | `127.0.0.1:39094` | `127.0.0.1:39194` | `http://127.0.0.1:38083/` | `rack-c` |

**Multi-Host Production Deployment**: Form a cluster across hosts with `--cluster`, `--node-id`, `--advertise`, and `--join`:

```bash
# Host 1 (10.0.0.1)
rustkafka start --cluster --node-id 1 --advertise 10.0.0.1 --rack az-1 --data-dir /var/lib/rustkafka

# Host 2 (10.0.0.2)
rustkafka start --cluster --node-id 2 --advertise 10.0.0.2 --rack az-2 --data-dir /var/lib/rustkafka --join 10.0.0.1:9093

# Host 3 (10.0.0.3)
rustkafka start --cluster --node-id 3 --advertise 10.0.0.3 --rack az-3 --data-dir /var/lib/rustkafka --join 10.0.0.1:9093
```

### 5. Built-in CLI, Web Console, and Monitoring Endpoints

Manage the cluster directly with the single binary — no JVM tools required (while remaining fully compatible with `kafka-topics.sh`, `kcat`, and standard third-party tools):

```bash
# Pre-flight environment and configuration diagnostics
./target/release/rustkafka doctor

# Inspect effective merged config (TOML + env vars + hardware auto-tuning, secrets redacted)
./target/release/rustkafka config

# Topic management (connects to --bootstrap 127.0.0.1:9092 by default)
./target/release/rustkafka topic create orders --partitions 3 --replication-factor 1
./target/release/rustkafka topic list
./target/release/rustkafka topic describe orders

# Consumer groups and cluster topology inspection
./target/release/rustkafka group list
./target/release/rustkafka cluster info
./target/release/rustkafka cluster quorum

# Built-in high-speed producer benchmark tool
./target/release/rustkafka perf --topic orders --records 50000 --batch-size 200 --compression lz4
```

HTTP management endpoints (default `:18080`):
- Web Console: `http://127.0.0.1:18080/`
- Liveness / Readiness probes: `GET /healthz`, `GET /readyz`
- Prometheus metrics: `GET /metrics`
- JSON cluster overview API: `GET /api/v1/overview`

### 6. Minimal TOML Configuration (Optional)

Most setups need no config file at all. To enable TLS/mTLS, SASL, ACLs, or customize flush policies, pass a small TOML file via `rustkafka start -c rustkafka.toml` (environment variable overrides are also supported):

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
require_client_cert = false   # Set to true to enforce mutual TLS (mTLS)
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

### 7. Zero-Code-Change Client Connectivity

Point `bootstrap.servers` in any standard Kafka client to RustKafka (e.g., `127.0.0.1:9092` or 3-node `127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094`):

<details>
<summary>Examples for Java (<code>kafka-clients</code>), Go (<code>franz-go</code>), Python (<code>confluent-kafka</code>), and Node.js (<code>kafkajs</code>)</summary>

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

## Development Status

> **Release Note**: Current release is **`v0.1.9` (building on `v0.1.8`'s zero-trust enterprise longevity audit and full 77/77 Kafka 4.4.0 API compatibility baseline, delivering a workspace-wide engineering modularization across all 14 crates, dependency pruning, a clean test pyramid, CI `rustfmt` enforcement, and 20+ deep bug fixes)**. See [`docs/engineering-refactor-v0.1.9.md`](docs/engineering-refactor-v0.1.9.md), [`docs/enterprise-audit-report-v0.1.8.md`](docs/enterprise-audit-report-v0.1.8.md), and [`docs/testing-report.md`](docs/testing-report.md).

| Area | Status | Implementation Summary |
| :--- | :---: | :--- |
| **Protocol Engine & Codegen (`rk-protocol-gen` / `rk-protocol`)** | ✅ Complete | Parses 200 official Kafka JSON schemas; implements **77 Kafka 4.4.0 APIs** (incl. **KIP-932 Share Groups** and **KIP-1071 Streams Groups**), compatible with Kafka `3.9`–`4.4` and bidirectional **RecordBatch v0/v1/v2** conversion |
| **Storage Engine & Tiered Storage (`rk-storage`)** | ✅ Complete | Native RecordBatch v2 on disk, sparse offset/timestamp indexes, record-level timestamp lookup, 5 compression codecs, CRC32C corruption recovery, background log compaction (`compact`), multi-disk JBOD, atomic `ENOSPC` rollback, **KIP-405 Tiered Storage (verified against real VersityGW S3 cold-read after restart)** |
| **Consumer, Share & Streams Coordinators (`rk-coordinator`)** | ✅ Complete | Classic rebalance, static membership (`group.instance.id`), **KIP-848** (`ConsumerGroupHeartbeat`), **KIP-932 Share Groups** (concurrent acquire/ACK/Release/Reject/timeout redelivery), **KIP-1071 Streams Groups**, Raft-replicated offsets |
| **Idempotence & EOS Transactions (`rk-coordinator` / `rk-broker`)** | ✅ Complete | Idempotent sequence deduplication, single/cross-topic atomic transactions, `SendOffsetsToTransaction`, `read_committed` isolation, zombie producer fencing, cross-node `WriteTxnMarkers` RPC, **active transaction state replicated in Raft for seamless failover after hard-killing the controller** |
| **Control-Plane Raft & Data-Plane Replication (`rk-raft` / `rk-replication`)** | ✅ Complete | `openraft` control-plane consensus, unified `ClusterId` replication, Epoch-Fenced ISR/ELR, precise `last_caught_up_ms` shrink, split-brain prevention, automatic unfencing on partition healing, dual-stage hard-kill failover (data broker + active controller) |
| **Enterprise Security & Quotas (`rk-security`)** | ✅ Complete | TLS 1.2/1.3 + mTLS, SASL (`PLAIN`, `SCRAM-SHA-256/512`, `OAUTHBEARER` **verified against real Keycloak 26 OIDC JWKS**, **pure-Rust Kerberos/GSSAPI verified against real MIT `krb5kdc` + JDK JGSS**), ACLs, Delegation Tokens, read/write client quotas |
| **Ecosystem & Operations (`rk-config` / `rk-cli` / `rk-admin-http`)** | ✅ Complete | Zero-config startup, hardware auto-tuning, `--ephemeral`, local 3-node cluster script, built-in CLI, Web UI, Prometheus `/metrics`; **Kafka Streams EOS v2 / Distributed Kafka Connect / Flink EOS 2PC / Spark Structured Streaming all verified end-to-end** |
| **Linux Benchmarks, 5-Min Soak & Durability** | ✅ Complete | Head-to-head on Tencent Cloud CVM (Linux 6.8 / 4 vCPU Xeon 8576C / 7.4 GiB) outperforming Apache Kafka `4.2.2` and **`4.4.0`** across all 6 workloads (vs 4.4.0: W1 +39.2%, W3 +47.8%, W4 15× lower latency, W5 2.34× pure read, 2.63× lower RSS); 5-min 60.5 GiB soak with zero memory/FD leaks; 100% `SIGKILL`/`SIGTERM` recovery |

---

## Testing and Compatibility

To give evaluators an honest view of project maturity, we follow a **"no inflated claims, no hidden gaps"** policy backed by an **8-layer automated and real-environment verification suite**. Full test logs and details are in **[`docs/testing-report.md`](docs/testing-report.md)**.

### 1. Eight-Layer Verification Overview

| Layer | Scope | Result | Key Metrics |
| :--- | :--- | :---: | :--- |
| **L1. Unit Tests & Coverage Gate** | `cargo test --workspace` + `clippy -D warnings` + `cargo-llvm-cov` | **PASS** | Workspace LLVM line coverage **84.00%** (18,122 / 21,575 lines, gate ≥ 80%), 0 warnings, 0 `unsafe` |
| **L2. Cross-Version × Multi-Stack Matrix** | **7 brokers** (Apache Kafka `3.9.2`–`4.4.0` + `RustKafka`) × **7 client suites** (6 independent wire stacks) | **49 / 49 PASS** | **97** cases per target, **679** matrix runs (Kafka 3.9 skips 6 KIP-848 cases; all remaining 673 pass) |
| **L3. Real-Client Security, Compaction & Restart** | External Java / Go / Python / Rust clients against RustKafka | **ALL PASS** | TLS + mTLS, PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER, ACL enforcement, Delegation Tokens, Log Compaction, restart durability |
| **L4. Local 3-Node Cluster & Dual `SIGKILL` Chaos** | 3-node RustKafka (`:39092–:39094`) × Java / Go / Python / Rust | **ALL PASS** | 3 brokers / 3 Raft voters, `RF=3` + `min.insync.replicas=2`, cross-node EOS transactions, **hard-kill Node 3 + active Controller Node 1 with zero offset loss & full ISR=3 recovery** |
| **L5. Chaos Simulation & Frontier Protocols** | Built-in network partition + `ENOSPC` injection + E2E protocol suites | **ALL PASS** | Split-brain protection + 1-1-1 CP safety, disk-full degradation/recovery, 16/16 multi-round linearizability, KIP-932, KIP-405, OIDC JWKS rotation, pure-Rust Kerberos/GSSAPI, RecordBatch v0/v1 |
| **L6. Real External Infrastructure & Official Queue Client** | Real **VersityGW S3** + **MIT `krb5kdc`** + **Keycloak 26 OIDC** + official **Kafka 4.1.1 `KafkaShareConsumer`** | **4 / 4 PASS** | Strict S3 SigV4 offload/eviction/cold read; real MIT keytab + JDK JGSS mutual auth & ACL; Keycloak RS256 remote JWKS; official 4.1.1 share consumer (0.51s) |
| **L7. Four Heavy Stream-Processing Frameworks** | **Kafka Streams 3.9.1** + **Distributed Kafka Connect 3.9.2** + **Flink 1.20.1** + **Spark 3.5.4** | **4 / 4 PASS** | Streams EOS v2 (6.58s), Connect REST Source/Sink (13s), Flink EOS 2PC (7.28s), Spark Checkpoint resume (16.64s) |
| **L8. Linux 6.8 Benchmarks, 5-Min Soak & Crash Recovery** | Tencent Cloud CVM (4 vCPU Xeon 8576C / 7.4 GiB) vs **Apache Kafka 4.2.2 & 4.4.0** + 60.5 GiB soak + `SIGKILL`/`SIGTERM` | **ALL PASS** | Cold start **3 ms** vs 2,446 ms; leads Kafka 4.4.0 across all 6 workloads (W1 +39.2%, W4 15× lower latency, W5 2.34× pure read, RSS 440 MB vs 1,158 MB); 5-min soak zero leaks; 100% crash recovery |

### 2. Cross-Version × 6 Independent Wire Stacks Matrix

Covers the **6 independent Kafka wire protocol implementations** behind 95%+ of production clients (official Java, `franz-go`, `IBM/sarama`, `librdkafka` [C/C++/Python/Rust/PHP/.NET], pure-Python `kafka-python-ng`, pure-JS `kafkajs`):

| Broker Target | `java` (22) | `go` (16) | `go-sarama` (10) | `python` (17) | `python-ng` (8) | `rust` (14) | `node` (10) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `apache/kafka:3.9.2` | PASS* | PASS | PASS | PASS* | PASS | PASS* | PASS |
| `apache/kafka:4.0.2` – `4.4.0` (5 versions) | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| **`rustkafka` (release)** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** |

> `*` Kafka `3.9.2` did not ship GA KIP-848, so 6 KIP-848 cases are skipped on 3.9; Kafka `4.0`–`4.4` and `rustkafka` pass **97/97 with zero skips**.

### 3. Linux 6.8 Cloud Head-to-Head Benchmark & Soak Snapshot

Measured on Tencent Cloud CVM (Ubuntu 24.04.5 LTS, Linux 6.8, **4 vCPU Intel Xeon Platinum 8576C**, **7.4 GiB RAM**, ext4 cloud disk ~109 MB/s raw sequential write) using Apache Kafka's official `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh` (12 partitions, `acks=1`, Kafka 4.2.2 & 4.4.0 configured with `-Xmx3G -Xms3G`; full data in [`docs/testing-report.md`](docs/testing-report.md)):

| Metric (12 Partitions, `acks=1`) | **RustKafka (Default `Periodic` 100ms fsync)** | Apache Kafka `4.2.2` (`-Xmx3G`) | **Apache Kafka `4.4.0` (Latest, `-Xmx3G`)** | RustKafka vs Kafka `4.4.0` |
| :--- | :---: | :---: | :---: | :---: |
| **Cold Start Time** | **3 ms** | 2,683 ms | 2,446 ms | **815× faster** |
| **W1 Single Producer (1M × 1KB)** | **220,459 msg/s (avg 3.20ms, p99 38ms)** | 162,206 msg/s (avg 34.1ms, p99 176ms) | 158,428 msg/s (avg 36.6ms, p99 237ms) | **+39.2% / 11.4× lower avg** |
| **W2 Low Latency (200k × 256B, linger=0)** | **209,644 msg/s (avg 8.39ms, p50 5ms)** | 165,563 msg/s (avg 17.8ms, p50 15ms) | 205,550 msg/s (avg 11.7ms, p50 9ms, p99 36ms) | **+2.0% / 28% lower avg** |
| **W3 LZ4 Compressed (1M × 1KB)** | **173,250 msg/s (avg 2.77ms, p99 62ms)** | 141,323 msg/s (avg 29.3ms, p99 430ms) | 117,192 msg/s (avg 77.8ms, p99 752ms) | **+47.8% / 12.1× lower p99** |
| **W4 4 Concurrent Producers (2M × 1KB)** | **157,196 msg/s (avg 12.6–15.2ms, p99 158–176ms)** | 136,101 msg/s (avg 351–444ms, p99 1.08–1.45s) | 136,323 msg/s (avg 189–235ms, p99 645–750ms) | **+15.3% / 15.2× lower avg** |
| **W5 Single Cold-Read Consumer (1M × 1KB)** | **535,045 msg/s (pure fetch 682.9 MB/s)** | 107,585 msg/s (pure fetch 197.2 MB/s) | 129,786 msg/s (pure fetch 291.7 MB/s) | **4.12× total / 2.34× pure fetch** |
| **W6 4 Concurrent Consumers (2M × 1KB)** | **280,308 msg/s (273.7 MB/s)** | 205,318 msg/s (200.5 MB/s) | 199,581 msg/s (194.9 MB/s) | **+40.4%** |
| **Post-Benchmark / Peak RSS** | **440 MB / 448 MB** | 1,624 MB / 1,624 MB | 1,158 MB / 1,158 MB | **2.63× lower memory** |

- **5-Minute Continuous Soak Endurance**: Sustained 70,000 msg/s writes (21M messages / 20.5 GiB) + two real-time consumer groups reading 41M messages (40.0 GiB), across ~640 32 MB segment rolls and ~540 retention deletions (256 MB/partition). RSS stayed flat at **353–378 MB** (peak **388 MB**), open FDs held steady at **300–346**, and average write latency remained **2.1 ms (p99 34–35 ms)** with zero leaks.
- **Real Crash Recovery**: `strict-sync + acks=all + SIGKILL` recovered **5,000/5,000 (0 loss)**; default `periodic` in-flight `SIGKILL` recovered **9,941/9,941 (100% intact, 0 corruption)**; graceful `SIGTERM` flushed and exited in **1 ms** recovering **20,000/20,000**.

### 4. Known Boundaries and Pending Verifications

Current known boundaries and remaining physical-environment verifications (see [`docs/testing-report.md#7-未覆盖场景与已知限制透明声明`](docs/testing-report.md#7-未覆盖场景与已知限制透明声明) and [`docs/enterprise-audit-report-v0.1.8.md`](docs/enterprise-audit-report-v0.1.8.md)):

- **Bare-Metal Linux 6.x `io_uring` & Multi-Host OpenMessaging Benchmark**: Current Linux benchmarks were run on a 4-vCPU cloud VM (POSIX `pread`/`writev` backend); bare-metal `io_uring` / `sendfile` and multi-generator 10GbE saturation numbers have not yet been published.
- **Multi-Host 7×24h Long-Running Soak & Physical Power-Loss Testing**: 24–72 hour multi-host cross-rack network jitter soak and real physical power-loss sign-off should be run in the target pre-production cluster.
- **Migration Model & Kerberos Cipher Scope**: The control plane uses `openraft` and does not join an existing Apache Kafka KRaft quorum in-place (production migrations use a Blue-Green dual-cluster workflow); built-in pure-Rust Kerberos supports standard `aes128/256-cts-hmac-sha1-96` + `QOP=auth` and should be paired with TLS and validated against the target Active Directory / S3 environment prior to rollout.

### 5. Reproduce All Verification Suites

```bash
# L1: Workspace tests, Clippy, and ≥80% LLVM line coverage gate
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
./scripts/coverage.sh

# L2: Launch Docker Kafka 3.9–4.4 and run the 49-cell multi-stack matrix (requires Docker + JDK/Go/Python/Node)
./tests/compat/docker/kafka.sh up
./tests/compat/run_matrix.sh

# L3: External client TLS/mTLS + SASL + ACL + Log Compaction + restart durability suite
./tests/compat/run_security_and_durability.sh

# L4: Local 3-node RustKafka cluster multi-language + dual-stage SIGKILL chaos failover suite
./tests/compat/run_cluster_matrix.sh

# L6 & L7: Real S3 / MIT KDC / Keycloak 26 + Kafka 4.1 ShareConsumer + Streams / Connect / Flink / Spark
./tests/compat/run_ecosystem_and_infra.sh

# Head-to-head benchmark using official Kafka perf tools
./tests/compat/run_perf_compare.sh
```

---

## Architecture and Workspace Layout

```text
  Kafka Clients (Java / Go / Python / Rust / Node / C / PHP / kcat)
         │  TCP / TLS / mTLS (Kafka Wire Protocol)
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  rk-broker : Connections · SASL/ACL/Quotas · 77-API Dispatcher      │
  │              Purgatory Long-Poll · Inter-Broker Replication/Txn RPC │
  ├──────────────────────┬──────────────────────┬───────────────────────┤
  │  rk-protocol         │  rk-coordinator      │  rk-replication       │
  │  200-Schema Codegen  │  Classic + KIP-848   │  Leader HW / ISR      │
  │  RecordBatch v2      │  Idempotent & EOS    │  ELR & Failover       │
  ├──────────────────────┴──────────────────────┼───────────────────────┤
  │  rk-storage : Segments · Sparse Indexes     │  rk-raft / metadata   │
  │               Compaction · CRC32C · JBOD    │  OpenRaft Control     │
  └─────────────────────────────────────────────┴───────────────────────┘
         ▲                                           ▲
         │  rk-cli (Built-in CLI & Perf)             │  rk-admin-http (Web UI & /metrics)
```

The workspace is organized into 14 cohesive crates (all enforcing `#![forbid(unsafe_code)]`):

| Crate | Core Responsibility |
| :--- | :--- |
| `rk-common` | Shared types, Kafka `ErrorCode` mappings, clock/filesystem primitives, and unified errors |
| `rk-config` | Zero-config defaults, hardware auto-tuning, TOML/ENV loading, redaction, and `doctor` checks |
| `rk-protocol-gen` | Build-time generator parsing `specs/kafka-3.9/` (200 official JSON schemas) into typed Rust codecs |
| `rk-protocol` | Kafka wire framing, CRC32C, 5 compression codecs, and RecordBatch v0/v1/v2 read/write |
| `rk-storage` | Segment logs, sparse offset/timestamp indexes, log compaction, crash recovery, JBOD, and KIP-405 tiered storage |
| `rk-metadata` | Cluster metadata state machine (brokers, topics, partitions, ACLs, quotas, SCRAM, tokens, configs) |
| `rk-raft` | `openraft` control-plane consensus wrapper, transparent leader forwarding, and node lifecycle |
| `rk-replication` | Data-plane Leader/Follower state machine, HW advancement, ISR/ELR, and epoch truncation |
| `rk-coordinator` | Classic, KIP-848, KIP-932 Share & KIP-1071 Streams coordinators, offsets, idempotence, and EOS transactions |
| `rk-security` | `rustls` TLS/mTLS, SASL (PLAIN/SCRAM/OAUTHBEARER/Kerberos), ACL engine, and token-bucket quotas |
| `rk-broker` | Core broker runtime, TCP/TLS loop, 77-API dispatcher, Purgatory, and background replication/liveness tasks |
| `rk-admin-http` | `axum`-based embedded Web UI, `/healthz` & `/readyz` probes, and Prometheus `/metrics` |
| `rk-cli` | Built-in CLI subcommands (`start`, `topic`, `group`, `cluster`, `config`, `doctor`, `perf`) |
| `rk-server` | Final `rustkafka` single static binary entrypoint |

---

## Documentation

- [**Engineering Refactoring & Quality Governance (`docs/engineering-refactor-v0.1.9.md`)**](docs/engineering-refactor-v0.1.9.md) — `v0.1.9` 14-crate modularization, dependency hygiene, test pyramid rebuild, and audit bug fixes *(Chinese)*
- [**Enterprise Production & Longevity Audit (`docs/enterprise-audit-report-v0.1.8.md`)**](docs/enterprise-audit-report-v0.1.8.md) — `v0.1.8` zero-trust line-by-line audit and P0/P1/P2 remediation report *(Chinese)*
- [**Testing & Compatibility Report (`docs/testing-report.md`)**](docs/testing-report.md) — 8-layer test results (incl. Linux 6.8 benchmarks & 60.5 GiB soak), coverage breakdown, fixed bugs, and open boundaries *(Chinese)*
- [**Design & Architecture Overview (`docs/README.md`)**](docs/README.md) — Project positioning, performance targets, and core Architecture Decision Records (ADRs) *(Chinese)*
- [**System Architecture (`docs/architecture.md`)**](docs/architecture.md) — Layered data flow, concurrency model, backpressure, and memory budgets *(Chinese)*
- [**Protocol & Storage Engine (`docs/protocol-and-storage.md`)**](docs/protocol-and-storage.md) — Code generation, protocol matrix, and Segment storage internals *(Chinese)*
- [**Deployment Modes & High Availability (`docs/cluster-ops-and-dx.md`)**](docs/cluster-ops-and-dx.md) — Standalone/cluster operations, auto-tuning, Raft+ISR, and observability *(Chinese)*
- [**Quality Assurance & Roadmap (`docs/testing-and-roadmap.md`)**](docs/testing-and-roadmap.md) — Testing strategy, coverage gates, and evolution roadmap *(Chinese)*

---

## Contributing

Issues, compatibility test cases, and Pull Requests are welcome! Please read [**CONTRIBUTING.md**](CONTRIBUTING.md) and ensure all local quality gates pass before opening a PR:

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```

---

## License

Licensed under the [Apache License 2.0](LICENSE).
