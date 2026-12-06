# RustKafka v0.1.4 18 小时稳定性压测报告与问题排查

- **测试日期**：2026-12-05 23:45:32 至 2026-12-06 17:59+（排查采样时累计运行约 **18 小时 10 分钟**）
- **被测版本**：`rustkafka 0.1.4`（历史版本，Standalone 单节点模式）
- **测试环境**：压测服务器 `123.207.85.146`（`/home/ubuntu/rk-soak`，4 vCPU / 7.4 GiB RAM / 49 GiB 磁盘）
- **排查方式**：远程只读分析 `logs/rustkafka.log`、`logs/monitor.log`、`logs/metrics.csv`、`tmp/load_stats.json`、`/metrics`、`/api/v1/*` 以及 `/proc/<pid>` 与 `data/` 文件系统运行时状态。

---

## 一、压测配置与负载模型

### 1.1 Broker 配置（`rustkafka.toml`）

```toml
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:9092"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:9093"
http_addr = "127.0.0.1:18080"
data_dirs = ["/home/ubuntu/rk-soak/data"]

[defaults]
num_partitions = 6
replication_factor = 1
min_insync_replicas = 1
retention = "6h"
retention_bytes = "160MB"
auto_create_topics = false

[advanced]
flush_policy = "periodic"
flush_interval_ms = 100
segment_size = "32MB"
max_message_size = "16MB"
enable_web_ui = true
```

### 1.2 压测工作负载（`soak_load.py`）与监控（`monitor.py`）

- **4 个 Topic（共 26 个分区，RF=1）**：
  - `soak-orders`（12 分区，`cleanup.policy=delete`）：LZ4 压缩，10 分钟正弦波（6,000–16,000 msg/s）叠加每 5 分钟 15 秒 22,000 msg/s 突发，消息体 256B–4KB JSON（内嵌 CRC32 校验）。
  - `soak-blobs`（6 分区，`cleanup.policy=delete`）：1KB–48KB 随机二进制消息，轮换 `none` / `zstd` / `snappy` 压缩，Header 携带 CRC32。
  - `soak-compacted`（4 分区，`cleanup.policy=compact`）：GZIP 压缩，约 500 msg/s，5,000 有限键空间随机更新 + 10% tombstone（`value=None`），持续触发 Log Compaction。
  - `soak-eos`（4 分区，`cleanup.policy=delete`）：`enable.idempotence=True`、`acks=all`，每 2 秒 1 个事务（每事务 40 条消息，90% commit、10% abort）。
- **3 个消费组**：
  - `soak-cg-hot`：实时消费 `soak-orders`（每批 `consume(500, timeout=0.5)`），1/20 抽样校 CRC32 并统计端到端延迟（保留最近 2,000 个样本）。
  - `soak-cg-cold`：消费 `soak-orders` + `soak-blobs`，每 60 秒主动暂停 25 秒、追赶 35 秒，持续制造冷磁盘读；`soak-blobs` 1/10 抽检 CRC32。
  - `soak-cg-eos`：`isolation.level=read_committed` 消费 `soak-eos`，断言零中止消息泄露。
- **监控脚本**：`monitor.py` 每 30 秒采样进程 `/proc`、磁盘 I/O、`data/` 大小、`/readyz`、`/api/v1/overview`、`/api/v1/groups` 与 `load_stats.json`，写入 `logs/metrics.csv`（排查时共 2,176 条样本）。

---

## 二、总体稳定性运行数据

### 2.1 累计可靠性与吞吐汇总（排查时刻快照）

| 指标 | 实测数值 | 判定 |
|---|---|---|
| 连续运行时长 | 18 小时 10+ 分钟（无重启） | 正常 |
| `/readyz` 探针成功率 | `2176 / 2176`（100%） | 正常 |
| 累计请求总数 | `64,082,285`（Produce 5,432 万 / Fetch 959 万） | 正常 |
| 累计写入消息 / 流量 | `800,099,312` 条 / `1.036 TB` | 正常 |
| 累计消费消息 / 流量 | `~1,515,000,000` 条 / `1.797 TB` | 正常 |
| Broker 请求错误 / 限流数 | `0` / `0` | 正常 |
| 客户端 Produce 错误数 | `0` | 正常 |
| CRC32 校验抽检 / 错误数 | `38,913,587` 次 / `0` 错 | 正常 |
| EOS 已提交 / 已消费 / 泄露 | `1,148,040` / `1,148,040` / `0` 泄露（中止 127,520 条全屏蔽） | 正常 |
| 进程线程数 / 活跃连接数 | 恒定 `6` 线程 / 恒定 `13` 连接 | 正常 |
| Swap / 系统内核 OOM 或 IO 报错 | `0 MB` / 无报错 | 正常 |
| 稳态磁盘占用 / 段数 | `2.8 – 2.9 GB` / `104 – 108` 段 | 正常 |
| 稳态 RSS / 峰值 HWM / 打开 FD | `546.4 MB` / `578.4 MB`（`VmHWM 592 MB`）/ `395 – 412` | **偏高，见问题 3、4** |

### 2.2 按运行小时趋势（`metrics.csv` 全量聚合）

| Hr | 样本 | RSS 均值/峰值(MB) | FD均值 | rkCPU 均值/峰值 | iowait | 磁盘(MB) | 段数 | 写入(msg/s) | Req/s | Lat>100(/30s) | E2E p50(ms) | E2E p99(ms) | Lag 均值/峰值 | hot% | 错误(b/c/p) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 119 | 490.4 / 529.8 | 365 | 21.6 / 30.6% | 10.1% | 2681 | 102 | 12227 | 981 | 91.5 | 39.9 | 235.8 | 165k / 463k | 99.09 | 0/0/0 |
| 1 | 120 | 521.9 / 541.4 | 373 | 23.7 / 31.6% | 10.0% | 2746 | 104 | 12209 | 979 | 94.0 | 39.3 | 237.4 | 92k / 503k | 98.90 | 0/0/0 |
| 2 | 120 | 536.3 / 568.0 | 374 | 23.8 / 29.8% | 9.8% | 2755 | 104 | 12214 | 979 | 94.3 | 38.3 | 243.8 | 82k / 182k | 98.90 | 0/0/0 |
| 3 | 120 | 537.9 / 568.8 | 375 | 23.8 / 29.7% | 9.6% | 2778 | 104 | 12217 | 979 | 94.4 | 37.1 | 245.3 | 73k / 183k | 98.85 | 0/0/0 |
| 4 | 120 | 540.2 / 540.2 | 376 | 24.0 / 30.0% | 9.4% | 2787 | 103 | 12210 | 980 | 94.0 | 37.5 | 246.6 | 125k / 264k | 98.80 | 0/0/0 |
| 5 | 120 | 540.2 / 540.2 | 375 | 23.9 / 30.2% | 9.4% | 2796 | 103 | 12211 | 981 | 93.9 | 36.9 | 245.3 | 105k / 275k | 98.80 | 0/0/0 |
| 6 | 120 | 543.0 / 544.5 | 378 | 24.0 / 29.5% | 9.4% | 2818 | 104 | 12211 | 979 | 94.9 | 37.0 | 245.3 | 154k / 351k | 98.80 | 0/0/0 |
| 7 | 120 | 544.9 / 569.3 | 379 | 24.1 / 30.9% | 9.6% | 2833 | 104 | 12207 | 978 | 94.7 | 40.6 | 272.1 | 141k / 373k | 98.80 | 0/0/0 |
| 8 | 120 | 545.5 / 577.1 | 391 | 24.1 / 30.2% | 9.9% | 2846 | 107 | 12212 | 979 | 93.8 | 39.4 | 252.6 | 184k / 458k | 98.76 | 0/0/0 |
| 9 | 119 | 545.5 / 577.2 | 397 | 24.3 / 29.0% | 10.2% | 2864 | 108 | 12227 | 979 | 93.2 | 39.8 | 251.7 | 187k / 486k | 98.70 | 0/0/0 |
| 10 | 120 | 545.2 / 545.2 | 400 | 24.1 / 30.0% | 10.3% | 2881 | 108 | 12209 | 978 | 93.9 | 40.0 | 261.8 | 122k / 514k | 98.70 | 0/0/0 |
| 11 | 120 | 545.2 / 545.2 | 401 | 24.2 / 29.3% | 10.4% | 2899 | 108 | 12210 | 978 | 94.4 | 37.7 | 252.4 | 105k / 308k | 98.70 | 0/0/0 |
| 12 | 120 | 545.7 / 577.2 | 400 | 24.1 / 29.4% | 10.4% | 2916 | 108 | 12208 | 977 | 94.3 | 39.5 | 249.5 | 75k / 186k | 98.70 | 0/0/0 |
| 13 | 120 | 546.3 / 578.1 | 400 | 24.2 / 30.6% | 10.4% | 2934 | 108 | 12211 | 976 | 94.1 | 38.8 | 257.6 | 100k / 238k | 98.70 | 0/0/0 |
| 14 | 120 | 546.4 / 578.1 | 388 | 24.2 / 31.6% | 10.4% | 2832 | 104 | 12210 | 977 | 93.5 | 37.3 | 255.1 | 128k / 330k | 98.63 | 0/0/0 |
| 15 | 120 | 546.1 / 546.1 | 385 | 24.1 / 31.2% | 10.3% | 2829 | 104 | 12212 | 977 | 93.4 | 38.0 | 251.4 | 124k / 334k | 98.60 | 0/0/0 |
| 16 | 120 | 546.1 / 546.4 | 395 | 24.2 / 31.0% | 10.4% | 2848 | 107 | 12215 | 977 | 93.9 | 39.3 | 255.0 | 170k / 426k | 98.60 | 0/0/0 |
| 17 | 119 | 547.1 / 578.4 | 399 | 24.1 / 31.8% | 10.2% | 2869 | 108 | 12223 | 977 | 94.5 | 40.4 | 251.0 | 167k / 480k | 98.60 | 0/0/0 |
| 18 | 19 | 546.4 / 546.4 | 400 | 24.0 / 29.9% | 10.1% | 2868 | 107 | 12356 | 980 | 93.7 | 40.5 | 244.6 | 97k / 339k | 98.60 | 0/0/0 |

---

## 三、发现的 5 个核心问题（带实测证据）

### 问题 1（严重）：Log Compaction 无状态每 1.23 秒重复重写已干净老段，且阻塞主线程导致 CPU 翻 3 倍、尾延迟恶化 4~13 倍

- **现象与证据**：
  - 连续 12 秒以 0.5s 间隔监控 `data/soak-compacted-0` 老段 `00000000000008039073.log`：字节数恒定为 `856,750` B，但**每隔精确 `1.23 秒` 更换一次 inode 并刷新 mtime**（4 个分区串行一轮约耗时 220–230ms，叠加 1 秒轮询间隔 = 1.23s）。18 小时累计无意义重复重写约 **5.2 万轮（~21 万次）**，产生约 **180 GB** 无效磁盘写放大。
  - 启动第 7 分钟（`23:52:34`，`elap=420s`，恰为 `soak-compacted` 写满滚出首个 32 MB 段的时刻）发生永久性阶跃劣化；同吞吐区间（13k–18k msg/s）前后对比：

| 指标（13k–18k msg/s 同吞吐对比） | 压缩启动前（0–6.5 min） | 压缩启动后（7.5 min–18 h） | 变化 |
|---|---:|---:|---:|
| `rustkafka` CPU | `8.60%` | `25.36%` | **+16.76%（~3x）** |
| 进程磁盘写入 `IO_W` | `20.44 MB/s` | `26.96 MB/s` | **+6.52 MB/s** |
| `Lat>100ms` 请求数（每 30s） | `69.7` | `94.0` | **+24.3（≈30s/1.23s）** |
| `soak-orders` E2E p50 | `14.8 ms` | `24.0 ms` | **+62%** |
| `soak-orders` E2E p99 | `62.8 ms` | `237.8 ms` | **3.8x** |

  - 每隔约 **420–430 秒**（新滚出 32 MB 脏段），会出现 **+32 MB 瞬时 RSS 尖峰**（546→578 MB，随后回落 -32 MB）及 **680–828 ms 的 E2E p99 尖峰**（18 小时记录 64 次 `e2e_p99 ≥ 400ms`，间隔全为 420–430s 整数倍）。
  - 4 个 `tokio-rt-worker` 线程均匀各消耗 ~5.7% CPU（累计 ~1h+），而 blocking 线程仅 0.9%，表明同步 CPU/IO 密集压缩直接占用了异步工作线程或长期持有分区写锁。
  - 另观测到 `.log` 换新 inode 替换时，`.index`/`.timeindex` 维持原 inode 原地覆写，异常崩溃时有数据/索引不一致隐患。

### 问题 2（中高）：Raft 元数据日志每次写入全量 JSON 序列化重写 `raft_log.json`

- **现象与证据**：
  - `data/__cluster_metadata-0/raft_log.json` 常驻 1,000–3,000 条日志（每 2,000 条触发 snapshot + purge），文件大小约 **1.4–1.6 MB**。
  - 在 6 秒观测窗口内，仅 `soak-eos` 每 2 秒 1 个事务（`UpsertTransaction`），`raft_log.json` 就被完整重写替换 **5 次**（每次写 ~1.6 MB，且直接观测到 `raft_log.json.tmp` 正在被覆写），`raft_sm.json` 同步重写 5 次。
- **影响**：0.5 TPS 事务在 18 小时产生超 150 GB 元数据写放大；高并发事务/元数据变更场景下会成为严重 IO/CPU 瓶颈。

### 问题 3（中高）：内存预算监控失明（漏报 99.98%）且 546 MB 匿名堆常驻

- **现象与证据**：
  - `/metrics` 与 `/api/v1/overview` 报告 `rustkafka_memory_allocated_bytes` 仅 **`3.5 KB – 86 KB`**（占 2 GB `memory_budget_bytes` 的 0.004%），但 `/proc/134582/status` 实际 **`RssAnon = 547.9 MB`**（`VmRSS = 559.5 MB`，`RssFile = 11.6 MB`）。
  - `/proc/134582/smaps` 显示由 **8 个 64 MB 对齐的匿名区域（`65528 kB × 8`）+ 35 MB `[heap]`** 组成（主要为 HotTail 等常驻内存缓冲未纳入账本，叠加 glibc `ptmalloc2` 多线程 arena 碎片滞留不归还 OS）。
- **影响**：内存配额背压机制几乎对真实常驻缓存失明；高分区数或大消息负载下无法按预算限流，面临直接被 OOM Killer 终止的风险。

### 问题 4（中）：已封印历史只读段未关闭写句柄，单段占用高达 4 个 FD

- **现象与证据**：
  - `/proc/134582/fd` 显示 `soak-orders` 与 `soak-blobs` 的已封印历史段同时持有 **4 个 FD**：`.log`（`l-wx` 只写）、`.log`（`lr-x` 只读）、`.index`（`l-wx`）、`.timeindex`（`l-wx`）。
  - 106–108 个段共占约 **400 个 FD**（扣除 socket 等固定约 25 个，平均每段 **3.48 个 FD**）。
- **影响**：无泄漏，但大规模场景（如数百上千分区 × 数十段）下 FD 消耗被放大 3–4 倍，容易撞破 `ulimit -n` 触发 `EMFILE`。

### 问题 5（低~中）：指标失真与可观测性盲区

- **长轮询 Fetch 污染请求延迟直方图**：在 compaction 触发前的空闲阶段，每 30 秒仍稳定出现约 `68 次` `latency_gt_100ms`，源于 `soak-cg-eos` 消费低频主题 `soak-eos` 时的 `max_wait_ms`（默认 500ms）正常空等待被计入请求处理耗时，掩盖真实慢请求。
- **Broker 业务层运维日志缺失**：18 小时 `rustkafka.log` 共 565 行，除启动横幅外 100% 是 `openraft` snapshot `INFO` 日志，缺少 compaction 耗时/清理统计、retention 删段、慢请求等运行日志，导致问题 1 空转 21 万次完全无日志暴露。
- **小瑕疵**：Standalone 模式下 `/api/v1/overview` 的 broker `last_heartbeat_ms` 停留在启动时间戳未刷新。

---

## 四、已排除的“伪异常”

1. **波谷低流量时 `e2e_p50` 升至 57ms**：在压缩触发前（`elap=360s`）已出现，系压测端 `worker_hot_consumer` 调用 `consume(num_messages=500, timeout=0.5)` 在低速 ~7,000 msg/s 下凑齐 500 条本身耗时 ~70ms 所致。
2. **第 14 小时磁盘回落 ~100 MB（此前 12 小时缓增 ~17 MB/h）**：`soak-eos` 每分区写入仅 ~4.3 MB/h，写满首段 32 MB 需 ~7.4h，再加 `retention = "6h"` 于 ~13.5h 四个分区同时触发过期删段（4 × 32 MB），符合预期。

---

## 五、对照当前工作区代码（v0.1.5+）的核查与修复记录

逐项核对当前仓库最新源码（含并行修复改动）后的状态与落地结果如下：

| 问题项 | 核查前现状（当前最新源码） | 本次修复措施与涉及文件 | 验证测试 |
|---|---|---|---|
| **问题 1：Log Compaction 每 1.23s 重复重写已干净段 & 阻塞** | **部分修复**：`prepare_compaction` 已移到 `spawn_blocking` 且移出分区写锁，并受 `min(LSO, HW)` 保护；但**无状态每 1s 重复重写所有已干净老段、清空 `hot_tail` 以及 `.index` 非原子覆盖**仍存在。 | **已修复**：<br>1. `crates/rk-storage/src/compaction.rs`：`StagedCompaction` 记录 `cleaned_up_to_offset`、`earliest_kept_tombstone_ts`、`aborted_txns_count`；Pass 2 跳过内容零变化的段与未变动的 batch，不再重复写 `.log.cleaned`。<br>2. `crates/rk-storage/src/log.rs`：新增 `compacted_up_to_offset` / `earliest_compacted_tombstone_ts` / `compacted_aborted_count` 状态及 `snapshot_sealed_for_compaction_at(now_ms, delete_retention_ms)`；仅当有新可清理封印段、中止事务数变化或保留 tombstone 到期时才触发压缩；未改写任何段时不清空 `hot_tail`。<br>3. `crates/rk-storage/src/segment.rs`：恢复重建 `.index`/`.timeindex` 改为 `write_atomic_durable`。<br>4. `crates/rk-broker/src/broker.rs`：后台调度接入 `snapshot_sealed_for_compaction_at`。 | `rk-storage`: `compaction_skips_clean_segments_until_new_roll_or_tombstone_expiry` 及全部已有压缩/故障测试；`rk-broker`: `e2e_compacted_topic_open_txn_abort_restart_preserves_committed_value` |
| **问题 2：Raft `raft_log.json` 全量 JSON 重写** | **已于当前代码修复**（无需重复改动）：`crates/rk-raft/src/lib.rs` 已替换为追加写 CRC32C WAL（`raft_log.wal`）+ 极小元数据文件（`raft_meta.json`），状态机 `raft_sm.json` 也已改为每 `SM_CHECKPOINT_INTERVAL = 128` 次 apply 才 checkpoint。 | 核查确认已解决，保留并行侧实现未改动。 | 源码核验通过（`crates/rk-raft/src/lib.rs`） |
| **问题 3：内存预算监控失明（漏报 99.98%）与 glibc 堆滞留** | **尚未修复**：`StorageManager` 已维护 `GlobalHotTailBudget`，但 `rk-admin-http` 只上报了在途请求帧的 `memory_budget.allocated_bytes()`，漏掉了 HotTail 缓存与 `PosixIo` 读缓冲池常驻内存；且 Linux 默认 glibc `ptmalloc2` 开满 8×64 MB arena 不归还空闲页。 | **已修复**：<br>1. `crates/rk-storage/src/io.rs`：新增 `StorageIo::pooled_memory_bytes()`（`PosixIo` 统计 `read_pool` 容量）。<br>2. `crates/rk-storage/src/manager.rs`：新增 `hot_tail_used_bytes()` 与 `resident_memory_bytes()`。<br>3. `crates/rk-broker/src/broker.rs` & `crates/rk-admin-http/src/lib.rs`：新增 `BrokerInner::reported_memory_allocated_bytes()` 并接入 `/metrics` 与 `/api/v1/overview`。<br>4. `Cargo.toml`、`crates/rk-server/Cargo.toml`、`crates/rk-server/src/main.rs`：为 `rustkafka` 二进制内置 `mimalloc` 全局分配器（`#[global_allocator]`），无需任何环境变量即可自动避免 glibc 8×64 MB arena 滞留并积极归还空闲物理页，高级用户仍可通过 `MIMALLOC_*` 环境变量覆盖调优。 | `rk-storage`: `sealed_segments_release_writer_handles_and_report_resident_memory`；`rk-admin-http`: `overview_reports_resident_cache_memory_and_refreshes_local_heartbeat`；`rk-server`: `cargo build` / `clippy` / `--version` 实测运行 |
| **问题 4：已封印历史段仍持写句柄（每段 4 FD）** | **尚未修复**：`PosixIo` 在 `writers` 中缓存了 `.log`/`.index`/`.timeindex` 写句柄，但段滚动封印后从未释放。 | **已修复**：<br>1. `crates/rk-storage/src/io.rs`：新增 `StorageIo::close_writer(&Path)`，`PosixIo` 移除 `writers` 对应缓存。<br>2. `crates/rk-storage/src/segment.rs`：新增 `Segment::release_write_handles`。<br>3. `crates/rk-storage/src/log.rs`：在 `append_validated_batches` / `append_follower_batches` 段滚动封印及压缩重开段时释放老段写句柄（周期刷盘 `sync_file` 会临时 open+sync+drop，不再重新缓存写 FD）。 | `rk-storage`: `sealed_segments_release_writer_handles_and_report_resident_memory`（验证滚动 ≥5 段后缓存写句柄 ≤3） |
| **问题 5：延迟直方图污染 + 运维日志盲区 + 本机心跳未刷新** | **尚未修复**：`Fetch` 在 `Purgatory` 的正常 `max_wait_ms` 空等直接计入 `request_latency_ms`；缺少 compaction/retention/慢请求日志；Standalone 本地节点 `last_heartbeat_ms` 停留在启动时刻。 | **已修复**：<br>1. `crates/rk-broker/src/dispatcher/data.rs` & `mod.rs`：`handle_fetch` 累计并返回 `Purgatory` 等待时长，请求延迟统计扣除该等待时长；真实处理耗时 `≥ 200ms` 时输出 `slow broker request` 告警日志。<br>2. `crates/rk-broker/src/broker.rs`：压缩实际清理段时输出结构化 `INFO` 日志（含耗时与记录数）；retention 周期删段按轮次汇总输出 `INFO` 日志。<br>3. `crates/rk-admin-http/src/lib.rs`：`/api/v1/overview` 实时刷新本地存活节点的 `last_heartbeat_ms`（零 Raft 写放大）。 | `rk-broker`: `long_poll_fetch_wait_excluded_from_latency_histogram`；`rk-admin-http`: `overview_reports_resident_cache_memory_and_refreshes_local_heartbeat` |

