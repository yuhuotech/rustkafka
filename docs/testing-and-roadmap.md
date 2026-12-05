# 测试质量保障体系与分阶段实施路线图

企业级消息队列最核心的价值不是峰值跑分，而是**不丢数、不崩溃、协议零坑、可验证**。本文档定义 RustKafka 的五层测试防线（含 **≥ 80% 单测行覆盖率硬门禁**）以及从脚手架到企业级集群的 M0–M5 演进路线图。

---

## 第一部分：五层质量与测试保障体系

```mermaid
flowchart BT
    L1["第 1 层：单元测试 + 属性测试 (cargo-llvm-cov ≥ 80% 行覆盖率硬门禁)"]
    L2["第 2 层：协议黄金字节比对 + 官方多语言客户端端到端兼容矩阵"]
    L3["第 3 层：确定性故障仿真测试 DST (断网 / 脑裂 / 撕裂写 / 坏盘 / 时钟偏移)"]
    L4["第 4 层：持续模糊测试 Fuzzing (防畸形网络包与损坏磁盘文件 Panic)"]
    L5["第 5 层：同硬件对比压测 (Criterion 微基准 + OpenMessaging Benchmark vs Kafka)"]

    L1 --> L2 --> L3 --> L4 --> L5
```

### 1.1 单元测试行覆盖率 ≥ 80% 硬门禁

为确保覆盖率真实有效（严禁通过无意义测试或降低断言凑数字），采取**架构可测性 + 分级目标 + CI 强阻断**：

1. **CI 门禁命令**：每次 PR/合并必须通过：
   * `cargo llvm-cov --workspace --lcov --output-path lcov.info --fail-under-lines 80`
   * `cargo clippy --workspace --all-targets -- -D warnings`
   * `cargo fmt --all -- --check`
   * `cargo deny check`（依赖安全漏洞与开源协议合规审计）
2. **分模块覆盖率红线（整体 ≥ 80%）**：

| 模块 | 行覆盖率目标 | 核心测试重点 |
| :--- | :---: | :--- |
| `rk-protocol` / `rk-protocol-gen` | **≥ 90%** | 全版本往返编解码（`proptest` 随机生成）、Flexible Tag 字段、RecordBatch v2 CRC/压缩边界 |
| `rk-storage` | **≥ 85%** | Segment 切段、稀疏索引二分、异常撕裂写截断恢复、Log Compaction、FD LRU、Retention 删除 |
| `rk-metadata` / `rk-coordinator` | **≥ 85%** | Classic/KIP-848 消费组 Rebalance 全状态迁移、幂等滑动窗口、事务两阶段提交与超时回滚 |
| `rk-replication` / `rk-raft` | **≥ 85%** | Leader Epoch 截断、ISR 扩缩、HW 推进、`min.insync.replicas` 拒绝写、ELR 选主 |
| `rk-security` / `rk-config` | **≥ 85%** | SCRAM 密码学握手、ACL ALLOW/DENY 优先级、配置校验与 cgroup 硬件自适应计算 |
| `rk-broker` / `rk-cli` / `rk-admin-http` | **≥ 75–80%** | 请求分发、Purgatory 超时唤醒、全局内存预算背压、CLI 参数解析与 HTTP 接口 |

3. **内存安全红线**：除 `rk-storage` 底层系统调用薄封装层（`sendfile` / `io_uring` / `mmap`，须逐行安全注释与 Miri/ASAN 检查）外，其余全部业务与协议 Crate 强制开启 **`#![forbid(unsafe_code)]`**。

---

### 1.2 协议 100% 兼容性自动化测试矩阵

不凭感觉宣称“兼容”，每一项协议能力都通过真实官方客户端自动化验证：

1. **Wire 黄金样本测试（Golden Wire Tests）**：
   * 针对每个 API Key 的代表性版本（旧版、首版 Flexible Version、最新版），保存一份从官方 Apache Kafka 抓包验证的二进制请求/响应样本，验证 `rk-protocol` 逐字节编码一致性。
2. **多语言官方客户端端到端回归套件（`tests/compat/`）**：
   * **Java 官方 `kafka-clients`**（3.7 / 3.9 / 4.0）：覆盖 Producer（`acks=0/1/all`、全压缩格式、幂等、事务）、Consumer（Classic & KIP-848、自动/手动提交、`read_committed`）、`AdminClient`。
   * **C/C++ `librdkafka` & `kcat`**：验证高吞吐流水线、断线重连与协议降级协商。
   * **Go `franz-go` & `sarama`** / **Rust `rdkafka`** / **Python `confluent-kafka`**：验证不同客户端实现的协议边角习惯。
   * **官方运维脚本兼容性**：直接执行官方 `kafka-topics.sh`、`kafka-consumer-groups.sh`、`kafka-configs.sh`、`kafka-acls.sh` 连接 RustKafka 执行 CRUD 操作。

---

### 1.3 确定性故障仿真测试（DST）与 Fuzzing

借鉴 FoundationDB / Redpanda 工程实践，通过 Trait 抽象实现**可复现种子（Seed）的确定性故障注入**：

* **模拟网络故障**：任意节点间丢包、乱序、延迟飙升、单向分区、Controller 脑裂隔离。
* **模拟存储与进程故障**：写入一半掉电（Torn Write）、`fdatasync` 失败、单盘 `EIO` 坏盘、节点随机 `SIGKILL` 重启、节点间时钟偏移。
* **自动化不变性断言（Invariants）**：
  * 任意返回 `acks=all` 成功的记录永不丢失且 Offset 单调严格一致；
  * 任意两个健康副本在同一 Offset 处字节完全一致（无日志分叉）；
  * `read_committed` 消费者永不读取已中止事务的消息。
* **持续 Fuzzing（`cargo-fuzz`）**：对 TCP 帧解码器、RecordBatch 解压校验器、`.log`/`.index` 启动恢复解析器持续跑模糊测试，确保任意恶意畸形包或损坏磁盘文件仅返回规范错误，绝不 `panic` 或 OOM。

---

## 第二部分：分阶段实施路线图（M0 – M5）

每个里程碑均为**端到端可运行、可演示、且达标 ≥ 80% 覆盖率**的增量交付，避免长期闭门造车。

```mermaid
flowchart LR
    M0["M0: 脚手架与协议生成"] --> M1["M1: 单机一键版 MVP"]
    M1 --> M2["M2: 消费组/幂等/UI"]
    M2 --> M3["M3: 多节点 HA 集群"]
    M3 --> M4["M4: 事务/安全/全兼容"]
    M4 --> M5["M5: 极限调优与压测认证"]
```

### 里程碑详情与验收标准（Definition of Done）

| 阶段 | 核心交付范围 | 客观验收标准（DoD） |
| :--- | :--- | :--- |
| **M0：工程底座与协议生成** | 搭建 Cargo Workspace、CI 门禁（`clippy`/`fmt`/`llvm-cov ≥ 80%`）；拉取并锁定 Kafka 3.9/4.0 官方协议 JSON Specs；实现 `rk-protocol-gen` 与 `rk-protocol`（含 RecordBatch v2 全压缩编解码 + 黄金字节测试）。 | 全量 Kafka 协议结构体自动生成并编译通过；黄金字节比对与 `proptest` 全绿；`rk-protocol` 覆盖率 ≥ 90%。 |
| **M1：单机一键启动 MVP** | 实现 `rk-storage`（Segment 写入/切段/稀疏索引/热尾环/重启恢复）、`rk-config`（零配置+自动调优）、`rk-broker`（网络层+内存背压+Purgatory）与 P0 核心 API（`ApiVersions`/`Metadata`/`Produce`/`Fetch`/`ListOffsets`/`CreateTopics`/`DeleteTopics`）；交付 `rustkafka start` 一键启动。 | 零配置执行 `rustkafka start` 在 `< 100ms` 内就绪；官方 `kafka-clients` Java、`kcat`、`rdkafka` 可直接建 Topic 并生产/消费；单测覆盖率 ≥ 80%。 |
| **M2：消费组、幂等与开箱体验** | 实现 `__consumer_offsets` 内部 Topic、Classic Consumer Group 完整 Rebalance 状态机（含 Static Membership & Cooperative Sticky）；实现幂等 Producer 序列号防重；实现日志 Retention 与后台 Log Compaction；交付 `rustkafka topic/group/doctor/perf` CLI 与内置 Web 控制台（`:18080`）。 | 多实例消费者动态扩缩容不丢不乱；重复网络重发消息精准去重；Compaction 正确回收旧 Key；单机可替代本地 Kafka 开发环境；覆盖率 ≥ 80%。 |
| **M3：多节点高可用集群** | 实现 `rk-raft` 控制面 Quorum（基于 `openraft`，支持单机平滑扩至 3/5 节点）；实现 `rk-replication` 数据面 Leader/Follower 批量同步、ISR、`min.insync.replicas`、Leader Epoch 截断与 ELR；实现机架感知、优雅停机（Controlled Shutdown）、JBOD 坏盘隔离与 `rustkafka start --cluster --join` 一键组网。 | 3 节点集群在压测中随机 `kill -9` 任意节点（含 Leader/Controller），`acks=all` 零丢数且秒级自愈；DST 混沌仿真 1000+ 随机种子全通过；覆盖率 ≥ 80%。 |
| **M4：企业级完备与全协议对齐** | 实现 Transactions（EOS 两阶段提交、`__transaction_state`、`read_committed` LSO 过滤）；实现 TLS/mTLS（`rustls`）、SASL（PLAIN/SCRAM/OAUTH）与 Kafka ACL；实现动态配置（`IncrementalAlterConfigs`）、Client Quotas 限流、分区迁移（Reassignment）与 KIP-848 新版消费组协议。 | 官方 Java `kafka-clients` 事务 EOS、SCRAM+TLS+ACL、Kafka UI 全功能测试 100% 通过；P0+P1+核心 P2 协议矩阵全绿；覆盖率 ≥ 80%。 |
| **M5：极限性能调优与发布认证** | 落地 Linux `sendfile()` 零拷贝与可选 `io_uring` + `O_DIRECT` 存储后端；完成 Flamegraph 热点剖面调优、万级分区压测与长稳浸泡测试（72 小时持续压测无内存泄漏）；输出同硬件对比 Apache Kafka 的完整基准压测报告与生产运维手册。 | 大包打满硬件线速、小包/高分区吞吐达 Kafka 2–5x、P99/P99.9 尾延迟降低 5–10x、内存降 70%+；72h 混沌长稳测试零崩溃零丢数；覆盖率 ≥ 80%。 |

---

## 第三部分：主要技术风险与应对预案

| 风险项 | 影响等级 | 提前应对机制 |
| :--- | :---: | :--- |
| **Kafka 协议隐性语义差异**（例如错误码精确映射、客户端对空数组 vs Null 数组的不同处理、LZ4 非标 framing 校验） | 高 | M0 即引入官方 JSON Schema 代码生成 + 官方 Kafka 抓包黄金字节；M1 起每个里程碑都跑多语言真实客户端回归矩阵，绝不靠阅读文档臆测协议细节。 |
| **多副本边界条件丢数或脑裂** | 高 | M3 起同步建设确定性仿真测试（DST），把 Raft、ISR、Epoch 截断、ELR 全部做成纯确定性状态机，在模拟网络分区/断电环境中高强度压测验证。 |
| **跨平台与 Linux 极限 I/O 维护割裂** | 中 | 通过 `StorageIo` Trait 严格隔离平台差异：POSIX 路径全平台默认跑通测试，Linux `sendfile`/`io_uring` 作为可切换加速后端，在 Linux CI Runner 上跑全量回归。 |
| **单测覆盖率在网络/异步代码处掉队** | 中 | 坚持 Sans-I/O 逻辑与传输分离，业务状态机全部同步确定性单测；CI 从 M0 第一天起开启 `cargo-llvm-cov --fail-under-lines 80` 硬阻断，绝不欠测试债。 |
| **范围蔓延导致迟迟无法产出可用版本** | 高 | 严格按 M0 → M1 → M2 节奏交付，优先在 M1/M2 交付单机开箱即用的完整体验，再叠加 M3 集群与 M4 事务/安全，确保每一阶段都可实际运行与验收。 |
