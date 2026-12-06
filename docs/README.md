# RustKafka 设计与架构文档总览

> **文档状态**：已确认（按**完整功能一次性交付**模式执行，5 项核心决策已拍板）  
> **目标语言与工具链**：Rust（Edition 2024，最低支持 `rustc 1.90+`，已验证当前开发环境 `rustc 1.99.1`）  
> **正式项目名称**：`RustKafka`（可执行文件 `rustkafka`，Crate 前缀 `rk-*`，开源协议 `Apache-2.0`）

---

## 1. 项目定位与核心目标

RustKafka 是一个使用 Rust 从零重写、**单一静态二进制**的分布式事件流平台，目标是成为 Apache Kafka 的**无缝原地替代品（Drop-in Replacement）**：

1. **协议级无缝兼容**：现有 Java（`kafka-clients`）、C/C++/Python/Node（`librdkafka`）、Go（`franz-go` / `sarama`）、Rust（`rdkafka`）客户端及 `kcat`、`kafka-topics.sh`、Kafka UI 等生态工具无需改业务代码即可直连。
2. **极简运维与开箱即用**：彻底移除 JVM 与 ZooKeeper 依赖；无配置文件即可一键启动单机模式；集群模式自动发现、自动选主、自动参数调优，冷启动 < 100ms。
3. **企业级稳定性与性能**：零 GC 停顿，低尾延迟、低内存占用、强背压保护、数据零丢失（`acks=all` + `min.insync.replicas` + Epoch Fencing）。
4. **可验证的工程质量**：全仓库单元测试行覆盖率硬门禁 **≥ 80%**（核心协议、存储与共识模块 ≥ 85%），结合官方客户端协议兼容矩阵、确定性故障仿真测试（DST）与 Fuzzing。

---

## 2. 需求前置校准：关键前提与现实边界（请重点确认）

在进入架构细化前，有两项原始目标存在物理或工程边界，必须先明确务实口径，避免项目后期目标失真或陷入无底洞：

### 2.1 关于“单机吞吐量达到 Kafka 的 10 倍以上”

* **客观物理事实**：在现代服务器（10GbE/25GbE 网卡 + NVMe SSD）上，Apache Kafka 借助 Linux `sendfile()` 零拷贝与 OS Page Cache，在大批量顺序读写场景（如 1MB Batch）下**已经可以逼近网卡或磁盘硬件带宽上限**。软件层不可能在 10GbE 网卡上跑出 100Gbps 吞吐，因此“**全场景单机吞吐 10 倍于 Kafka**”受限于物理硬件上限，是不可能成立的。
* **Rust 重写的真实优势区间（主推量化目标）**：

| 性能维度 | Apache Kafka（JVM）现状 | RustKafka 架构目标 | 提升来源 |
| :--- | :--- | :--- | :--- |
| **P99 / P99.9 尾延迟** | 15–150ms（受 GC STW 波动） | **降低 5–10 倍**（稳定 < 2–5ms） | 无 GC 停顿、确定性内存管理、热尾内存环直读 |
| **小消息 / 高连接 / 高分区吞吐** | 锁竞争与对象分配瓶颈明显 | **提升 2–5 倍**（极限小包无批处理可达 5–10 倍） | 分区单写者无锁、零拷贝切片解析、SIMD CRC32C |
| **大批量顺序读写吞吐** | 接近硬件带宽上限 | **达到 Kafka 1.2–2.0 倍并打满硬件线速** | `sendfile` + `pwritev`/`io_uring` + RecordBatch 直通 |
| **同吞吐下资源消耗** | 堆内存 4–16GB + 高 CPU | **内存降低 70%+，CPU 降低 40–60%** | 无对象头与序列化拷贝，极低空载内存（< 30MB） |
| **冷启动与故障恢复** | 10–30 秒 | **< 100ms（单机） / 秒级切主（集群）** | 原生二进制 + 增量元数据快照 |

> **主推结论**：将性能北极星修正为 **“大包打满硬件线速、小包/高分区吞吐 2–5 倍、P99/P99.9 尾延迟降低 5–10 倍、资源成本减半”**，所有指标通过同硬件对比基准测试（OpenMessaging Benchmark / `kafka-producer-perf-test`）公开验证。

### 2.2 关于“100% 兼容 Kafka 协议”

* **客观工程事实**：Apache Kafka 从 0.8 到 4.0 累计演化出 70+ 个 API Key、超过 600 个消息版本组合（含大量已废弃的 0.8/0.9 旧协议）。纯手工编写所有版本的序列化代码既低效又极易出错。
* **唯一主推方案**：
  1. **Schema 驱动自动代码生成**：直接解析 Apache Kafka 官方仓库的协议 JSON 描述文件（`clients/src/main/resources/common/message/*.json`），通过自研构建期代码生成器 `rk-protocol-gen` 生成全版本强类型 Rust 编解码器，从源头确保**字节级 100% 协议一致**。
  2. **语义分阶段对齐（对齐 Kafka 3.7–4.0 主流协议矩阵）**：
     * **阶段一（核心可用）**：覆盖 95% 生产流量所需的 Produce / Fetch / Metadata / ApiVersions / Consumer Group（Classic） / Offset / Topic Admin。
     * **阶段二（企业完备）**：Idempotent Producer / Transactions（EOS 精确一次）/ ACL / SASL（PLAIN, SCRAM, OAUTHBEARER）/ 动态配置 / Quotas。
     * **阶段三（全量对齐）**：KIP-848 新版服务端驱动 Consumer Group Rebalance、Delegation Token、Broker/LogDirs 运维全套 API，达成主流官方客户端 100% 兼容。
  3. **弃用历史包袱声明**：写路径默认采用 RecordBatch v2（Kafka 0.11+，已普及 9 年），对 v0/v1 旧消息格式按需只做只读兼容/转换，不拖累热路径性能。

---

## 3. 核心架构决策摘要（ADR）

| ADR 编号 | 决策主题 | 唯一主推方案 | 放弃的备选方案及原因 |
| :--- | :--- | :--- | :--- |
| **ADR-01** | 异步运行时与并发模型 | **Tokio 多核运行时 + Partition-Owned 单写者分片模型 + 可插拔 I/O 后端**（POSIX + Linux `sendfile`/`io_uring`） | 放弃纯 `glommio`/`monoio` Thread-per-Core：无法原生支持 macOS 开发（`glommio` 仅限 Linux），且与 `rustls`/`openraft`/可观测性生态割裂，开发与测试成本过高。 |
| **ADR-02** | 集群共识与复制架构 | **类 KRaft 双平面架构：控制面 Raft Quorum + 数据面 Epoch-Fenced ISR 复制** | 放弃每分区独立 Raft（Multi-Raft）：Kafka 客户端与运维工具深度绑定 ISR、`leader_epoch`、`min.insync.replicas` 语义；且万级分区下 Multi-Raft 心跳与选主开销远高于 KRaft+ISR。 |
| **ADR-03** | 单机与集群统一性 | **单机默认运行内置单节点控制面 Raft（数据面零额外开销）** | 放弃单机与集群两套独立元数据实现：单节点控制面 Raft 仅处理元数据变更，不介入消息读写热路径，冷启动 < 50ms，且支持未来无痛扩容为 3/5 节点集群。 |
| **ADR-04** | 磁盘消息格式 | **原生 Kafka RecordBatch v2 帧直接落盘** | 放弃自创内部消息格式：自创格式会导致每次 `Fetch` 都必须解压/重编码，丧失 Linux `sendfile()` 零拷贝能力，吞吐直接腰斩。 |
| **ADR-05** | 协议实现方式 | **基于 Kafka 官方 JSON Schema 代码生成（`rk-protocol-gen`）** | 放弃手写 70+ API 编解码器：手写极易在 Flexible Versions / Compact String / Tagged Fields 细节上出现兼容性 Bug。 |
| **ADR-06** | 配置与开箱体验 | **零配置启动 + 硬件自适应调优 + 极简 TOML 覆盖 + 内置 Web UI/CLI** | 放弃照搬 Kafka 200+ 个 `server.properties` 必填项：学习与运维成本极高，违背“傻瓜式、一键启动”要求。 |

---

## 4. 文档导航

| 文档 | 内容摘要 |
| :--- | :--- |
| [architecture.md](architecture.md) | 系统分层架构、请求全链路数据流、Partition-Owned 并发模型、背压与内存预算管理、Workspace Crate 划分 |
| [protocol-and-storage.md](protocol-and-storage.md) | Kafka 协议代码生成架构、全量 API 分阶段兼容矩阵、消费组/事务状态机、Segment 存储引擎、零拷贝与硬件性能分析 |
| [cluster-ops-and-dx.md](cluster-ops-and-dx.md) | 单机/嵌入式/集群三种模式、零配置与自动调优机制、CLI 与内置 Web UI、Controller Raft + ISR/ELR 高可用、安全与监控 |
| [testing-and-roadmap.md](testing-and-roadmap.md) | ≥80% 单测行覆盖率 CI 门禁、多语言官方客户端兼容性测试矩阵、确定性故障仿真（DST）、Fuzzing 与 M0–M5 开发路线图 |
| [testing-report.md](testing-report.md) | L1–L4 实测验证报告：84.60% 行覆盖率、49/49 跨版本多协议栈兼容矩阵、安全与 3 节点混沌故障转移实测及已知边界清单 |
| [enterprise-audit-report-v0.1.8.md](enterprise-audit-report-v0.1.8.md) | `v0.1.8` 企业级生产部署、7×24 长稳运行与 Kafka 3.9–4.4.0 协议全量零信任审核与整改闭环报告 |
| [engineering-refactor-v0.1.9.md](engineering-refactor-v0.1.9.md) | `v0.1.9` 全仓软件工程微重构报告：14 个 Crate 模块化拆分、依赖治理、测试金字塔重构、缺陷修复清单与工程规范落地 |

---

## 5. 已确认决策记录

以下 5 项核心决策已评审通过，并明确按**全模块完整交付（非分期停留在 MVP）**执行：

1. **性能目标口径**：采用“大包打满硬件线速、小包/高分区吞吐 2–5 倍、P99/P99.9 尾延迟降低 5–10 倍、内存降低 70%+”。
2. **协议兼容基线**：以 **Apache Kafka 3.9/4.0 官方协议 JSON Schema** 为单一真相来源，通过 `rk-protocol-gen` 生成全量协议编解码并完整落地核心与企业级 API。
3. **项目名称与协议**：正式命名 `rustkafka`（Crate 前缀 `rk-*`），采用 `Apache-2.0` 许可证。
4. **控制面 Raft 实现**：基于 `openraft` 封装在独立 `rk-raft` 模块内，保留未来可替换抽象边界。
5. **交付范围**：端到端完整实现所有架构模块（协议引擎、存储与压缩、单机/嵌入/集群模式、Raft + ISR/ELR、Classic & KIP-848 消费组、幂等与事务 EOS、TLS/SASL/ACL/Quotas、内置 CLI/Web 控制台与 Prometheus 指标），并通过全量测试与 **≥ 80% 单测行覆盖率**门禁验收。
