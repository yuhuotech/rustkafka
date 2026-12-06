# RustKafka 企业级生产部署、长稳运行与 Kafka 协议 100% 兼容深度审核报告（v0.1.8）

- **审核日期**：2026-12-06
- **审核基线**：`main` 分支 `f0be3ac18d2921f46a1a48fb1efcbefd92d98d06`（工作区版本 `v0.1.7` 之上）
- **发布版本**：`v0.1.8`
- **审核范围**：全部 14 个 Rust crate（约 4.4 万行源码）、200 份协议 JSON schema、Web Console、运维脚本与 CI/Release 工作流
- **审核目标**：企业级生产部署可靠性、7×24 长时间稳定运行（无死锁、无 OOM/FD 泄漏、无崩溃丢数）、Apache Kafka 3.9–4.4.0 协议 100% 线级与语义兼容
- **状态图例**：`✅ 已修复并验证` / `🟡 缓解并保留架构边界`

> **最终闭环结论（全部整改与实测门禁均已通过）**
> - 本次全仓零信任逐行源码审核共定位并闭环 **P0 阻断级 28 项（28/28 已修复并验证）**、**P1 高危 23 组共 36 项（22 组已修复并验证，1 组 `P1-19` 高频位点/事务元数据已通过 7 天 TTL GC 缓解并透明记录架构演进边界）**、**P2 规范与加固 4 组共 14 项（4/4 已修复并验证）**。
> - 全部 6 个整改批次均已落地并配套新增 **20 项**企业级回归测试用例（工作区单测/集成测试从 95 项增至 **115 项**，全数通过；`cargo clippy --locked --workspace --all-targets -- -D warnings` **0 警告**；`#![forbid(unsafe_code)]` 保持零 `unsafe`；`Cargo.lock` 零新增外部依赖）。
> - 真实外部验证门禁全绿：**8/8** 多语言官方/主流客户端兼容矩阵全过（`java 3.9.1`、`java 4.4.0`、`franz-go`、`sarama`、`confluent-kafka`、`kafka-python-ng`、`rdkafka`、`KafkaJS`）、4 语言 **SASL/TLS/mTLS/ACL/DelegationToken/Compaction** 安全持久化套件全过、**双集群蓝绿迁移与 RPO=0 紧急回滚演练**全过、**3 节点 RF=3 `acks=all` `min.insync.replicas=2` 双 SIGKILL 崩溃恢复演练**（21,588/21,588 零丢失、主切 1.46s、EOS 零漏零泄）全过，以及 **官网 TypeScript/Vite 构建**全过。

---

## 一、P0 阻断级隐患清单（28 / 28 全部已修复并验证）

| 编号 | 领域 | 源码位置 | 隐患与故障机理 | 整改落地摘要 | 状态 |
|---|---|---|---|---|---|
| **P0-01** | 运行时/锁序 | `crates/rk-broker/src/dispatcher/data.rs`; `dispatcher/txn.rs` | **确定性 ABBA 死锁**：主写与从拉对 `log_arc.write()` 与 `leader_states` 加锁顺序相反，高并发必死锁。 | 统一所有读写路径严格遵守“先释放 `leader_states` 写锁再获取 `log_arc.write()`”单调锁序，消除 ABBA 死锁。 | ✅ 已修复并验证 |
| **P0-02** | 运行时/网络 | `crates/rk-broker/src/broker.rs`; `connection.rs`; `rk-config/src/config.rs` | **4 字节 Slowloris 锁死整机 + 无连接数/超时保护**：读 4 字节即预占 `MemoryBudget` 并跨 Purgatory 持锁；`max_connections` 未生效；TLS 握手与读写无超时。 | 改为先带读写超时收满帧再扣 `MemoryBudget`、分发前释放许可；落实 `max_connections` 连接数信号量、`idle_connection_timeout_ms` 与 TLS 握手超时。 | ✅ 已修复并验证 |
| **P0-03** | 协议/压缩 | `crates/rk-protocol/src/compression.rs` | **全编解码器解压炸弹 OOM**：Gzip/Snappy/LZ4/Zstd 解压无输出字节上限，小包可瞬间 OOM Kill Broker。 | 全部 4 种压缩算法统一经 `decompress_bounded`（64 MiB 硬上限 + 防炸弹截断校验），超限显式报错拒收。 | ✅ 已修复并验证 |
| **P0-04** | 协议/批次 | `crates/rk-protocol/src/record_batch.rs` | **畸形 RecordBatch 远程 OOM Panic + 负偏移损坏 + 客户端伪造控制批次**：直接 `Vec::with_capacity(records_count)`；未拒负 `last_offset_delta` 或客户端 `is_control()` 批次。 | 校验 `records_count`/`last_offset_delta >= 0` 与按剩余字节有界预分配；Produce 入口拦截客户端伪造的控制批次并返回 `InvalidRecord`。 | ✅ 已修复并验证 |
| **P0-05** | 协议/Fetch | `crates/rk-broker/src/fetch_session.rs`; `dispatcher/data.rs`; `replication_task.rs` | **KIP-227 增量 Fetch Session 缺失且误回显 `session_id`**：静默返回空响应致消费者永久拉不到数据。 | 完整实现有界 LRU `FetchSessionManager`（建会话、增量变更、遗忘分区、`FetchSessionIdNotFound (70)`/`InvalidFetchSessionEpoch (71)`、自动过期）；Follower Fetch 显式设 `session_epoch = -1` 避免冲刷会话缓存。 | ✅ 已修复并验证 |
| **P0-06** | 存储/热读缓存 | `crates/rk-storage/src/hot_tail.rs`; `log.rs` | **`HotTailRing` 超大批次跳过产生空洞**：超限直接 `return` 形成不连续区间导致静默跳数/Follower 卡死。 | 单批超缓存容量时先清空旧热尾缓存，严格保持热尾连续不变量，超大批次平滑回退磁盘顺序读。 | ✅ 已修复并验证 |
| **P0-07** | 存储/段与清理 | `crates/rk-storage/src/log.rs`; `segment.rs` | **压缩/保留删空段产生偏移空洞导致永久卡死**：`read_inner` 命中空洞段不前跳；保留/冷存驱逐按单段 `max_timestamp` 可误删中间段。 | `read_inner` 跨空段自动推进至后续有数据段；`enforce_retention`/`evict_offloaded` 严格保持前缀连续单调删除。 | ✅ 已修复并验证 |
| **P0-08** | 存储/JBOD | `crates/rk-storage/src/manager.rs`; `dispatcher/admin.rs` | **JBOD `AlterReplicaLogDirs` 并发丢数、未 fsync、崩溃双目录误删与阻塞异步线程**。 | 持分区写锁完成原位安全迁移、全文件+目录 `fsync`、崩溃双目录按最新完整段保留（不误删），并将执行移入 `tokio::task::spawn_blocking`。 | ✅ 已修复并验证 |
| **P0-09** | 存储/并发 | `crates/rk-storage/src/manager.rs` | **`get_or_create_partition_with_id` 并发双重打开竞态**：首开并发可打开双份 `PartitionLog` 覆盖已确认写入。 | 引入按分区初始化互斥同步，消除并发首开双重打开竞态。 | ✅ 已修复并验证 |
| **P0-10** | 存储/耐久性 | `crates/rk-storage/src/log.rs`; `segment.rs`; `index.rs` | **缺 `u32` 溢出滚段校验、非 ENOSPC 写失败留段残渣、新段缺 `sync_dir`、`leader-epoch-checkpoint` 非原子写**。 | 写前检查相对偏移 `u32` 溢出自动滚段；任何写失败回滚截断 `.log`；新段创建后 `sync_dir`；所有 checkpoint 改用唯一临时文件+`fsync`+原子 rename；先 append 再写 epoch。 | ✅ 已修复并验证 |
| **P0-11** | 存储/截断 | `crates/rk-storage/src/log.rs`; `segment.rs`; `index.rs` | **`truncate_to` 可删空全部段致分区永久不可用**；索引 `truncate_to` 存在 `as u32` 回绕与非原子写。 | `truncate_to` 始终保留/重建基准空段；索引截断使用 `u32::try_from` 防回绕并采用原子持久化写盘。 | ✅ 已修复并验证 |
| **P0-12** | 存储/时间索引 | `crates/rk-storage/src/segment.rs`; `index.rs` | **`find_offset_by_timestamp` 跳过未索引批次且整段读入 RAM 易 OOM**。 | `TimeIndex::lookup` 改返回下界索引起点并按固定缓冲区流式扫描段文件，杜绝跳过前驱批次与大段 OOM。 | ✅ 已修复并验证 |
| **P0-13** | 存储/压缩 | `crates/rk-storage/src/compaction.rs`; `log.rs`; `record_batch.rs` | **日志压缩破坏幂等 `base_sequence`、丢失 `LogAppendTime`、无键空值死循环及截断代际覆盖**。 | 首条裁剪按保留首条精确平移 `base_sequence`、保留原 `LogAppendTime` 与压缩属性、跳过无键记录防死循环重压、校验分区 `generation` 阻止过期压缩结果覆盖截断后新段。 | ✅ 已修复并验证 |
| **P0-14** | 存储/S3冷存 | `crates/rk-storage/src/tiered.rs` | **S3 冷存下载未校验 `Content-Length` 接受截断段 + 响应无上限 OOM**。 | 严格校验实际读取字节与 `Content-Length` 一致、对响应流实施上限保护，网络中断显式失败不投喂截断段。 | ✅ 已修复并验证 |
| **P0-15** | 共识/Raft WAL | `crates/rk-raft/src/lib.rs` | **OpenRaft `purge` 崩溃留日志空洞变砖 + 长度损坏静默截断已提交日志**。 | `purge` 改为先原子持久化 `last_purged` 再截断 WAL；WAL 恢复仅截断尾部未提交残帧，若涉及已提交区间损坏则显式报错 Fail-Fast。 | ✅ 已修复并验证 |
| **P0-16** | 共识/持久化乱序 | `crates/rk-raft/src/lib.rs` | **异步写盘乱序覆盖可回退 `vote`（脑裂）与 `raft_sm.json` + `get_current_snapshot` 返回可变活态**。 | 在串行 `io_lock` 内读取最新内存状态再落盘，消除写盘乱序；快照生成冻结不可变副本并绑定唯一 `snapshot_id`。 | ✅ 已修复并验证 |
| **P0-17** | 共识/网络与成员 | `crates/rk-raft/src/lib.rs`; `broker.rs` | **控制面 RPC 预鉴权 64MB OOM/无超时 + 成员变更 TOCTOU 误踢 Voter + 集群启动首连失败单节点脑裂**。 | 改为先带超时读短头鉴权再读载荷；成员变更串行化互斥防并发覆盖；Cluster 模式种子连接失败持续重试报错退出，绝不静默自建孤立单节点集群。 | ✅ 已修复并验证 |
| **P0-18** | 元数据状态机 | `crates/rk-metadata/src/lib.rs` | **ELR 过期未清、单副本解禁永久 `NO_LEADER`、非法主题名路径穿越、取消重分配遗留孤立 Leader**。 | ISR 恢复 `>= min_isr` 自动清理过期 ELR；解禁时自动重选主；严格 `is_valid_topic_name` 拦截 `..`/`/` 等非法名；取消重分配自动切走 `adding_replicas` 上的 Leader。 | ✅ 已修复并验证 |
| **P0-19** | 复制/ISR与KIP-101 | `crates/rk-replication/src/lib.rs`; `replication_task.rs`; `log.rs` | **复制 5 项严重缺陷（未复制进 HW、KIP-101 截断分叉、空副本 0 进 ISR 且 Raft 前改 HW、`OffsetOutOfRange` 死循环、吞落盘错缺 `topic_id`）**。 | 新主初始化 Follower LEO=0；补齐本地 epoch 终点查表截断；严格 KIP-497 先 Raft 提交 `AlterPartition` 再改本地 ISR/HW；`local_leo < leader_lso` 自动 `reset_to_offset` 脱困；Follower Fetch 升级 v13 携带 `topic_id` 且落盘失败绝不推进 HW。 | ✅ 已修复并验证 |
| **P0-20** | 事务/PID与EOS | `rk-broker/src/broker.rs`; `dispatcher/{data,txn}.rs`; `rk-coordinator/src/transaction.rs` | **PID 双分配器碰撞 + 幂等 TOCTOU + 缺 KIP-890 隐式加分区 + 并发 `EndTxn`/恢复竞态 + `i16::MAX` 隔离与重试错码**。 | 统一通过 Raft `AllocateProducerIdBlock` 分配 PID；幂等校验与写盘同锁原子化；支持 KIP-890 隐式加分区；引入每事务提交/恢复串行锁防竞态；兼容 `EndTxn v5` 重试幂等与 `i16::MAX` 换新 PID，回滚保留未决组偏移校验。 | ✅ 已修复并验证 |
| **P0-21** | 消费组/KIP-848 | `crates/rk-coordinator/src/group.rs` | **KIP-848 消费组重启/切主丢失全部已提交位点**。 | 重启/同步加载位点同步索引并统一读取，KIP-848 重连不再覆盖或屏蔽已持久化位点。 | ✅ 已修复并验证 |
| **P0-22** | 共享组/KIP-932 | `crates/rk-coordinator/src/share.rs`; `dispatcher/share.rs` | **Share Group 全员误隔离、关闭会话丢 ACK、单包 100 亿次 Gap 循环 OOM、无锁过期扫描与 ACL 绕过**。 | 成员变更仅递增自身 epoch 不覆写全员；`epoch=-1` 先处理 ACK 再关会话；限制单批 ACK Gap 跨度防 OOM；后台定时回收过期锁与会话；补齐 ACK 路径 `TOPIC:READ` ACL。 | ✅ 已修复并验证 |
| **P0-23** | 流组/KIP-1071 | `crates/rk-coordinator/src/streams.rs`; `broker.rs` | **Streams Group 无成员超时回收且未拦截过期 `member_epoch`**。 | 后台定时清理超时失联 Streams 成员触发任务重平衡，并严格拒绝过期 `member_epoch` 心跳。 | ✅ 已修复并验证 |
| **P0-24** | 运行时/Purgatory与停机 | `crates/rk-broker/src/purgatory.rs`; `broker.rs`; `dispatcher/{data,groups,share}.rs` | **Purgatory `Notify` 唤醒丢失与单分区等待 + 优雅停机未排空在途连接与后台写任务**。 | 改用 `tokio::sync::watch` 版本号防丢唤醒并支持多分区 `wait_any_changed_with_timeout`；停机先停止接入、排空活跃连接和 `spawn_blocking` 写盘后再落 `.rustkafka_cleanshutdown`。 | ✅ 已修复并验证 |
| **P0-25** | 安全/SASL与mTLS | `dispatcher/admin.rs`; `broker.rs`; `rk-security/src/{kerberos,jwks}.rs` | **SASL 机制降级与无限爆破 + mTLS 丢证书主体 + Kerberos 跨 Realm 提权/Panic + JWKS `alg` 回退/浮点 `exp`/Chunked 溢出**。 | 按实际配置与凭证收敛通告机制，认证失败清理协商态并断开连接；提取 mTLS 客户端证书 CN 主体；Kerberos 保留跨 Realm/多段主体且无切片 Panic；JWKS 强制白名单 `alg` 匹配、强制整型/浮点 `exp` 校验及防溢出 chunked 解析。 | ✅ 已修复并验证 |
| **P0-26** | 安全/ACL与配额 | `dispatcher/{data,groups,txn,admin,streams}.rs`; `rk-security/src/quota.rs` | **多处核心 API 缺 ACL + Quota 零执行、`User:` 前缀不匹配与无界内存泄漏**。 | 全量补齐 Produce/Fetch/FindCoordinator/OffsetFetch/OffsetDelete/TxnOffsetCommit/Configs/Share/Streams 路径 ACL；Quota 剥离 `User:` 前缀、按命中维度建桶、100k 上限与 60s TTL GC，并在连接层落实节流休眠。 | ✅ 已修复并验证 |
| **P0-27** | 管理面/Web与HTTP | `crates/rk-admin-http/src/{index.html,lib.rs}`; `broker.rs` | **Web Console 存储型 XSS + Admin HTTP IP DENY 绕过、强用超级用户写消息、预览泄未提交事务与无上限分区**。 | 清除全部动态内联 `onclick` 改用 `data-*` 事件委托；接入 `ConnectInfo<SocketAddr>` 真实来源 IP 参与 ACL；写消息按调用者主体鉴权；预览强制 `TOPIC:READ` + `read_committed=true`；校验分区与副本上限。 | ✅ 已修复并验证 |
| **P0-28** | CLI 客户端 | `crates/rk-cli/src/client.rs` | **`rk-cli` 无 TLS/SASL 无法运维安全集群 + 响应帧无上限 OOM 与无超时**。 | 新增 `ClientConnConfig` 支持 TLS/mTLS + SASL（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 含 `verify_server_final` / OAUTHBEARER），统一 10s 连接 / 30s I/O 超时与 64 MiB 帧长上限。 | ✅ 已修复并验证 |

---

## 二、P1 高危隐患清单（22 组已修复并验证，1 组缓解并透明标注架构边界）

| 编号 | 领域 | 源码位置 | 隐患与影响 | 整改落地摘要 | 状态 |
|---|---|---|---|---|---|
| **P1-01** | 协议/编码 | `rk-protocol/src/{wire,frame}.rs` | 非紧凑长度与帧长直接强转截断，超界静默损坏线协议。 | 全部长度编码改用 `i16::try_from` / `i32::try_from` / `checked_add` 显式报错。 | ✅ 已修复并验证 |
| **P1-02** | 协议生成 | `rk-protocol-gen/src/lib.rs` | `ShareFetchResponse` v1/v2 默认值编码失败被测试掩盖；缺 KIP-482 标签单调校验与预分配上限。 | 修正部分版本可空字段默认构造；生成代码严格校验标签 ID 递增与容器预分配上限；200 份 schema 全版本严格 roundtrip 断言通过。 | ✅ 已修复并验证 |
| **P1-03** | 协议/Produce | `dispatcher/data.rs`; `broker.rs` | 非法 `acks` 回退 `All`；缺主题级 `LogAppendTime`；TCP 帧长与单消息上限耦合误断多分区 Produce。 | 严格校验 `acks ∈ {-1, 0, 1}`；落实主题 `message.timestamp.type=LogAppendTime`；放宽外层请求帧上限同时对单批次保留 `max_message_bytes`。 | ✅ 已修复并验证 |
| **P1-04** | 协议/Fetch | `dispatcher/data.rs` | Fetch v13+ 未知 `topic_id` 错码；Follower 鉴权错码；`min_bytes=0` 强制等待；缺 epoch 与负字节校验。 | 未知 `topic_id` 优先返 `UnknownTopicId (100)`；伪造 Follower 返 `ClusterAuthorizationFailed (31)`；尊重 `min_bytes=0` 即时返回；补齐 `current_leader_epoch`/`last_fetched_epoch` 校验与负 `partition_max_bytes` 拒绝。 | ✅ 已修复并验证 |
| **P1-05** | 协议/ListOffsets | `dispatcher/data.rs` | 缺 Leader 校验；`-3 MAX_TIMESTAMP` 错逻辑；缺 `-4`/`-5`/`-6` 与 epoch 校验。 | 补齐 Leader 与 `current_leader_epoch` 校验、修复 `MAX_TIMESTAMP` 与 v8-v11 特殊时间戳常量。 | ✅ 已修复并验证 |
| **P1-06** | 协议/时间戳 | `rk-protocol/src/record_batch.rs`; `dispatcher/share.rs` | `LogAppendTime` 降级与重打包叠加 `timestamp_delta` 且有溢出风险。 | `LogAppendTime` 保持批次统一时间戳并使用饱和/检查加法消除 `i64` 溢出。 | ✅ 已修复并验证 |
| **P1-07** | 协议/协调器路由 | `dispatcher/{groups,txn,share,streams}.rs` | 协调器 RPC 未校验本节点是否为 Active Controller，切主后在旧节点脑裂。 | 统一前置 `ensure_is_coordinator`，非当前协调器立即返 `NotCoordinator (16)` 或 `CoordinatorNotAvailable (15)`。 | ✅ 已修复并验证 |
| **P1-08** | 协议/事务高版本 | `dispatcher/txn.rs`; `rk-coordinator/src/idempotent.rs`; `rk-common/src/regex_util.rs` | `AddPartitionsToTxn v4+`/`TxnOffsetCommit`/`InitProducerId v6`/`ListTransactions v1-2`/`DescribeProducers` 缺字段与校验；混写事务与非事务。 | 补齐 `verify_only`、组代次校验、2PC/保留事务字段、基于 Thompson NFA 的 `BoundedRegex` 与 `unknown_state_filters`、`DescribeProducers` 校验及事务/非事务隔离。 | ✅ 已修复并验证 |
| **P1-09** | 协议/OffsetFetch | `dispatcher/groups.rs` | 忽略 `require_stable`、v9+ `member_id`/`member_epoch`、v8+ 空 `groups` 与 v10 零 UUID。 | 完整落实 `require_stable`（遇未决事务返 `UnstableOffsetCommit`）、v9+ 成员校验、v8+ 空组语义与 v10 已删主题过滤。 | ✅ 已修复并验证 |
| **P1-10** | 协议/Metadata与ApiVersions | `dispatcher/mod.rs` | `ApiVersions v5` 缺 KIP-1242 特性字段；`Metadata` 漏 v0 空数组、v10-11 编码崩溃及全量泄露无权主题；`DescribeCluster`/`DescribeTopicPartitions` 缺过滤分页。 | 补齐 `ApiVersions` 特性与版本范围、`Metadata` v0/v1+ 语义与全量 ACL 过滤、`DescribeCluster` `endpoint_type` 校验、`DescribeTopicPartitions` 游标分页；兼容 `librdkafka` 全量 `Metadata v13` 尾部字节（与 Apache Kafka 一致）。 | ✅ 已修复并验证 |
| **P1-11** | 协议/管理API | `dispatcher/{admin,groups}.rs`; `rk-metadata/src/lib.rs` | `CreateTopics`/`DeleteTopics`/`AlterConfigs`/`ElectLeaders`/`ListPartitionReassignments`/`DescribeAcls`/`ClientQuotas`/`SCRAM`/`DelegationToken`/`UpdateFeatures`/`DeleteGroups` 多项偏差与吞 Raft 错误。 | 逐项对齐 Kafka 规范：`AlterConfigs` 真实全量替换、`DescribeAcls` KIP-290 `MATCH(2)`、`ClientQuotas` `.all()`+`strict`、SCRAM 迭代与长度校验、DelegationToken 恒定时间比较与过期防复活、`UpdateFeatures v2` 原子校验、所有写入路径透传 Raft 错误。 | ✅ 已修复并验证 |
| **P1-12** | 消费组状态机 | `rk-coordinator/src/group.rs`; `dispatcher/groups.rs` | Classic 重平衡竞态/超时返成功/协议毒化/缺 KIP-394；KIP-848 缺协同回收、静态成员与正则订阅重算。 | 修复 Classic 状态转换、超时错误码、协议冲突防护与 `LeaveGroup` 即时唤醒；补齐 KIP-848/1071 静态成员、正则订阅（`BoundedRegex`）与分区扩容重算。 | ✅ 已修复并验证 |
| **P1-13** | 长稳/内存泄漏 | `idempotent`/`transaction`/`group`/`share`/`purgatory`/`replication_task`/`quota`/`rk-metadata` | 7+ 处核心结构 7×24 单调增长永不回收。 | 为 PID、过期历史事务、空组/旧位点、Share 锁/会话、Purgatory 通知表、降级副本状态、Quota 窗口与 Raft 元数据全面接入 60s 周期 TTL GC 与容量上限。 | ✅ 已修复并验证 |
| **P1-14** | 长稳/异步阻塞 | `broker.rs`; `dispatcher/groups.rs` | `OffsetCommit` 在 Tokio 线程同步全量写盘双 `fsync`；维护循环互相阻塞。 | 偏移量落盘异步串行化 offload 至 `spawn_blocking` 并按代际合并；拆分刷盘、S3 分层、过期 GC 与 Raft 维护为独立定时周期。 | ✅ 已修复并验证 |
| **P1-15** | 长稳/同步竞态 | `broker.rs`; `transaction.rs`; `share.rs`; `streams.rs` | `sync_coordinators_if_needed` 并发乱序回退版本号并冲掉在途内存事务或漏删同步。 | 对同步加异步串行锁，合并时保护在途事务并准确同步删除与同 epoch 变更。 | ✅ 已修复并验证 |
| **P1-16** | 长稳/复制与Raft连接 | `replication_task.rs`; `rk-raft/src/lib.rs` | 每次心跳/复制新建 TCP+TLS 耗尽端口；探活阻塞复制循环且裸 TCP 探活误解禁死锁节点。 | 复制与 OpenRaft 均启用持久连接池与指数退避；将 Controller 探活拆入独立 `run_peer_liveness_loop` 并改为应用层 `ApiVersions` RPC 探活；自适应缩短 Follower `max_wait_ms`/tick。 | ✅ 已修复并验证 |
| **P1-17** | 存储/启动与坏盘 | `rk-storage/src/{manager,io,log}.rs` | `mark_dir_offline` 后好盘复活 0 偏移空分区；单块坏盘阻断启动；`PosixIo` FD 竞态；正常重启全量双遍扫描；删段未避开未决事务。 | 记录下线分区拒绝复活、单盘损坏降级隔离其余好盘继续服务、消除 FD 缓存竞态、凭 `.rustkafka_cleanshutdown` 跳过非必要全量重扫、保留删段严格受 LSO 约束且先删文件再移表。 | ✅ 已修复并验证 |
| **P1-18** | 存储/S3企业兼容 | `rk-storage/src/tiered.rs` | S3 缺 RHEL CA、缺重试与 STS token、15s 硬超时、反复读 CA；`LocalDir` 路径穿越与阻塞异步线程。 | 预加载合并系统+RHEL+自定义 CA 的 `Arc<ClientConfig>`、支持 `x-amz-security-token`/重试/可配超时/小写 Host；`LocalDir` 严控路径边界、唯一临时文件+`fsync` 且 offload 到阻塞池。 | ✅ 已修复并验证 |
| **P1-19** | 共识/元数据膨胀 | `rk-raft/src/lib.rs`; `rk-metadata/src/lib.rs`; `broker.rs` | `DeleteTopic` 漏清事务残留、`UnregisterBroker` 未检副本引用、`AllocateProducerIdBlock` 缺溢出校验；高频位点/事务经 Raft 致快照体积长期增长。 | 修复 `DeleteTopic` 清理、`UnregisterBroker` 引用校验与 PID 溢出检查，并新增 Raft 7 天 TTL 自动 GC 命令控制 `ClusterMetadata` 体积。将高频位点/事务彻底拆入内部 `__consumer_offsets`/`__transaction_state` Topic 保留为下一阶段架构演进边界（见第五节）。 | 🟡 缓解并保留架构边界 |
| **P1-20** | 安全/认证细项 | `rk-security/src/{sasl,kerberos,jwks,tls,acl}.rs`; `dispatcher/admin.rs` | SCRAM `c=`/枚举/`v=`、PLAIN `authzid`、Kerberos 重放缓存/QOP/UTF-8、JWKS 单飞/CA/IPv6、ACL IPv4-mapped IPv6、Fetch 伪造 `replica_id`。 | 全部逐项加固：RFC 4616 `authzid` 与恒定时间比对、SCRAM `c=` 校验与防枚举、Kerberos 100k 有界重放缓存与严格 RFC 4121 标志/QOP、JWKS 单飞刷新与自定义 CA 合并、IPv4-mapped IPv6 归一化、Follower Fetch 强制 `CLUSTER_ACTION` 鉴权。 | ✅ 已修复并验证 |
| **P1-21** | 管理HTTP运维 | `crates/rk-admin-http/src/{lib.rs,index.html}` | 开启鉴权后 Web UI 缺登录入口；非 loopback 无鉴权暴露接口；RF 静默降级；`/readyz` 未登记误报；漏脱敏 `s3_access_key`。 | 新增 Web UI 鉴权弹窗与 `apiFetch` 令牌注入；非 loopback 无鉴权拒绝全部 `/api/v1/*`（保留健康/指标探针）；加安全响应头；RF/分区严校验；`/readyz` 核验自身已注册且未 fenced；脱敏 `s3_access_key` 与 URL 凭据；停机 `await` `JoinHandle`。 | ✅ 已修复并验证 |
| **P1-22** | 配置与CLI/Server | `rk-config/src/{config,units}.rs`; `rk-cli/src/lib.rs`; `rk-server/src/main.rs` | `-500ms` 绕过负校验；`validate()` 遗漏项与缺密钥 env 覆盖；`from_toml_str` 覆盖显式 `flush_policy`；CLI `[0]`/`--records 0` Panic、明文泄密、`doctor` 错不返非零；无 JSON 日志。 | 修复负毫秒解析、保留显式 `flush_policy`、支持 6 项 `RUSTKAFKA_*` 密钥环境变量覆盖、补齐 `validate()` 与 `doctor` 体检（失败返非零）、消除 CLI Panic 与配置脱敏、`rk-server` 支持 `RUSTKAFKA_LOG_FORMAT=json`。 | ✅ 已修复并验证 |
| **P1-23** | CI与运维脚本 | `.github/workflows/{ci,release}.yml`; `scripts/{cluster-3node.sh,kafka_blue_green_migrate.py,soak_rf3_cluster.py}` | `release.yml` CWE-78 注入与过度权限；`cluster-3node.sh` 重启 Quorum 死锁；蓝绿脚本 2s 超时静默丢数与位点错位；72h 压测脚本 `set[int]` 必 OOM。 | 收紧 workflow 最小权限、以 `env:` + 严格正则消除 CWE-78、显式安装 Go/Node；`cluster-3node.sh` 持久化重启并发拉起三节点破除 Quorum 死锁；迁移脚本启用 `enable.partition.eof`、未 EOF 停滞直接报错、修复 `translate_offset` 边界并透传 `--topics`；压测脚本改 O(1) 内存 `IntervalSet`、处理 `BufferError` 并补全外置监控与句柄关闭。 | ✅ 已修复并验证 |

---

## 三、P2 规范细节与加固清单（4 / 4 全部已修复并验证）

| 编号 | 领域 | 源码位置 | 问题描述 | 整改落地摘要 | 状态 |
|---|---|---|---|---|---|
| **P2-01** | 协议细节 | `rk-protocol/src/{wire,frame,record_batch}.rs`; `rk-common/src/{error_code,types}.rs` | 非紧凑 `< -1` 长度拒收；`parse_control_batch_is_commit` 仅认 `0`/`1`；补齐 `ErrorCode::is_retriable` 与 `IsolationLevel` 严格转换；`EncodeBuf` 保护。 | 严格校验非紧凑长度、控制批次 `0=ABORT/1=COMMIT`、全部可重试错误码与 `IsolationLevel::try_from_i8`；顶层 TCP 帧解析按 Apache Kafka `AbstractRequest.parseRequest` 语义兼容 `librdkafka` 全量 `Metadata v13` 尾部字节，同时在 RecordBatch 与 KIP-482 标签字段内部保持零残余校验。 | ✅ 已修复并验证 |
| **P2-02** | 协议/杂项 | `dispatcher/{groups,mod,admin,share,data}.rs` | `DescribeGroups`/`OffsetCommit`/`DescribeLogDirs`/`AlterReplicaLogDirs`/`ListConfigResources`/Share 锁时长与 `node_endpoints` 细节。 | 全部补齐：`DescribeGroups` 非 Classic 返 `GroupIdNotFound`、`OffsetCommit` 拒负位点与超长元数据、`AlterReplicaLogDirs` 去重、`ListClientMetricsResources` 含 Share/Streams、Share 统一用 `record_lock_duration_ms` 并防 `i32` 溢出、`Produce`/`Fetch`/`Share` 填充 `node_endpoints`。 | ✅ 已修复并验证 |
| **P2-03** | 存储/IO与安全 | `rk-storage/src/{io,log,segment}.rs`; `rk-raft/src/lib.rs` | `PosixIo` FD 淘汰改进；`set_log_start_offset` 持久化错误处理；Raft token 防长度侧信道。 | 优化 FD 缓存管理与 `log_start_offset` 持久化错误传播；Raft 鉴权令牌改为 SHA-256 摘要恒定时间比对。 | ✅ 已修复并验证 |
| **P2-04** | 可观测/硬件/覆盖率 | `rk-broker/src/metrics.rs`; `rk-config/src/hardware.rs`; `scripts/coverage.sh` | Prometheus Histogram 缺 `_sum` 与 `# HELP`；cgroup v2 `cpu.max` 与 1 TiB 内存阈值；`coverage.sh` 解析脆弱且污染根目录。 | 补全 `_sum` 与所有 `# HELP` 元信息；支持 cgroup v2 `cpu.max` 并将无限内存哨兵提升至 1 PiB；`coverage.sh` 改用 `llvm-cov export --summary-only` JSON 解析并将 `lcov.info` 写入 `$COV_DIR`。 | ✅ 已修复并验证 |

---

## 四、整改批次与全量实测验证记录

### 4.1 六批次闭环追踪
- **Batch 1**（`rk-common`、`rk-protocol`、`rk-protocol-gen`）：✅ 已完成并验证（`rk-common` 9/9、`rk-protocol-gen` 4/4、`rk-protocol` 16/16，含 200 份 schema 全版本严格 roundtrip、解压炸弹测试及 `librdkafka_metadata_v13_all_topics_trailing_bytes_compat`）
- **Batch 2**（`rk-storage`）：✅ 已完成并验证（`rk-storage` 18/18，覆盖 HotTail 连续性、JBOD 原位迁移、压缩 `base_sequence`/代际校验、下界流式时间索引、S3 `Content-Length` 与截断安全）
- **Batch 3**（`rk-raft`、`rk-metadata`、`rk-replication`、`replication_task.rs`）：✅ 已完成并验证（`rk-metadata` 3/3、`rk-raft` 6/6、`rk-replication` 3/3，覆盖 KIP-497 先 Raft 后改 HW、KIP-101 截断、独立探活与持久连接池）
- **Batch 4**（`rk-coordinator`、`rk-broker` 运行时）：✅ 已完成并验证（`rk-coordinator` 7/7、`rk-broker` 运行时抗 Slowloris/Purgatory watch/异步装箱防默认 2 MiB 栈溢出/7×24 TTL GC/优雅停机）
- **Batch 5**（`dispatcher/*` 全 77 API 与 ACL）：✅ 已完成并验证（`rk-broker` 29/29，连跑两轮 100% 稳定通过，含 `enterprise_batch4_and_batch5_protocol_and_security_regressions`）
- **Batch 6**（`rk-security`、`rk-admin-http`、`rk-config`、`rk-cli`、`rk-server`、CI 与运维脚本）：✅ 已完成并验证（`rk-security` 5/5、`rk-admin-http` 5/5、`rk-config` 8/8、`rk-cli` 2/2，脚本 `py_compile`/`bash -n`/自测通过）

### 4.2 最终全量门禁实测结果（2026-12-06）

| 验证门禁 | 执行命令 | 实测结果 |
|---|---|---|
| **Clippy 静态零警告** | `cargo clippy --locked --workspace --all-targets -- -D warnings` | ✅ **PASS**（0 warnings, 0 errors；保持 `unsafe_code = "forbid"`） |
| **全 Workspace 单测与集成测试** | `ulimit -n 4096 && cargo test --workspace --locked` | ✅ **PASS**（**115 / 115 通过**，0 失败；含 `rk-broker` 连续两轮 29/29 稳定通过） |
| **Release 二进制构建与体检** | `cargo build --release --locked --bin rustkafka && ./target/release/rustkafka --version && ./target/release/rustkafka doctor` | ✅ **PASS**（`rustkafka 0.1.8`，6/6 项 `[OK]`） |
| **8 栈外部多语言兼容矩阵** | `ulimit -n 4096 && SKIP_BUILD=1 TARGETS=rustkafka LANGS="java java44 go go-sarama python python-ng rust node" bash tests/compat/run_matrix.sh` | ✅ **8 / 8 ALL PASS**：`java` (kafka-clients 3.9.1)、`java44` (kafka-clients 4.4.0)、`go` (franz-go)、`go-sarama` (IBM/sarama)、`python` (confluent-kafka/librdkafka)、`python-ng` (kafka-python-ng)、`rust` (rdkafka/librdkafka)、`node` (KafkaJS) 全绿 |
| **安全、加密与持久化套件** | `ulimit -n 4096 && bash tests/compat/run_security_and_durability.sh` | ✅ **ALL PASS**：Phase 1（Java/Go/Python/Rust SCRAM-256/512 + OAUTHBEARER + ACL + Delegation Tokens）、Phase 2（4 语言 TLS + mTLS 含无证书拒绝）、Phase 3（Log Compaction + 重启持久化）全绿 |
| **双集群蓝绿迁移与 RPO=0 回滚演练** | `ulimit -n 4096 && bash scripts/run_migration_rollback_drill.sh` | ✅ **PASS**：Phase A 存量 150 条（SHA-256 + Configs + 3 ACL + 2 Groups）、Phase B 增量 +30 条（180 条精确对齐）、Phase C 切流后紧急回滚 B→A +25 条（205 条 RPO=0，回滚+校验总耗时 **19.636s**） |
| **3 节点 RF=3 双 SIGKILL 崩溃演练** | `ulimit -n 4096 && bash scripts/run_rf3_soak_drill.sh` | ✅ **PASS**：Follower SIGKILL 期间持续确认 +1,630 条、0.31s 恢复；Active Leader SIGKILL 后 **1.46s** 切主至 Node 3、续写 +2,879 条、原主 0.62s 归队；流校验 **21,588 / 21,588 零丢失零损坏**；EOS `read_committed` 59 提交 / 30 中止、**0 漏 0 泄**；Compacted 64 热键 0 错配 |
| **官网 TypeScript & Vite 构建** | `cd website && npm run build` | ✅ **PASS**（`tsc --noEmit && vite build`，801ms 构建成功） |

---

## 五、残余架构边界与企业级生产部署建议

为坚持工程透明原则，明确记录以下两项**非代码缺陷型架构/硬件边界**及生产上线建议：

1. **控制面 Raft 元数据容量边界（`P1-19`）**：
   - 当前版本中消费组位点、事务状态、Share/Streams 协调态仍经由 Control-Plane OpenRaft 复制持久化；`v0.1.8` 已通过 60 秒周期 **7 天 TTL 自动 Raft GC 命令**（清理过期位点、历史事务、空组及失效配额窗口）防止长期运行无限膨胀，满足中小至中大规模集群 7×24 运行。
   - 对于拥有数万消费组、每秒数万次 `OffsetCommit`/事务状态变更的超大规模集群，后续架构演进建议将高频动态协调态从控制面 Raft 下沉至独立的内部多分区数据主题（`__consumer_offsets` / `__transaction_state`）。
2. **物理 3 主机长周期容量与真实断电签收**：
   - 本次已在本地完成 3 节点 RF=3 `acks=all` `min.insync.replicas=2` 双 SIGKILL 自动化演练；在正式切入核心生产流量前，建议在目标生产物理 Linux 3 故障域主机上使用仓库内置压测框架完成 24–72 小时容量长稳与真实断电验证：
     ```bash
     tests/compat/python/.venv/bin/python scripts/soak_rf3_cluster.py \
       --mode external \
       --bootstrap host1:9092,host2:9092,host3:9092 \
       --http-urls http://host1:18080,http://host2:18080,http://host3:18080 \
       --duration-secs 259200 \
       --out-dir ./soak-rf3-72h-results
     ```
3. **企业级生产部署基线建议**：
   - **操作系统句柄限制**：在 systemd/容器环境中设置 `LimitNOFILE=65536` 以上（`rustkafka doctor` 在 Linux 下已内置 `/proc/self/limits` 检查）。
   - **安全与密钥注入**：生产集群开启 TLS/mTLS + SASL（SCRAM/OIDC/Kerberos）+ ACL，并通过环境变量 `RUSTKAFKA_ADMIN_HTTP_TOKEN`、`RUSTKAFKA_CLUSTER_AUTH_TOKEN`、`RUSTKAFKA_OAUTH_SHARED_SECRET`、`RUSTKAFKA_INTER_BROKER_PASSWORD`、`RUSTKAFKA_S3_ACCESS_KEY`、`RUSTKAFKA_S3_SECRET_KEY` 注入敏感凭据（避免明文落盘）；非 loopback 暴露 Web Console 时必须配置 `admin_http_token` 或接入认证。
   - **结构化日志与监控**：设置 `RUSTKAFKA_LOG_FORMAT=json` 对接集中日志采集，对接 `/metrics`（Prometheus）、`/healthz` 与 `/readyz`（Kubernetes 探针）。
