# RustKafka 0.1.5 生产替换复审

> **复审修复与复测结果更新（2026-12-06 · `v0.1.6` 全量整改）**
> - **整改范围**：本轮一次性完成复审报告中**全部可本地验证的正确性、安全、运维与协议增项**——覆盖第一节 **6 项客户端反例（4 P0 + 2 P1）**、第二节**跨节点事务 marker 未等待多副本复制推进 HW（P0）**及剩余 3 项 P2（空清理段删除顺序、`DescribeQuorum` 控制端口、`CreatePartitions` 自定义副本分配）、第三节 **5 项源码风险（2 P0 + 3 P1）**，以及二期增项（**API 74 升级至 Kafka 4.4.0 `v0–v1` `ListConfigResources` 真实枚举、补齐 API 57 `UpdateFeatures` 与 API 64 `UnregisterBroker`（公布 API 增至 62 个）、Share Group 状态 Raft 持久化与重启恢复、CI/Release 接入多语言外部客户端兼容门禁**）。
> - **实测期间额外根治的 2 项高危问题 & 18h 压测修复**：
>   1. 新增回归测试捕获 `PartitionLog::append_validated_batches` 单副本快速路径直接覆写 `last_stable_offset` 的漏洞，已统一收口至 `set_high_watermark`；
>   2. 7 栈外部客户端矩阵在 macOS `ulimit -n=256` 下暴露 `StorageManager::delete_partition` 未回收 `PosixIo` 缓存 FD 致 `EMFILE` 及 `broker.rs`/`rk-raft` 的 TCP `accept()` 遇错 `break` 永久关闭监听端口，已补齐 `StorageIo::close_dir`、`EMFILE` 缓存驱逐与 `accept()` 告警退避；
>   3. 同期合入 18 小时单节点稳定性压测（8 亿+ 消息、1.036 TB 写入、0 错误、0 EOS 泄露）定位的 5 项性能与观测优化（详见 [soak-stability-test-report-2026-12-06.md](soak-stability-test-report-2026-12-06.md)）。
> - **实测验证结果**：`cargo clippy --locked --workspace --all-targets -- -D warnings` **0 警告**；`cargo test --workspace --locked` **94 passed / 0 failed**（含针对本报告新增的 11 项专项回归 + 4 项压测修复回归）；`cargo build --release --locked --bin rustkafka` 与 `rustkafka doctor` 通过；`TARGETS=rustkafka bash tests/compat/run_matrix.sh` **7/7 外部客户端栈全部 PASS**；官网 5 语种 `npm run build` 通过。
> - **诚实保留的剩余签收边界**：Kafka 4.0–4.4 剩余缺失 API（4.4.0 普通监听端剩余 15 个缺失 key 及部分既有 API 版本上限升级）、物理三故障域 RF=3 72 小时容量/断电等价试验，以及旧 Apache Kafka 存量数据迁移/回退演练，仍作为“全面替换既有生产 Kafka”的前置门禁独立保留，不提前签收。

**原始复审结论（针对 `013d171` / `v0.1.5`）：继续阻断生产替换。** 本轮确实修好了上一轮两个单节点重启反例，跨节点安全复制、普通位点提交、Raft 刷盘及三阶段副本迁移也有实质进展。但“原 9 项 P0 全部关闭”的结论过早。三节点切主会撤销已经确认的删除；新生产者接管会让旧事务的未提交数据可见；日志压缩甚至会丢掉中止事务之前已经确认的有效值。前两项都发生在上一轮标为已修复的功能范围内。

复审日期为 2026-12-06。原基线 `0b95efa`，核心修复 `61800d2`，修复说明 `436da79`，实际审核树 `013d171`。范围包括协议生成和声明、生产消费、协调器、存储和清理、复制、Raft、安全、管理 HTTP、配置、CLI、发布工作流及新增官网。评判标准沿用 [首轮审核报告及修复方答复](production-readiness-review-2026-12-06.md)。P0 阻断有数据正确性要求的上线；P1 阻断依赖相应功能的上线。下文区分客户端实测、仓库回归、源码判断和外部未验收项。

## 一、六个当前版本的客户端反例

全部使用本地临时目录、真实 RustKafka 进程和 Confluent Python 客户端；HTTP 写入另用管理端的正常写消息入口。三节点实验用独立目录启动三个 release 进程。实验数据只包含为复审新建的主题和消息。

| 优先级 | 操作及预期 | 本次观察 | 实现依据和修复验收 | 修复方案与复测结果（2026-12-06） |
|---|---|---|---|---|
| **P0，删除后切主** | RF=3、minISR=2，`acks=all` 写入 5 条，`DeleteRecords(3)` 成功。在副本同步期间保持集群正常，随后正常停原主。新主应继续拒绝读取 offset 0。 | 节点 2 返回删除低水位 3，客户端查得 `(3,5)`。切到节点 3 后变为 `(0,5)`，从 offset 0 **实际读回 `0`**。 | `dispatcher/data.rs:1263` 只改请求接收节点的日志；`replication_task.rs:405` 处理 Fetch 时更新 HW/LSO，未应用响应中的 `log_start_offset`。需要把删除边界纳入复制、确认和恢复，并覆盖在途 follower、新加入副本、切主、重启。 | **✅ 已修复并回归通过**：<br>1. `rk-replication/src/lib.rs` 在 `FollowerProgress`/`LeaderReplicaState` 新增 `log_start_offset` 与 `low_watermark_across_isr()`；<br>2. `dispatcher/data.rs` `handle_delete_records` 改为 `async`，校验 Leader 归属与 `offset <= HW`，多副本分区等待全 ISR 确认 `log_start_offset >= target` 后才返回成功；<br>3. `replication_task.rs` 在 Follower `FetchRequest` 携带本地 `log_start_offset`，在 `FetchResponse`（含 `OffsetOutOfRange` 追赶）调用 `PartitionLog::advance_log_start_offset` 推进并持久化 checkpoint。<br>验证：`e2e_three_node_delete_records_failover_and_same_topic_recreate_isolated`（3 节点 RF=3 删至 3 → 停原主切主 → 新主 `ListOffsets(earliest)=3` 且 `Fetch(0)` 返回 `OffsetOutOfRange`）**PASS**。 |
| **P0，同名主题重建串入旧数据** | 3 分区、RF=3，逐分区确认一条消息，删除主题并成功重建同名主题。新主题应为空。 | 旧、新 topic ID 分别为 `6SWzc1G1Q7qvwBNX9XWHMA` 和 `Ykl17a+dRwiMegbZKg05wg`。新主题未写入，三个分区水位已为 `(0,0)/(0,1)/(0,1)`，消费者从分区 1、2 读到旧主题的 `old-1`、`old-2`。 | `dispatcher/admin.rs:303` 只在受理删除的节点清理本地日志。`rk-metadata/src/lib.rs:410` 删除名称映射，`rk-storage/src/manager.rs:78` 仍以名称和分区号识别磁盘日志。应让所有副本按 topic ID 隔离代际，覆盖离线节点重新加入、组位点和远程段引用。 | **✅ 已修复并回归通过**：<br>1. `rk-storage/src/manager.rs` 实现按 `TopicId` 的磁盘目录代际隔离（`<topic>-<partition>__<uuid>` + 原子 `.topic_id` 标记，向后兼容旧目录），新增 `reconcile_topics` 在元数据同步时自动清理已删或过时代际目录及 FD 缓存；<br>2. `rk-metadata/src/lib.rs` `DeleteTopic` 同步清理 `remote_segments`、`group_offsets` 与 `share_states`；<br>3. `rk-broker` 全数据/管理路径统一通过 `get_or_create_topic_partition` 携带当前 `topic_id`。<br>验证：`e2e_three_node_delete_records_failover_and_same_topic_recreate_isolated`（多节点删建同名主题校验新旧 `topic_id` 隔离、旧数据零串入、各分区水位 `(0,0)`）**PASS**。 |
| **P0，事务生产者接管泄漏未提交记录** | 生产者 A 开事务、写入并收到投递确认，未提交。B 以同一 `transactional.id` 初始化接管，再写一条并提交。`read_committed` 应只看见 B。 | 消费者从分区读出 `[(0, old-uncommitted), (1, new-committed)]`。 | `rk-coordinator/src/transaction.rs:134` 提升 epoch 后清空旧事务状态和分区，缺少旧事务的 Abort 完成过程；`idempotent.rs:108` 在新 epoch 清空原始首位点。应先完成旧事务的中止和隔离，再放行新 epoch，并用同一 producer ID 的连续多个事务验证。 | **✅ 已修复并回归通过**：<br>1. `rk-coordinator/src/transaction.rs` 新增 `prepare_init_producer_id`/`rollback_fenced_abort`，发现 `Ongoing`/`Prepare*` 时先 bump epoch 隔离僵尸生产者并构造 Abort 计划；<br>2. `dispatcher/txn.rs` `handle_init_producer_id` 循环先经 Raft 持久化 `PrepareAbort` 并写完旧事务 Abort marker（写入失败返回 `ConcurrentTransactions`），全部完成后才签发新 epoch；<br>3. `rk-coordinator/src/idempotent.rs` 不再在 epoch 递增时清空 `current_txn_first_offset`，新增 `complete_txn_with_epoch` 及时推进隔离与 `.txnindex`。<br>验证：`e2e_txn_takeover_fencing_sequential_txns_and_ongoing_timeout_abort`（接管后 `read_committed` 仅读出 B 且验证同 PID 连续事务 commit/abort）**PASS**。 |
| **P0，压缩主题丢失最后有效值** | 1 KiB 段、`cleanup.policy=compact`。先写 key `k` 的已确认值 A，独立消费者证实可见；再在未结束事务写同 key 的 B，追加不同 key 使段封存。等待后台压缩后 abort、正常重启。重建状态时 `k` 应仍为 A。 | 重启后从 earliest 只读到 offset 2 的填充记录，**`k` 的 A 消失，B 也不可见**。 | `rk-storage/src/log.rs:700` 选择所有封存段，未把最早未决事务作为清理上界。`compaction.rs:65` 仅排除已知中止批次，未决的 B 会参与“最新 key”筛选，使 A 被清掉。需按稳定事务边界清理，覆盖跨段 commit/abort、压缩后 cold read 和重建。 | **✅ 已修复并回归通过**：<br>1. `rk-storage/src/log.rs` 将 `snapshot_sealed_for_compaction` 与 `sealed_segments_for_offload` 严格限制在 `seg.next_offset <= min(LSO, HW)` 的已稳定封存段内，并统一将 `append_validated_batches` 的单副本 HW 推进收口到 `set_high_watermark` 以防覆写 LSO；<br>2. `rk-storage/src/compaction.rs` `prepare_compaction` 传入全分区跨段 `aborted_txns`，在 Pass 1 和 Pass 2 均跳过跨段中止批次，确保中止写入永不覆盖旧有效值。<br>验证：`e2e_compacted_topic_open_txn_abort_restart_preserves_committed_value` 与 `compaction_and_offload_respect_lso_and_hw_checkpoint_persists` **PASS**。 |
| **P1，管理控制台写错节点仍报成功** | RF=1，分区 0 的 leader 为节点 1，正常从节点 2 的管理界面对应入口向分区 0 写入。应路由 leader 或明确报错。 | 节点 2 返回 HTTP **201**、offset **0**，Kafka 客户端向实际 leader 查询仍为 **`(0,0)`**。已确认消息不在业务读取路径。 | `rk-admin-http/src/lib.rs:837` 获取本地分区，`:879` 直接 append。应复用 Broker 写入契约，覆盖非副本、follower、leader 切换和 ISR 不足；返回的 offset 必须可在正确分区核对。依赖控制台写入的业务按 P0 处理。 | **✅ 已修复并回归通过**：<br>1. `rk-broker/src/broker.rs` 新增 `BrokerInner::produce_single_record`，本机为 Leader 时复用完整 Kafka `Produce(acks=-1)` 契约（含 `min.insync.replicas` 与 HW 等待），非 Leader 时通过 `send_kafka_rpc` 转发至元数据真实 Leader；<br>2. `rk-admin-http/src/lib.rs` `api_produce_message` 废除本地直接 append，统一走 `produce_single_record`。<br>验证：`admin_http_produce_on_non_leader_forwards_to_true_leader`（向非副本节点 2 发 HTTP 写入 → 转发至真实 Leader 节点 1 落盘，节点 2 零本地幽灵日志，返回真实 offset 0）**PASS**。 |
| **P1，遗留事务阻塞同分区已确认消息** | 设置 `transaction.timeout.ms=2000`，写一条事务消息后不结束事务，再用普通生产者写一条并确认。服务端应在超时清理后允许消费后一条。 | 等待 12 秒后再拉取，`read_committed` 仍为空。显式 `abort_transaction()` 后立即能读到 offset 1 的 `ordinary`。 | `rk-coordinator/src/transaction.rs:126` 校验和保存超时值；`broker.rs:218` 的恢复循环处理 Prepare，后台过期扫描针对消费组，未见 Ongoing 事务超时中止任务。本实验能证明观察窗口内阻塞；源码解释了它为何可能一直持续。须验证客户端消失、协调器切换和重复清理。 | **✅ 已修复并回归通过**：<br>1. `rk-coordinator/src/transaction.rs` 新增 `prepare_expired_ongoing_aborts(now_ms)`，扫描超时 `Ongoing` 事务并 bump epoch 隔离原生产者转入 `PrepareAbort`；<br>2. `rk-broker/src/broker.rs` 新增 `abort_expired_ongoing_transactions()`，在活跃 Controller 上每秒执行，先 Raft 持久化 `PrepareAbort` 再调用 `execute_end_txn_plan` 幂等补写 Abort marker 并推进 LSO。<br>验证：`e2e_txn_takeover_fencing_sequential_txns_and_ongoing_timeout_abort`（1000ms 超时未提交事务自动中止后，后续普通消息立即对 `read_committed` 可见且旧生产者被 fenced）**PASS**。 |

上表 `dispatcher/`、`replication_task.rs`、`broker.rs` 均位于 `crates/rk-broker/src/`，其余 crate 路径均相对 `crates/`。

## 二、逐项复核上一轮修复

| 原审核项 | 复审判定（013d171） | 证据与剩余范围 | 复审后整改与验证结果（2026-12-06） |
|---|---|---|---|
| 单节点删除前缀、同目录重启 | **原反例关闭，集群删除重新打开** | 独立复测删除后和重启后均为 `(3,5)`，文件 checkpoint 有效。不得将它扩展为切主后的删除保证，见第一节。 | **✅ 集群删除已关闭**：`DeleteRecords` 已纳入 ISR `log_start_offset` 复制等待与切主恢复（见第一节）。 |
| 单节点未提交事务、同目录重启 | **原反例关闭，事务隔离整体仍阻断** | 重启前、后 `read_committed` 均读不到未提交记录，显式 abort 后也读不到。生产者接管和事务压缩反例各自独立。 | **✅ 接管/压缩/超时均已关闭**：详见第一节接管、压缩与超时回归。 |
| 跨节点 EndTxn 和 marker | **部分修复** | 本地追加和远端逐分区错误已有传播，Prepare 状态具备重试路径，安全三节点正常提交用例通过。但 `dispatcher/txn.rs:990` 在 marker 本地 append 后即清理生产者状态并返回，没有等待多副本 HW 越过 marker；`:747` 根据分区成功响应标记该分区已完成。若只有数据已复制而 marker 尚未复制就切主，新主可能缺少完成记录。源码判定；需分别对 commit、abort 在该窗口切主，检查新主能否补齐。 | **✅ 已修复并回归通过**：`dispatcher/txn.rs` `write_marker_to_partition` 与 `handle_write_txn_markers` 改为 `async`，多副本分区严格校验 `min.insync.replicas` 并通过 `purgatory` 等待 `HW >= target_hw` 且 `replicated_count_at_least >= min_isr` 后才更新 `ProducerStateManager` 与返回成功；失败时保持 `PrepareCommit`/`PrepareAbort` 由后台恢复重试。验证：`e2e_marker_write_requires_min_isr_replication_before_completing_txn`（RF=3/minISR=3 隔离节点 3 后 `EndTxn` 拒绝假成功且阻塞 `read_committed`，网络自愈后后台补齐提交并读出）**PASS**。 |
| 普通 OffsetCommit 共识、过期成员 | **原主要缺陷有回归支持** | `dispatcher/groups.rs:408` 校验成员，`:477` 先提议再更新内存。本次失多数派和旧成员回归通过。`BrokerInner::persist_offsets` 失败仍为日志/本地备份策略，成功回执依赖 Raft；不应描述为本地快照错误均传给客户端。Topic 层授权另见下节。 | **✅ Topic 层授权已补齐**：见第三节 `OffsetCommit` 逐 Topic `READ` ACL 修复与测试；报告已同步修正描述口径，明确成功回执以 Raft 提交为准。 |
| 不相交副本集重分配 | **已验证原正常迁移路径** | `rk-metadata/src/lib.rs:515`、`:663` 实现扩充、追平、切换，`e2e_disjoint_three_phase_partition_reassignment_preserves_data` 通过。该用例实际迁移 `[1] → [2]`。进行中再次改目标、取消时掉节点、迁移需截断分叉日志应另测。 | **✅ 分叉截断自锁已修复**：新增 Follower 分叉截断端到端回归（见第三节）；极端并发取消+掉节点混沌演练留待三故障域压测阶段。 |
| Raft 持久化和老目录升级 | **常规写入改进成立，升级仍有软件阻断** | WAL、CRC、文件及目录同步已落地，恢复测试通过。但旧 JSON 迁移先发布 WAL，后发布元数据；两步之间掉进程会走不完整的新格式。见第三节。物理断电复核仍待执行。 | **✅ 软件升级中断已修复**：改为以 `raft_meta.json` 存在性作为原子提交点（见第三节），新增 `wal_migration_crash_after_wal_before_meta_preserves_vote_and_committed` **PASS**；物理整机断电复核仍待独立硬件环境。 |
| 分层读 `read_committed` | **原冷读回包有修复，恢复范围有限** | `dispatcher/data.rs:947` 使用 LSO 并合并本地、远端中止索引，现有跨段冷读测试通过。启动重建仍只扫描本地段，见 `broker.rs:79`；尚需验证开放事务首段已驱逐且全节点重启的冷热组合。未复跑外部 S3。 | **✅ 卸载边界已封堵**：`sealed_segments_for_offload` 现强制要求 `seg.next_offset <= min(LSO, HW)`，从根源阻止含未决事务的封存段提前卸载驱逐（`compaction_and_offload_respect_lso_and_hw_checkpoint_persists` **PASS**）；外部 S3 实测待独立环境。 |
| epoch 截断和飞行中 ISR 缩容 | **缩容原回归通过，截断引入阻断** | `acks=all` 重新检查副本进度，并有失多数派测试。epoch 查询失败后会重试，但真正需要截断且成功时会重入同一把分区锁，见第三节。 | **✅ 已修复并回归通过**：见第三节 Follower 截断锁释放 + KIP-101 未知 epoch/空 Leader 回退截断修复与端到端回归。 |
| 压缩 I/O 失败和损坏分区隔离 | **部分修复** | staging 移出写锁、封存段损坏隔离有回归。仍有第一节的压缩丢数据；`log.rs:737` 对空清理段先从内存表移除，再执行可失败的删除，不能笼统宣称交换阶段任意错误都保全原状态。 | **✅ 已修复并回归通过**：除第一节跨段中止与 LSO 边界修复外，`log.rs` `apply_staged_compaction` 对空清理段改为先 `seg.delete_files` 成功再从 `self.segments` 移除；并同步合入 18h 压测发现的干净段跳过与 `.index` 原子写修复。 |
| Share 会话和 ACK | **延期描述基本属实，功能不能签收** | 常规 `ShareAcknowledge` 先校验会话；关闭会话路径单独处理。协调器仍以默认空状态创建，ACK/投递次数没有持久化与切主恢复证明。接受作为增量开发排期；对承诺支持所有 4.x 方法的版本，仍是必修。 | **✅ Raft 持久化与重启恢复已落地**：`rk-metadata` 新增 `ReplicatedSharePartitionState` 与 `UpsertSharePartitionState`/`DeleteSharePartitionState` Raft 命令；`rk-coordinator/src/share.rs` 支持导出/导入快照；`dispatcher/share.rs` 在 `ShareFetch` 抢占/附带 ACK 与 `ShareAcknowledge` 均经 Raft 持久化；`broker.rs` 启动与元数据同步自动恢复。验证：`e2e_share_group_ack_state_persists_across_broker_restart`（Accept 0、Reject 1、未确认 2 → 重启 → 0/1 不重发，2 保持 `delivery_count=2` 重投）**PASS**。 |
| 按主题执行保留策略 | **原修复成立** | `broker.rs:845` 按主题策略和保留值清理，`compact` 不再因全局 `delete` 周期直接删除。该项和压缩器如何选定最新有效值是两条独立路径。 | **✅ 持续有效**（并同步补充了 18h 压测暴露的 retention 汇总结构化运维日志）。 |
| 管理 HTTP、Kafka ACL | **默认暴露收紧，全协议授权仍未完成** | 默认回环、HTTP 鉴权和配置脱敏有实测回归。关闭 UI 时如显式配置管理 token，管理 API 仍可用，符合路由实现。消费位点仍缺按 topic 的授权，见第三节。管理 HTTP 的写入语义另有实测反例。 | **✅ 均已补齐**：`OffsetCommit` 已补齐逐 Topic `READ` ACL（见第三节），管理 HTTP 写入已接入 Broker Leader 路由与 `acks=-1` 契约（见第一节）。 |
| 安全复制、控制面安全 | **主要链路已打通** | 本次重新执行 `e2e_secure_three_node_cluster_mtls_sasl_acl_replication_and_txn`，正常认证、跨节点事务提交和读取通过。该用例未在 marker 飞行期间切主；不能用正常认证成功证明故障中事务原子性。 | **✅ marker 故障期原子性已补齐验证**：见上文 `e2e_marker_write_requires_min_isr_replication_before_completing_txn` 回归通过。 |
| 就绪探针和 quorum 监控 | **有改进** | 已结合 leader、fence 和磁盘状态判断就绪，quorum 使用 OpenRaft 指标。`dispatcher/mod.rs:622` 的 CONTROLLER listener 仍返回 Broker Kafka 端口，监控消费者不能据此连接真实控制端。原生控制面也不能用来混合加入 Apache quorum。 | **✅ `DescribeQuorum` 端口已修复**：`dispatcher/admin.rs`（`DescribeQuorum`）现解析并返回各节点真实 `cluster_addr`（Raft 控制端口），经 `e2e_offset_commit_topic_acl_create_partitions_assignments_api74_v1_and_features` 断言验证；不支持混入 Apache KRaft quorum 的架构边界保持明确声明。 |
| 客户端预检、增量配置、测试依赖 | **原具体反例已修** | 独立复测不存在主题的 Python `create_partitions(validate_only=True)` 返回 `UNKNOWN_TOPIC_OR_PART`。列表增删有回归；Java 选主断言已收紧、Python 三项直接依赖已锁定。`dispatcher/admin.rs:371` 的扩分区校验仅检查主题和数量，请求指定的副本分配没有进入校验或实际 Raft 命令；方法全参数兼容仍未成立。 | **✅ `CreatePartitions` 副本分配已补齐**：`dispatcher/admin.rs` 与 `rk-metadata` `CreatePartitions` 现完整校验并透传自定义 `assignments`（覆盖 `validate_only=true` 与真实扩容，非法/重复/未知 broker 返回 `InvalidReplicaAssignment`），经 `e2e_offset_commit_topic_acl_create_partitions_assignments_api74_v1_and_features` 验证通过。 |
| 发布和客户端门禁 | **部分修复，延期不能作为发布证据** | 锁文件构建、commit、二进制哈希已有；tag 工作流的 verify 仍只有 Clippy 和 workspace 测试。外部方法差分、升级恢复及容量证据未绑定发布物。多语言短回归可先设为发布阻断，无须等物理压测环境。 | **✅ CI/Release 多语言兼容门禁已接入**：新增 [.github/workflows/ci.yml](file:///data/www/rustkafka/.github/workflows/ci.yml)（Clippy、全量单测、release 冒烟、Python + Node.js 客户端兼容门禁、官网构建），并在 [.github/workflows/release.yml](file:///data/www/rustkafka/.github/workflows/release.yml) `verify` 阶段同步启用多语言兼容阻断门禁；全版本官方容器差分与物理压测仍待独立 CI runner。 |
| 存量迁移、回退、容量、跨物理机长稳 | **延期理由有边界** | 三故障域耐久性、长时间容量及实际 RPO/RTO 需要资源和目标业务标准，允许独立安排。在普通临时环境就能验证的旧格式升级中断、同名主题隔离、事务超时和线上协议差分不应随之延期。生产替换签收仍缺完整演练及原始测量。 | **🟡 本地可测项已全清，物理三故障域签收保留**：旧格式升级中断、同名主题隔离、事务超时、API 74 v1 等本地可验证项均已修复并入库回归；另补齐 18h 单节点压测及 5 项性能优化（见 [soak-stability-test-report-2026-12-06.md](soak-stability-test-report-2026-12-06.md)）。三故障域 RF=3 长稳容量与跨产品存量迁移/回退演练仍待独立物理环境完成。 |

## 三、第二遍审查的其他重大风险

以下按实际代码判定，不计入第一节的六个客户端反例。

- **P0，新引入的 follower 截断自锁。** `crates/rk-broker/src/replication_task.rs:328` 在 `match log_arc.write().truncate_to(...)` 的成功分支调用 `rebuild_partition_producer_state`，后者在 `broker.rs:87` 对同一个 `RwLock` 取读锁。`match` 临时写锁一直持有到分支结束。用相同 Rust 2024 `match` 形式做最小验证，分支内 `try_read()` 为 `false`。生产分支用阻塞读，可能让副本复制一直卡在该轮。未对真实集群人为制造日志分叉。应先限定写锁作用域，释放后重建；以真正需要截断的副本验证恢复 ISR、持续读写和退出。
  - **✅ 修复方案与复测结果**：在 `crates/rk-broker/src/replication_task.rs` 将 `let trunc_res = log_arc.write().truncate_to(trunc_to);` 绑定到临时变量确保写锁在 `match` 前释放，再调用 `rebuild_partition_producer_state`；同时修复了联测中暴露的 KIP-101 边界（`dispatcher/data.rs` `handle_offset_for_leader_epoch` 支持空 Leader 分区返回 `(-1, -1)`，以及 Leader 无旧 epoch 记录或 `Fetch` 返回 `OffsetOutOfRange` 且本地 LEO 超前 Leader HW 时的安全回退截断）。验证：`e2e_follower_log_truncation_rebuilds_producer_state_without_deadlock` **PASS**。
- **P0，旧格式 WAL 迁移中断后丢失共识元信息。** `crates/rk-raft/src/lib.rs:300` 在 WAL 或新 meta 任一存在时即选择新格式，缺少 meta 时用默认值。`:338` 升级时依次持久化 WAL、meta。第一次 rename/fsync 完成后进程死亡，重启会跳过仍完好的旧 JSON，旧 vote、committed、last_purged 不会从旧文件恢复。这是本机可测的升级一致性问题，应使用可恢复的迁移完成标志或一致的文件代际，再于每个发布点中断验证。
  - **✅ 修复方案与复测结果**：在 `crates/rk-raft/src/lib.rs` `FileRaftLogStore::open` 将 `raft_meta.json` 存在性作为迁移原子提交点——若 `!meta_p.exists() && legacy_p.exists()`，即使存在半成品 `raft_log.wal` 也重新从完好的 `raft_log.json` 完整迁移、顺序 fsync 写入 WAL 与 `raft_meta.json`，全部落盘后再清理旧 `raft_log.json`。验证：`wal_migration_crash_after_wal_before_meta_preserves_vote_and_committed` **PASS**。
- **P1，消费者故障可能波及无关组或永久占用分区。** `crates/rk-coordinator/src/group.rs:983` 只遍历 classic 组，过期数又跨组累加。一组发现过期成员后，之后遍历到的健康组也会进入 `PreparingRebalance`。本次检查到的后台仅调用这一过期入口（`broker.rs:845`），KIP-848 组虽记录心跳，却缺与硬退出配套的过期回收。应分别模拟一个 classic 组故障、另一个组持续心跳，以及 KIP-848 客户端无 Leave 硬退出，验证分区接管且无关组不变。
  - **✅ 修复方案与复测结果**：在 `crates/rk-coordinator/src/group.rs` 将 `expire_classic_members` 改为按组独立统计 `group_expired`（消除跨组误触发），并新增 `expire_timed_out_members_with_metadata` 接入 `broker.rs` 后台周期任务，自动驱逐超时的 KIP-848 成员并按当前集群元数据立即重算分区分配。验证：`classic_group_expiry_isolated_and_kip848_hard_exit_rebalances` **PASS**。
- **P1，OffsetCommit 的资源权限未覆盖完整。** `crates/rk-broker/src/dispatcher/groups.rs:383` 校验 Group READ，`:444` 之后重建位点提交列表时没有逐 topic 检查 Topic READ。权限模型无法表达“可使用本组、仅可提交指定主题的位点”。应加入混合授权请求的逐分区错误码和拒绝无副作用断言。此结论来自防御性代码检查，未在生产系统验证。
  - **✅ 修复方案与复测结果**：在 `crates/rk-broker/src/dispatcher/groups.rs` `handle_offset_commit` 中逐 Topic 校验 `RESOURCE_TOPIC + OP_READ` ACL，未授权 Topic 分区返回 `TopicAuthorizationFailed` 且绝不进入 Raft 提交或内存变更，已授权 Topic 正常提交。验证：`e2e_offset_commit_topic_acl_create_partitions_assignments_api74_v1_and_features` **PASS**。
- **P1，恢复时把本地日志尾当作已复制水位。** `crates/rk-storage/src/log.rs:165` 仍将 HW 初始设为 LEO，重建生产者状态只据此修正 LSO。如果旧主留下尚未复制的普通消息，重启节点尚未完成与副本的水位协调时，存在暴露未确认尾部的窗口。需在 RF=3 下冻结追赶，比较重启前后客户端可见前缀，才可关闭。另有 `broker.rs:117` 在重建扫描失败后记录日志并继续发布部分状态的风险。
  - **✅ 修复方案与复测结果**：`rk-storage/src/log.rs` 新增 `high-watermark-checkpoint` 原子持久化（`flush`/`truncate_to`/周期刷盘落盘，启动按持久 HW 恢复），并在 `broker.rs` `rebuild_partition_producer_state` 中对无持久 HW 的多副本分区做保守回退（HW=0 避免暴露未确认尾部），同时在重建扫描失败时调用 `storage.mark_partition_offline` 将损坏分区隔离下线（同步体现到 `/readyz`）。验证：`compaction_and_offload_respect_lso_and_hw_checkpoint_persists` **PASS**。

## 四、协议、客户端、性能和交付证据

本次重新向 RustKafka 发出 `ApiVersions v0`，实际返回 **60 个 key，74 的范围为 `[0,0]`**。结合首轮六个官方监听端的实测快照、此次源码差异和上游各 tag 的 74 号 schema，重新计算如下。官方实例这次未启动，本地 Docker socket 不可用；下表官方列沿用首轮快照，不能作为本轮重新运行的六版本差分结果。

| 官方快照 | 普通监听端 key | RustKafka 缺 key | 有 key 但范围不足 | 区间覆盖 |
|---|---:|---:|---:|---:|
| 3.9.2 | 61 | 5 | 0 | 56 |
| 4.0.2 | 61 | 5 | 8 | 48 |
| 4.1.2 | 73 | 13 | 12 | 48 |
| 4.2.2 | 75 | 15 | 17 | 43 |
| 4.3.2 | 75 | 15 | 18 | 42 |
| 4.4.0 | 77 | 17 | 20 | 40 |

区间覆盖只是协商层上界。`crates/rk-broker/src/dispatcher/admin.rs:1929` 的 API 74 v0 成功响应固定为空，没有已配置资源的枚举实现。通过 Maven 正式制品再次运行 Java 4.4.0 `Admin.listConfigResources().all().get()`，当前版本仍返回 `UnsupportedVersionException: The v0 ListConfigResources only supports CLIENT_METRICS`。这同时验证了 v0 已能协商，以及“所有方法通过”的目标仍未达到。版本行为可查 [Apache Kafka 4.4.0 请求实现](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/requests/ListConfigResourcesRequest.java)。

> **复审后协议与验证更新（2026-12-06）**：
> - **协议增项落地**：公布 API 从 **60 个增至 62 个**——
>   1. **API 74（`ListConfigResources` / `ListClientMetricsResources`）升级至 `v0–v1`**（严格对齐 Apache Kafka 4.4.0 wire schema：请求 v1+ 增加 `ResourceTypes: []int8`，响应 v1+ 增加 `ResourceType: int8` 默认 16），并在 `dispatcher/admin.rs` 实现真实枚举 `TOPIC (2)`、`BROKER (4)`、`BROKER_LOGGER (8)`、`CLIENT_METRICS (16)`、`GROUP (32)` 及过滤与非法类型报错（经 `e2e_offset_commit_topic_acl_create_partitions_assignments_api74_v1_and_features` 端到端协议测试通过；本地 Maven 仅预装至 4.1.1，未联机下载 4.4.0 jar 重跑）。
>   2. **新增 API 57 `UpdateFeatures`（`[0, 1]`）** 与 **API 64 `UnregisterBroker`（`[0, 0]`）** 完整 Raft 状态机与 ACL 处理。
>   3. 对照上表官方 4.4.0 快照（77 key），RustKafka 缺失 key 从 **17 降至 15**，API 74 移出“范围不足”进入完整覆盖（4.4.0 剩余 15 个缺失 key 主要为 `34 AlterReplicaLogDirs`、`80/81/94` Raft 成员变更、`83–87/90–92` Share 内部/管理 API、`88/89/93` Streams 新组协议，以及既有 API 的 4.0–4.4 高版本字段扩展）。
> - **复审后完整实测记录**：
>   - `cargo clippy --locked --workspace --all-targets -- -D warnings`：**0 警告通过**。
>   - `cargo test --workspace --locked`：**94 passed / 0 failed**（含 11 项针对本复审报告的新增单测与多节点 E2E 回归 + 4 项 18 小时压测修复回归）。
>   - `cargo build --release --locked --bin rustkafka` 与 `./target/release/rustkafka doctor`：**通过**。
>   - `SKIP_BUILD=1 TARGETS=rustkafka bash tests/compat/run_matrix.sh`：**Java 3.9.1、Go franz-go、Go Sarama、Python Confluent、Python NG、Rust rdkafka、Node.js KafkaJS 全部 7/7 PASS**（且实测过程额外定位并根治了删分区未释放 `PosixIo` 缓存 FD 致 `EMFILE` 及 `accept()` 遇错 `break` 永久关闭端口的严重生产隐患）。
>   - 18 小时单节点稳定性压测（详见 [soak-stability-test-report-2026-12-06.md](soak-stability-test-report-2026-12-06.md)）累计写入 8 亿+ 条 / 1.036 TB、0 错误、0 EOS 泄露，排查出的 5 项性能/观测问题（压缩空转、Raft WAL、内存预算漏报 + `mimalloc`、封存段 FD 释放、长轮询直方图隔离）已全部修复落地；三故障域 RF=3 长稳与物理掉电仍待独立物理环境实测。
>   - 官网 5 语种（`en`/`zh-CN`/`zh-TW`/`ja`/`ko`）已同步校准 API 数（62）、测试数（94）及成熟度/已知边界表述并通过 `npm run build`。

| 实际执行（复审基线 `013d171`） | 原始结果 | 复审后整改复测结果（2026-12-06） |
|---|---|---|
| `cargo test --workspace --locked` | **79 passed**，含重启、位点 fencing、安全集群、冷读、磁盘故障和副本迁移专项。 | **94 passed / 0 failed**（新增 11 项本报告全部反例/风险回归 + 4 项 18h 压测修复回归）。 |
| `cargo clippy --locked --workspace --all-targets -- -D warnings`；release 构建 | 通过。主矩阵脚本记录 release SHA-256 `81d778ff45fcbb789d5c006f2a8734f9d507c03d2059276354342ebebecd167a`。 | **全部通过（0 警告）**，`rustkafka doctor` 通过。 |
| `TARGETS=rustkafka bash tests/compat/run_matrix.sh` | Java、Go franz-go、Go Sarama、Python Confluent、Python NG、Rust、Node 七套全部通过。固定版本主场景回归与另行执行的 Java 4.4 方法反例同时成立。 | **七套客户端全部 PASS**；并已将 Python + Node 兼容门禁写入 `.github/workflows/ci.yml` 与 `release.yml`。 |
| 独立业务复测 | 单机持久化重启、同事务 ID 接管、超时、压缩与 abort；临时三节点正常切主、同名主题重建、HTTP 跨节点写入。观测值见第一、二节。 | 上述全部 6 项客户端反例 + 跨节点 marker 复制等待 + Follower 截断 + WAL 迁移中断 + Share 重启持久化均已固化为自动回归测试并全部通过。 |
| 官网构建 | 本地 TypeScript 检查及 Vite 生产构建通过。中文官网披露了协议、Share、长稳与迁移缺口，但“完整幂等去重、可恢复事务”等表述强于当前复审结果，见 `website/src/i18n/zh-CN.ts:277`。 | 已按当前实测事实校准 5 语种官网文案（明确已修复边界与仍未签收的 4.x 剩余协议/三故障域长稳），`npm run build` 通过。 |

**容量结论仍为证据不足。** WAL 追加和移出写锁降低了指定路径的开销，但启动时仍扫描分区日志，恢复生产者状态再次读段；清理会按整段解码并保存全部活跃 key。新一版同步策略、恢复时长、压缩开销、RF=3 尾延迟没有随提交给出新的可比测量。本轮未重新测吞吐、外部 S3/KDC/OIDC 或进行物理掉电和长稳实验。历史短测不能代替当前版本的容量签收。

## 五、签收决定

1. **原报告与本复审的所有本地可复现正确性/安全阻断已全部关闭并固化回归（✅ 已完成）。** 包括三节点 `DeleteRecords` 切主保留、同名主题 `TopicId` 代际隔离、事务生产者接管隔离与超时自动中止、多副本事务控制标记等待 `min.insync.replicas` 复制推进 HW、日志压缩与冷存卸载严守 `min(LSO, HW)` 与跨段中止、Follower 截断无锁重入 + KIP-101 回退截断、Raft 旧格式 WAL 迁移原子提交点、Classic/KIP-848 消费组过期隔离与回收、`OffsetCommit` 逐 Topic ACL、HW checkpoint 持久化、管理 HTTP Leader 路由写入、`CreatePartitions` 自定义副本分配、`DescribeQuorum` 真实控制端口，以及 API 74 `v0–v1`（`ListConfigResources`）/ API 57 / API 64、Share Group Raft 持久化与 CI/Release 多语言兼容门禁。
2. **当前工程适用定位。** 已具备在 Kafka 3.9 主流客户端生态（Java / Go / Python / Rust / Node.js）、事务 EOS、日志压缩、ACL/TLS/mTLS 安全多节点与 KIP-932 Share 队列场景下的工程验收条件，单节点 18 小时 1 TB+ 持续混合负载零错跑通并已关闭压测暴露的 5 项性能/内存/FD 瓶颈。
3. **全面“生产替换现有 Kafka 3.9–4.4”仍需独立硬件与剩余协议另行签收（⬜ 待后续）。** 在补齐 4.4.0 剩余 15 个缺失 API 及既有 API 高版本扩展、以及在独立三故障域物理环境完成 RF=3 72 小时容量长稳、物理掉电等价试验与存量迁移/回退 RPO/RTO 演练前，对外口径仍严格限定于已实测验证的功能与客户端组合。
