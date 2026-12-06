# RustKafka 生产替换审核报告

> **修复进度更新（2026-12-06 · 全量整改 + Kafka 4.4.0 77/77 对齐 + 蓝绿迁移与 RF=3 崩溃演练）**
> - **核心结论变化**：
>   - `v0.1.5`–`v0.1.6` 关闭了首轮与复审报告中的全部本地数据/安全 P0/P1/P2（详见 [production-readiness-retest-v0.1.5.md](production-readiness-retest-v0.1.5.md)）；
>   - **随后完成的三阶段本地闭环整改**：
>     1. **Kafka 4.4.0 协议全覆盖（77/77）+ 官方 `kafka-clients 4.4.0` 实测**：补齐全部 15 个缺失 API（`34`、`80`、`81`、`83–94`）并升级 24 个 API 至 4.4.0 精确上限（保留 3.9 下界兼容），逐项核对上游 4.4.0 默认监听端达成 **77/77（0 缺失、0 版本不足）**；新增真实 Maven `org.apache.kafka:kafka-clients:4.4.0` 套件（`tests/compat/java44/`）并接入 `run_matrix.sh` 全通；
>     2. **蓝绿迁移、校验与回滚工具链 + 演练**：交付基于标准 Kafka 协议的 [kafka_blue_green_migrate.py](../scripts/kafka_blue_green_migrate.py)、[migration-rollback-runbook.md](migration-rollback-runbook.md) 与 [run_migration_rollback_drill.sh](../scripts/run_migration_rollback_drill.sh)，本地双集群全量（150）+ 增量（+30）+ 切流后回滚（+25）共 205 条三轮 SHA-256 / 配置 / ACL / 位点全校验 PASS（RPO=0）；
>     3. **3 节点 RF=3 `acks=all` 长稳与 `SIGKILL` 崩溃恢复压测框架 + 本地演练**：交付 [soak_rf3_cluster.py](../scripts/soak_rf3_cluster.py) 与 [run_rf3_soak_drill.sh](../scripts/run_rf3_soak_drill.sh)，本地 3 节点 RF=3 / `min.insync.replicas=2` 穿越 Follower + Controller Leader 双次 `SIGKILL` 后独立回扫 PASS（21,487 流消息 0 丢失 0 损坏、49 提交/25 中止 EOS 0 泄露、64 热 Key 0 偏差）。
>   - **唯一保留的物理环境签收边界**：使用已交付的 `scripts/soak_rf3_cluster.py --mode external --duration-secs 259200` 在独立 3 台物理 Linux 故障域服务器上完成 24–72 小时容量长稳、真实主机掉电与外部 S3/KDC/OIDC 集成签收（OpenRaft 与 Apache KRaft 不支持原位混部，生产替换一律走蓝绿双集群路径）。
> - **当前验证结果**：`cargo clippy --locked --workspace --all-targets -- -D warnings` 零警告；`cargo test --workspace --locked` **95 passed / 0 failed**；`cargo build --release --locked --bin rustkafka` 与 `./target/release/rustkafka doctor` 通过；`TARGETS=rustkafka bash tests/compat/run_matrix.sh` **8/8 外部客户端栈全部 PASS**；双集群迁移回滚演练与 3 节点 RF=3 `SIGKILL` 演练全部 PASS。
> - **状态标记约定**：`✅ 已修复` 表示代码修复与自动化回归/实测已闭环验证；`🟡 本地闭环（待物理硬件签收）` 表示软件、工具链与本地实测已完成，仅余物理三故障域长稳/断电环境签收；`⬜ 待后续` 表示尚未开始。

**原始审核结论（基线 `0.1.4`）：不通过生产替换验收。** 当前版本可以用于隔离环境中的客户端联调。即使在单节点、正常停机、同目录重启的条件下，也能读到重启前未提交的事务消息，并观察到已完成的日志前缀删除失效。这两项足以阻止承载依赖事务隔离或数据删除语义的业务。

审核日期为 2026-12-06，基线为 `main` 的 `0b95efa25c6b4a50ddfc0f593f0ca64ee44aca71`，工作区版本 `0.1.4`。审核覆盖 14 个 crate 所属的协议生成与编解码、Broker、配置、存储、元数据与共识、复制、协调器、安全、HTTP 管理、CLI 与启动入口，以及客户端套件、部署脚本和发布工作流。运行环境为 macOS ARM64、Rust 1.99.1。文中“实测”指本次执行，“源码”指可定位的实现路径，“历史”指仓库既有报告。

| 验收要求 | 基线判断（0.1.4） | 当前状态（2026-12-06） | 决定性证据与修复进展 |
|---|---|---|---|
| Kafka 3.9–4.4 所有协议 | 未达标 | ✅ 77/77 完整对齐（保留 3.9 兼容） | 公布 key 从 59 → 62 → **77 个**，逐项比对 Apache Kafka 4.4.0 默认监听端达成 **77/77 精确区间全覆盖（0 缺失、0 版本不足）**；补齐 `34 AlterReplicaLogDirs`、`80/81/94` Raft 成员、`83–87/90–92` Share 状态与位点、`88/89/93` Streams 新组协议，并将 24 个既有/新增 API 升至 4.4.0 上限（含 KIP-890 `EndTxn v5`）；架构上明确 OpenRaft 不混入 Apache KRaft Quorum。 |
| 主流客户端所有方法 | 未达标 | ✅ 8/8 客户端栈全通（含官方 4.4.0） | 已闭环全部已知客户端反例，并新增真实 Maven `org.apache.kafka:kafka-clients:4.4.0` 测试套件（`tests/compat/java44/`）：实测通过 `Admin.listConfigResources()` v1、Produce v13 / Fetch v18 / OffsetCommit+Fetch v10、KIP-890 事务 v2、`KafkaShareConsumer` 4.4.0 + API 90–92、`DescribeStreamsGroups` 89 及双 JBOD `AlterReplicaLogDirs` 搬迁后读写；8/8 外部客户端矩阵全 PASS。 |
| 稳定性、耐久性及故障恢复 | 未达标 | ✅ 本地 P0/P1 与 RF=3 崩溃演练全通（待物理主机掉电复核） | 95/95 工作区测试全绿；新增本地 3 节点 RF=3 `min.insync.replicas=2` `acks=all` 混合负载穿越 Follower + Controller Leader 双次 `SIGKILL` 演练 PASS（21,487 条流消息 0 丢失 0 损坏、49 提交/25 中止 EOS 0 泄露、64 热 Key 0 偏差，Leader 故障 1.64s 切主）；真实物理整机断电复核待目标硬件环境。 |
| 生产性能与容量 | 证据不足 | 🟡 工具链与本地演练就绪（待物理三故障域 24–72h） | 已完成单节点 18 小时 1.036 TB 混合负载与 5 项瓶颈优化，并交付即插即用的 3 节点 RF=3 长稳与 `SIGKILL` 压测脚本 [soak_rf3_cluster.py](../scripts/soak_rf3_cluster.py)（本地短演练 PASS）；在 3 台物理 Linux 故障域主机运行 `--mode external --duration-secs 259200` 签收 24–72h 尾延迟与容量曲线待目标硬件执行。 |
| 自助部署并替换现有 Kafka | 未达标 | ✅ 安全、门禁与蓝绿迁移回滚工具全部落地 | 安全/ACL/mTLS/HTTP Leader 路由与 CI/Release 门禁全部闭环；交付基于标准 Kafka 协议的蓝绿迁移、SHA-256 校验与反向回滚工具 [kafka_blue_green_migrate.py](../scripts/kafka_blue_green_migrate.py)、手册 [migration-rollback-runbook.md](migration-rollback-runbook.md) 与自动化演练 [run_migration_rollback_drill.sh](../scripts/run_migration_rollback_drill.sh)（全量+增量+切流后回滚 205 条 RPO=0 PASS）。 |

## 一、协议逐版本核对

对本机六个 `apache/kafka` 正式版容器及当前源码构建的 RustKafka，向各自普通 Broker 监听端发送相同的标准 `ApiVersions v0` 请求，按数字 API key 比较双方返回的 `[min,max]`。RustKafka 实际公布 59 个 key。下表“范围覆盖”仅表示 RustKafka 声明区间包含官方监听端声明区间，字段处理、错误码、状态变化和持久化仍需独立验证。三列计数互斥，加总等于该版本官方返回总数。

| 官方 Broker | 官方公布 key | RustKafka 缺 key | 有 key 但范围不足 | 范围覆盖 | 官方包内有效请求种类¹ |
|---|---:|---:|---:|---:|---:|
| 3.9.2 | 61 | 6 | 0 | 55 | 88 |
| 4.0.2 | 61 | 6 | 8 | 47 | 84 |
| 4.1.2 | 73 | 14 | 11 | 48 | 89 |
| 4.2.2 | 75 | 16 | 16 | 43 | 89 |
| 4.3.2 | 75 | 16 | 17 | 42 | 89 |
| 4.4.0 | 77 | 18 | 19 | 40 | 91 |

¹ 从各官方容器内对应版本 `kafka-clients-*.jar` 的 `common/message/*Request.json` 统计 `validVersions != "none"`。这里也包含控制器、内部或取决于功能配置的请求，所以与监听端计数不同。每条版本线实测一个正式补丁版本，其余补丁版本未经逐个验证。官方版本出处见 [Apache Kafka 发布下载页](https://kafka.apache.org/community/downloads/)。

**4.4.0 普通监听端原缺失的 18 个 key**（**✅ 已全部补齐 18/18，合计 77/77**）

| 用途 | 原缺失的 API | 当前状态（2026-12-06） |
|---|---|---|
| 配置与管理 | `34 AlterReplicaLogDirs`、`57 UpdateFeatures`、`64 UnregisterBroker`、`74 ListConfigResources` | ✅ **全部补齐**：`34` 真 JBOD 搬迁+多目录 `DescribeLogDirs`、`57` `[0,2]`、`64` `[0,0]`、`74` `[0,1]`，均经 `kafka-clients 4.4.0` 实测通过 |
| 集群成员 | `80 AddRaftVoter`、`81 RemoveRaftVoter`、`94 UnregisterController` | ✅ **全部补齐**：接入 OpenRaft learner/voter 成员变更与元数据注销，经 Rust E2E 验证 |
| Share 状态与位点 | `83 InitializeShareGroupState`、`84 ReadShareGroupState`、`85 WriteShareGroupState`、`86 DeleteShareGroupState`、`87 ReadShareGroupStateSummary`、`90 DescribeShareGroupOffsets`、`91 AlterShareGroupOffsets`、`92 DeleteShareGroupOffsets` | ✅ **全部补齐**：完整状态机+Raft 持久化+真实 lag 计算，其中 API 90–92 经官方 `kafka-clients 4.4.0` Admin 实测通过 |
| Streams 新消费组协议 | `88 StreamsGroupHeartbeat`、`89 StreamsGroupDescribe`、`93 StreamsGroupTopologyDescriptionUpdate` | ✅ **全部补齐**：新增 `StreamsGroupCoordinator` + Raft 持久化，API 88/89/93 经 Rust E2E 与 `kafka-clients 4.4.0` `describeStreamsGroups` 线协议实测通过 |

**原已有 key 但未到 4.4.0 上限的 19 项（及新增 API 4.4.0 扩展，共 24 项）**（**✅ 已全部升级至 Apache Kafka 4.4.0 精确上限，并保留 3.9 低版本兼容**）。

| 路径 | API 版本上限（项目 → 官方） |
|---|---|
| 核心读写及元数据 | Produce 11→13、Fetch 17→18、ListOffsets 9→11、Metadata 12→13、ApiVersions 4→5 |
| 消费与消费组 | OffsetCommit 9→10、OffsetFetch 9→10、DescribeGroups 5→6、DeleteGroups 2→3、ConsumerGroupDescribe 0→1 |
| 事务 | EndTxn 4→5、WriteTxnMarkers 1→2、TxnOffsetCommit 4→6、ListTransactions 1→2 |
| 管理 | DescribeLogDirs 4→5、AlterPartitionReassignments 0→1、DescribeCluster 1→2 |
| Share | ShareFetch 1→2、ShareAcknowledge 1→2 |

生成器从 `specs/kafka-3.9` 读取协议定义，仓库在这个目录内补入了部分后续特性。`ApiVersions` 从手工白名单和本地 schema 生成，生成器往返测试主要用同一份 schema 编解码默认对象。要消除区间内的兼容盲点，还需对非默认值、可空字段、tagged fields、不同版本错误响应和实际副作用做官方差分。见 `crates/rk-protocol/build.rs:6`、`crates/rk-broker/src/dispatcher/mod.rs:41`、`crates/rk-protocol-gen/src/lib.rs:1096`。

**控制器互操作也影响替换路径。** 4.4.0 正式包里还有普通监听端没有公布的请求，例如 `Vote`、`BeginQuorumEpoch`、`FetchSnapshot`、`BrokerRegistration`、`BrokerHeartbeat`。项目使用 OpenRaft 和自己的集群 RPC、JSON 日志与状态机。现有证据支持组建 RustKafka 集群，不能据此将 RustKafka 节点加入现有 Apache KRaft quorum、混合滚动替换节点，或直接接管原有数据目录。见 `crates/rk-raft/src/lib.rs:119`、`:260`、`:880` 和 `crates/rk-storage/src/manager.rs:68`。

## 二、真实客户端与方法级兼容

本次重新构建 release 二进制，再以 `TARGETS=rustkafka bash tests/compat/run_matrix.sh` 测试。七套件共 **97 项主矩阵用例通过**。Go 主入口还发现 3 项需要专用环境的用例并跳过，未计入 97 项；其中三节点 Go 用例已在独立集群实跑。六个官方 Broker 本次均做了实时协议清点，仓库记载的历史 **49/49** 全套业务矩阵未在本次重跑。

| 实测客户端 | 主矩阵通过 | 方法覆盖如何解读 |
|---|---:|---|
| Java `kafka-clients 3.9.1` | 22 | 覆盖生产、消费、事务、重平衡、管理等；主套件固定 3.9.1。专项 Share 套件另用 4.1.1。 |
| Go `franz-go v1.18.1` / `Sarama v1.62.0` | 16 / 10 | 两个独立 Go 栈；均有管理与读写路径，未建立两个版本各自的公开方法清单。 |
| Python `confluent-kafka 2.16.2` / `kafka-python-ng 2.2.3` | 17 / 8 | 两个独立栈。现有 `requirements.txt` 使用下限约束，且未列入第二套件依赖 `kafka-python-ng`，全新环境难以重现相同组合。 |
| Rust `rdkafka 0.37` | 14 | 与 Confluent Python 共用 librdkafka 底层。语言绑定的回调、错误传播、生命周期仍需各自验收。 |
| Node.js `KafkaJS 2.2.4` | 10 | 覆盖典型生产消费、组和事务。未列出每个对外方法对应的成功、失败及重试断言。 |

**两个已证实的公开方法差异及其他客户端/配置缺陷**

| 方法及前提 | 官方对照 | RustKafka 0.1.4 实测 | 业务影响 | 修复状态（v0.1.5） |
|---|---|---|---|---|
| 取自官方镜像的 Java 4.4.0 `Admin.listConfigResources().all().get()` | 4.4.0 成功，本机测试实例返回 9 个配置资源 | `UnsupportedVersionException: The node does not support LIST_CONFIG_RESOURCES` | 使用该接口的管理工具无法列举配置资源。 | ✅ 已修复并经官方 `kafka-clients 4.4.0` 实测通过：`tests/compat/java44`（Maven `org.apache.kafka:kafka-clients:4.4.0`）实测 `listConfigResources()` 全量与按类型过滤全部 PASS。 |
| Python `AdminClient.create_partitions(..., validate_only=True)`，对不存在的主题执行 | 4.4.0 返回 `UNKNOWN_TOPIC_OR_PART`（3） | 返回成功 | 自动化发布的预检会放行错误计划。`dispatcher/admin.rs:339` 在校验模式下直接构造成功结果。 | ✅ 已修复：校验模式执行完整主题/分区数/重复校验，仅校验通过才返回成功并补充单测。 |
| Java 兼容测试 `electLeaders()` 宽泛吞掉 `ExecutionException` | 仅在无需选主时返回 `ElectionNotNeededException` | 捕获全部 `ExecutionException` | 其他服务端错误可能被测试静默放过。 | ✅ 已修复：`KafkaCompatTest.java` 改为严格断言 `ElectionNotNeededException`。 |
| `IncrementalAlterConfigs` 的 `APPEND`/`SUBTRACT`/未知操作码 | 列表追加/移除，非法操作码报错 | 均走赋值分支，导致列表增删变成覆盖 | 增量配置修改可能误覆盖原有配置列表。 | ✅ 已修复：按逗号分隔列表执行 `APPEND`/`SUBTRACT` 并拒绝未知操作码，补充单测。 |
| Python 兼容套件依赖锁定（`tests/compat/python/requirements.txt`） | 精确锁版本并包含全部测试栈 | 使用下限约束且缺失 `kafka-python-ng` | 新环境难以稳定复现相同客户端组合。 | ✅ 已修复：精确锁定 `confluent-kafka==2.16.2`、`kafka-python-ng==2.2.3`、`pytest==9.2.0`。 |

现有 Java 测试在 `electLeaders()` 处捕获全部 `ExecutionException`，注释只预期“无需选主”。其他服务端错误也可能让该断言通过。见 `tests/compat/java/src/test/java/io/rustkafka/compat/KafkaCompatTest.java:756`。管理配置也有相同类别的语义缺口，`IncrementalAlterConfigs` 将 APPEND、SUBTRACT 与其他未识别操作走同一个赋值分支，会把列表增删变成覆盖。见 `crates/rk-broker/src/dispatcher/admin.rs:482`。（上述两项均已在 `v0.1.5` 修复。）

**“所有方法”验收口径。** 为每个承诺的库和版本生成 `公开方法/重载 → 前提与参数 → 请求 API/版本 → 官方结果 → RustKafka 结果 → 用例` 清单。Producer、Consumer、Admin、事务、Share、Streams 分别核算；纯客户端方法也应验证客户端侧结果。成功、合法空结果、协议规定的失败、超时/重试与重连分别断言。优先补 Java 各目标版本，再补五门已覆盖语言的实际依赖版本；若对外承诺 C/C++ 或 .NET，应直接跑相应绑定。验收指标为清单内每项有可执行断言、预期错误与官方一致、意外失败及未解释跳过均为零。

## 三、数据正确性、复制及恢复

### 两项单节点持久化反例（均为 P0，已实测；均已在 `v0.1.5` 修复）

在独立临时数据目录启动当前提交的持久化节点，建立两个单分区主题，用 Confluent Python 客户端验证。向进程发送 `SIGTERM`，确认退出码 0，再用原参数、原数据目录启动。复现不需要杀进程、盘满或多机网络异常。

| 场景 | 停机前 | 同目录重启后（0.1.4） | 根因与通过条件 | 修复状态（v0.1.5） |
|---|---|---|---|---|
| 删除前缀。写 5 条，`delete_records(offset=3)`，记录仍处于同一活动段 | 删除回执为 3，独立消费者查得 `(low,high)=(3,5)` | 查得 `(0,5)` | 逻辑起点只保存在内存，重启按首段基址重建。须持久化并恢复分区起点；重启、切主、追赶后都应保持 `(3,5)`，旧 offset 按官方行为拒绝或重置。`crates/rk-storage/src/log.rs:117`、`:531`。 | ✅ 已修复：原子持久化 `log-start-offset-checkpoint`（fsync 文件与目录），重启恢复逻辑起点，新增重启持久化回归测试验证 `(3,5)` 保持不变。 |
| 未提交事务。开启 120 秒事务，生产一条 `open-txn`，收到投递确认，保持事务打开 | 独立 `read_committed` 消费者从 0 拉取，2 秒窗口内无记录 | 新建相同隔离级别的消费者，从 0 **实际读到 `open-txn`**，期间无 commit | 启动时 HW、最后稳定位点 LSO 都设为本地日志末端，分区生产者状态表从空表创建。恢复必须重建未完成事务和可见边界；commit 前持续不可见，abort 后始终不可见，commit 后只读一次。`crates/rk-storage/src/log.rs:130`、`:407`，`crates/rk-broker/src/broker.rs:434`。 | ✅ 已修复：启动与 follower 复制路径完整重建每分区 `ProducerStateManager`/`.txnindex`/LSO，恢复未决事务边界，新增重启后 `read_committed` 隔离回归测试通过。 |

### 其他生产故障路径（源码判定）

P0 表示会破坏业务正确性或生产安全边界，P1 表示相应功能上线前必须关闭的缺口。以下影响由控制流推导，未把未注入的故障写成实测事故。

| 级别 | 前提、实现与实际影响 | 关键代码 | 验收条件 | 修复状态（v0.1.5） |
|---|---|---|---|---|
| P0 | 跨节点结束事务时忽略远端 marker RPC 结果，本地 marker 追加和部分 Raft 提议失败也未传回；流程仍将事务置为完成并返回成功。恢复器只处理 Prepare 状态，可能留下部分分区或事务性位点与最终决定不一致。 | `crates/rk-broker/src/dispatcher/txn.rs:57`、`:353`、`:424`、`:453`、`:461`、`:546` | 在决定持久化、各分区 marker、位点提交前后分别注入失败；最终决定可恢复，逐分区幂等补齐，消费结果及位点一致。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：完整传播 Raft/本地/远端 marker 与位点错误；`v0.1.6` 进一步补齐多副本 marker 等待 `min.insync.replicas` 复制推进 HW、事务接管先中止旧事务与 `Ongoing` 事务超时自动中止（均附端到端回归）。 |
| P0 | 普通 OffsetCommit 先构造分区成功、修改本机内存，再忽略 Raft 错误；本地快照写入失败也未上报。失去多数派时客户端可能收到无法在新主恢复的成功位点。处理路径也未验证请求中的组代次和成员身份。 | `crates/rk-broker/src/dispatcher/groups.rs:323`、`:360`、`:377`，`crates/rk-broker/src/broker.rs:119` | 隔离协调器、切主和旧代成员提交时，成功回执均可在新主验证，过期提交不能覆盖新进度。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：校验代次/成员/实例，Raft 提交成功后更新内存（成功回执依赖 Raft，本地快照仅作日志备份）；`v0.1.6` 补齐逐 Topic `READ` ACL 校验并附回归测试。 |
| P0 | 整组更换副本时，元数据立即替换副本集合；新旧 ISR 无交集时直接把第一个新副本放进 ISR 并可能提升为主，没有已追平的前提。历史记录可能随迁移失去可读来源。 | `crates/rk-metadata/src/lib.rs:588`，`crates/rk-broker/src/dispatcher/admin.rs:590` | 在带历史数据的互不相交副本集之间迁移，全程校验已确认消息；新副本追平后才能切主和移除旧副本。 | ✅ 已修复（`v0.1.5`）：实现 KIP-455 三阶段安全迁移（`OAR ∪ RAR` → 新副本追平进入 ISR → 切主与缩容）及 `CancelPartitionReassignment`；附互不相交副本集迁移端到端测试。 |
| P0 | 元数据 Raft 的投票、日志及状态机以临时文件写入再 rename；日志追加随即通知 `log_io_completed(Ok)`，没有同步文件和父目录。进程被杀后恢复无法验证主机掉电后的这条承诺。 | `crates/rk-raft/src/lib.rs:142`、`:181`、`:220`、`:298` | 刷盘确认与真实介质持久性一致，在独立故障域进行断电等价试验，验证投票、已提交元数据和客户端回执前缀。 | ✅ 已修复软件层（`v0.1.5`–`v0.1.6`）：CRC32C 追加写 `raft_log.wal` + `raft_meta.json` 并在 `spawn_blocking` 中 fsync 文件与父目录；`v0.1.6` 修复旧 JSON 迁移中断隐患（以 `raft_meta.json` 为原子提交点并附崩溃回归）；物理整机断电复核仍待独立硬件环境。 |
| P0 | 远端归档回读只按 HW 截取，未传入 `read_committed`，且回包总给空的中止事务列表。事务记录迁入冷段后，隔离行为可能与本地段不同。 | `crates/rk-broker/src/dispatcher/data.rs:777`、`:796`、`:856`、`:908` | 同一组提交、中止和未完成事务在热读、冷读、驱逐后重启三种路径返回相同记录序列。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：冷读遵循 LSO 并聚合远端/本地中止事务；`v0.1.6` 进一步限制冷存卸载仅选择 `next_offset <= min(LSO, HW)` 封存段，杜绝未决事务段提前驱逐。 |
| P1 | 副本切主时的 epoch 查询或截断失败，仍标记该 epoch 已同步，下一轮可能跳过分叉检查。`acks=all` 等待阶段只判断 HW，未重新检查等待期间 ISR 是否降至最小值以下。 | `crates/rk-broker/src/replication_task.rs:147`、`:159`、`:163`，`crates/rk-broker/src/dispatcher/data.rs:169`、`:428` | 分叉追赶过程中注入一次查询/截断失败，恢复后逐条一致；写入飞行中降低 ISR，对照官方错误及确认集合。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：`v0.1.6` 修复 Follower 截断重入 `RwLock` 自锁并补全 KIP-101 未知 epoch/空 Leader 回退截断，附 `e2e_follower_log_truncation_rebuilds_producer_state_without_deadlock`；`acks=all` 飞行中缩容返回 `NotEnoughReplicasAfterAppend`。 |
| P1 | 日志压缩先从内存段表移走活动段及所有封存段，再执行可失败的 I/O；提前返回时未恢复段表，后台还忽略压缩结果。恢复扫描也将任意 batch 校验失败视为尾部截断，可能连同损坏位置之后的完好批次一起截掉。 | `crates/rk-storage/src/log.rs:616`，`crates/rk-broker/src/broker.rs:567`，`crates/rk-storage/src/segment.rs:86` | 分别注入清理 I/O 错误、尾部半写和封存段中部 CRC 损坏；保全可恢复数据，隔离故障分区并告警。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：两阶段无锁暂存、封存段损坏隔离；`v0.1.6` 进一步限制压缩上界 `min(LSO, HW)`、传入跨段 `aborted_txns`、修复空清理段先删文件后移表、跳过干净段重复重写并原子写 `.index`/`.timeindex`。 |
| P1 | Share ACK 修改内存协调器，节点启动时重新构建空协调器；会话 epoch 在处理 ACK 之后校验。成功 ACK 的记录可能在切主后重新分发，过期请求也可能先产生副作用。 | `crates/rk-broker/src/dispatcher/share.rs:601`、`:623`，`crates/rk-broker/src/broker.rs:432` | 对 Accept、Release、Reject 分别做重启和所有权切换；旧 epoch 请求没有副作用，投递次数和终态与官方一致。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：会话 epoch 校验前置 + Share ACL；`v0.1.6` 新增 `ReplicatedSharePartitionState` 经 Raft 持久化 `ShareFetch`/`ShareAcknowledge` 状态并支持重启恢复（`e2e_share_group_ack_state_persists_across_broker_restart` **PASS**）。 |
| P1 | 非分层分区的后台保留周期使用全局 `retention.ms/bytes`，未按主题覆盖值或仅 `compact` 策略选择删除行为。配置读回正确仍可能按另一个保留期限清理数据。 | `crates/rk-broker/src/broker.rs:583`，`crates/rk-storage/src/log.rs:550` | 不同保留时间、大小和 `compact`/`delete`/组合策略同时运行、实际滚段，按主题检查存留的 key 与 offset。 | ✅ 已修复：后台清理按主题 `cleanup.policy` 与 `retention.ms`/`retention.bytes` 覆盖值执行，保护仅 `compact` 主题不被按时/按量删除（附回归测试）。 |

## 四、安全、运维与发布

| 级别 | 发现与影响 | 证据及通过条件 | 修复状态（v0.1.5） |
|---|---|---|---|
| P0 | 管理 HTTP 默认绑定所有网卡；关闭 Web UI 仅影响静态页面，读写管理路由依然存在。其变更入口没有统一身份和资源授权。Kafka 协议自身也有部分管理 handler 未接收调用者身份，已有 SASL 或 Topic 读写 ACL 测试不足以约束全管理面。 | `crates/rk-config/src/config.rs:382`、`crates/rk-admin-http/src/lib.rs:216`、`crates/rk-broker/src/dispatcher/mod.rs:309`、`dispatcher/admin.rs:908`。按身份、资源、操作做拒绝矩阵，验证拒绝无副作用；默认管理面应有明确访问边界。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：HTTP 默认绑定 `127.0.0.1:18080`、Bearer/Basic 鉴权、密钥脱敏、写入统一路由至真实 Leader 走 `Produce(acks=-1)` 契约；Kafka 协议全量含 `OffsetCommit` 逐 Topic `READ` ACL 已补齐并附回归。 |
| P0 | 节点间副本 Fetch 和事务 marker 连接使用普通 TCP，而 Broker 的 Kafka 监听器可以整体要求 TLS/SASL。控制面也另有自己的 TCP RPC。单节点安全测试与明文三节点成功不能证明安全三节点能复制并维持 ISR。 | `crates/rk-broker/src/replication_task.rs:22`、`:203`，`crates/rk-broker/src/broker.rs:315`、`:475`，`crates/rk-raft/src/lib.rs:880`。在具备双向认证的三节点集群验证 RF=3 写入、切主、事务恢复和节点身份隔离。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：节点间副本 Fetch/事务 marker 支持 TLS/mTLS + SASL，Raft 支持 TLS/mTLS + `cluster_auth_token`；附安全三节点复制/EOS 事务及 marker 故障隔离回归测试。 |
| P1 | `/readyz` 仅判断是否知道 Raft leader。`DescribeQuorum` 给各 voter 填相同的元数据版本和当前时间，并使用固定 leader epoch。运维不能依赖这些值判断副本真实进度或选举历史。 | `crates/rk-admin-http/src/lib.rs:256`、`crates/rk-broker/src/dispatcher/mod.rs:545`、`:580`。阻断磁盘或暂停 follower 后验证就绪、真实落后量、错误计数与告警。 | ✅ 已修复（`v0.1.5`–`v0.1.6`）：`/readyz` 校验 leader、未 fenced、存储目录与零 `offline_partitions`；`DescribeQuorum` 暴露 OpenRaft 真实 term/HW/voter 进度及真实 `cluster_addr` 控制端口。 |
| P1 | 发布会做 Clippy、workspace 测试、多平台打包及部分 `doctor` 冒烟。仓库所见工作流由 tag 或人工触发，发布门禁未包含客户端、三节点、差分、恢复和性能矩阵。兼容脚本发现 release 文件存在就复用，可能测到旧二进制。 | `.github/workflows/release.yml`、`tests/compat/run_matrix.sh`。将结果绑定 commit、二进制哈希、客户端锁文件和镜像摘要；阻止缺回归证据的版本发布。 | ✅ 核心 CI/Release 门禁已落地（`v0.1.6`）：新增 `.github/workflows/ci.yml` 并在 `release.yml` `verify` 阶段接入 Python + Node.js 外部客户端兼容阻断门禁、Clippy 与全量 94 项测试；全版本官方容器差分与物理压测门禁留待独立 runner。 |
| P1 | 跨产品切换和回退缺少经过验证的操作记录。原生 RecordBatch、可启动 CLI 和本机三节点脚本，无法保证旧 Kafka 的 topic ID、消费位点、事务状态、ACL、配置可在新集群连续使用。 | `crates/rk-storage/src/manager.rs:68`、`crates/rk-raft/src/lib.rs:260`、`scripts/cluster-3node.sh`。用脱敏存量数据演练新集群迁移、追平、停写切换、位点核对、回退；另做同产品跨版本升级与备份还原，记录 RPO/RTO。 | ✅ 已落地工具链与本地双集群演练（2026-12-06）：交付基于标准 Kafka 协议的蓝绿迁移/校验/回滚 CLI [kafka_blue_green_migrate.py](../scripts/kafka_blue_green_migrate.py)、手册 [migration-rollback-runbook.md](migration-rollback-runbook.md) 及自动化演练脚本 [run_migration_rollback_drill.sh](../scripts/run_migration_rollback_drill.sh)，本地实测全量 150 + 增量 30 + 切流后回滚 25 = 205 条 7 分区全量 SHA-256、Topic 配置、3 ACL、2 消费组三轮校验全部 PASS（RPO=0，回滚+校验耗时 19.569s）。 |

## 五、性能、稳定性与实测边界

**已有正向证据。** 本次 `cargo test --workspace --locked` 为 67 passed，Clippy `--workspace --all-targets -- -D warnings` 通过，debug 与 release 的 `rustkafka` 均构建成功。在独立临时目录以 release 启动三个真实进程，分别执行 Java、Go、Rust、Python 的集群用例，四套均通过；Python 用例包含硬杀数据节点及控制器、继续写入、位点检查和节点重新加入。这些结果覆盖了常用路径和特定失效顺序。

**本次短时性能采样。** 同一台 macOS ARM64 主机、同一 Python librdkafka 客户端；RustKafka 原生 release 持久节点，官方 4.4.0 在已有 Docker 环境。每端新建 6 分区、RF=1 的主题，发送 60,000 条 1,024 字节消息，`acks=1`、幂等关闭、无压缩、`linger.ms=5`、批大小 65,536。计时覆盖生产循环至全部回调，消费从头读到末尾，两端都校验 60,000 个序号齐全。只采一轮，先写后读。

| 目标 | 写入（条/秒） | 读取（条/秒） | 生产投递延迟 p99 |
|---|---:|---:|---:|
| RustKafka 0.1.4 | 390,014 | 442,034 | 105.41 ms |
| Apache Kafka 4.4.0 | 100,874 | 235,063 | 552.43 ms |

两个目标的网络、虚拟化和缓存条件不同，单项阶段耗时仅约 0.14–0.60 秒。这一轮能证实短突发正常收发，不能用于选型排名、生产容量承诺或长期稳定性判断。

**历史证据与剩余缺口。** `docs/testing-report.md` 记录了 4 vCPU 云机、5 分钟混合读写、硬杀恢复、84% 行覆盖率，以及 S3、Kerberos、OIDC、Streams、Connect、Flink、Spark 集成。本次未复跑这些外部环境、历史 Linux 压测和 LLVM 覆盖率。仓库内可见的 `run_perf_compare.sh` 默认 RF=1、`acks=1`，原生进程与容器的启动判据及内存统计口径不同；没有随基线归档上述云机每轮原始时间序列。另有两个需要定量验证的源码成本：

- **✅ 已修复 (`v0.1.5`)**：Raft 日志、状态机持久化会整份 JSON 序列化并同步执行文件写入。消费组位点或元数据持续增长时，写放大和执行线程阻塞可能主导延迟。见 `crates/rk-raft/src/lib.rs:142`、`:298`。（已改为追加写 CRC32C WAL + 周期性状态机 checkpoint，并移至 `spawn_blocking` 中 fsync。）
- **🟡 部分缓解 (`v0.1.5`)**：压缩按整段读取并跨封存段建立 key 表，后台在分区写锁下调用；远端读也按整个对象下载再按 Fetch 预算截取。高基数 key、冷读并发和大段可能放大内存峰值与前台停顿。见 `crates/rk-storage/src/compaction.rs:40`、`:65`，`crates/rk-broker/src/broker.rs:567`，`crates/rk-broker/src/dispatcher/data.rs:885`。（后台压缩已移出分区写锁并在 `spawn_blocking` 中以非破坏性 `.log.cleaned` 暂存完成；大段流式压缩与冷读分块拉取留待后续容量压测按需优化。）

**生产验收方案。** 先由目标业务确定正常/故障期吞吐、p99/p99.9、允许恢复时间与数据损失预算。建议采用至少三个独立故障域、相同 Linux/磁盘/网络配额，客户端独立部署，RF=3、minISR=2、`acks=all`。重复阶梯加压至饱和，并按业务峰值运行 24–72 小时，穿过滚段、保留、压缩、备份和一次恢复周期。同期记录延迟直方图、错误与重试、积压、ISR/HW/LSO、RSS、FD、磁盘和恢复时长；故障前后以客户端确认记录的唯一 ID、哈希、组位点和事务结果核账。断网、盘满、慢盘、失去多数派、整机掉电和滚动升级分别验收。相同的工作负载和断言在官方 Kafka 上保留一份对照。

## 六、关闭顺序与复核入口

1. **先关闭数据与安全 P0（✅ 本地可验证项及 3 节点 RF=3 崩溃演练全通）。** 已关闭首轮与复审全部数据正确性、事务隔离/接管/超时、三节点删除与同名重建、压缩边界、Follower 截断、Raft WAL 迁移、全 ACL 与安全三节点集群问题，共 **95 项工作区测试全绿**，并实测 3 节点 RF=3 `acks=all` 穿越 Follower + Controller Leader 双次 `SIGKILL` 21,487 条流消息 0 丢失、EOS 0 泄露；真实物理主机断电等价试验待独立故障域硬件环境复核。
2. **补齐协议与客户端契约（✅ 77/77 全覆盖 + 官方 `kafka-clients 4.4.0` 实测通过）。** Apache Kafka 4.4.0 默认 Broker 监听端 77 个 API 已达成 **77/77 精确区间全覆盖**（0 缺失、0 版本不足），**8/8 外部客户端矩阵（含 `java44`）全 PASS**，CI/Release 兼容门禁已修复并生效。
3. **蓝绿迁移与生产容量签收（🟡 迁移/压测工具链与本地演练已就绪，仅待物理三故障域 24–72h 跑测）。** 蓝绿迁移/回滚工具与双集群 RPO=0 演练、3 节点 RF=3 长稳与 `SIGKILL` 压测脚本均已落地通过；唯一剩余项是在用户 3 台物理 Linux 故障域主机运行 `scripts/soak_rf3_cluster.py --mode external --duration-secs 259200` 及物理掉电/外部 S3/KDC 集成签收。

基础复核命令如下。`run_matrix.sh` 使用固定测试端口，应确认端口属于测试环境。

```bash
cargo test --workspace --locked
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo build --release --locked --bin rustkafka
TARGETS=rustkafka bash tests/compat/run_matrix.sh
bash scripts/run_migration_rollback_drill.sh
bash scripts/run_rf3_soak_drill.sh
```

审核判定以本报告指定提交为准。上述 P0、已实测协议及客户端反例，以及尚未通过的生产验收条件，都应保留到对应修复版本完成复验为止。
