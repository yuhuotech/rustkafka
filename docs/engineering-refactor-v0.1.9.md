# RustKafka 软件工程微重构与质量治理报告（v0.1.9）

- **发布版本**：`v0.1.9`
- **基线提交**：`97bdcb7`（`v0.1.8`）
- **覆盖范围**：全工作区 **14 个 Rust Crate**、根 `Cargo.toml` 依赖清单、测试体系、CI/Release 工作流及开源贡献治理文档
- **重构原则**：**行为等价（零破坏性变更）**、**先补测试再重构**、**高内聚低耦合**、**单一真相来源（DRY）**、**显式失败（Fail-Fast）**

> **结论摘要**
> - 在不改变 Kafka 线协议、磁盘日志格式、外部 CLI/HTTP 契约及各 Crate 根公开 API 的前提下，系统完成了全部 14 个 Crate 的模块化拆分、职责收敛、依赖瘦身与测试金字塔重建。
> - 源码组织从 `60` 个文件（含多个 `1,600–8,906` 行超大单文件）拆分为 **`159` 个职责单一的源码模块** + **`16` 个独立集成测试文件**，最大单源码文件从 **`8,906` 行降至 `1,339` 行（下降 85%）**。
> - 在逐模块审读与重构过程中，共发现并修复 **20+ 项深层功能、并发、耐久性与安全缺陷**，配套新增 **31 项**单元与回归测试（全工作区测试从 `115` 项增至 **`146` 项**）。
> - 引入工作区级 `rustfmt.toml`、`CONTRIBUTING.md` 与 CI/Release `cargo fmt --all -- --check` 门禁；默认 macOS `ulimit -n 256` 下全工作区 `146/146` 项测试稳定零失败。

---

## 一、落地的开源工程最佳实践规范

本次重构统一确立并落地了以下 7 项工程基线（同步沉淀至 [`CONTRIBUTING.md`](../CONTRIBUTING.md)）：

1. **高内聚、低耦合的模块边界**：按领域职责拆分巨型单文件（如 `rk-broker` 的 `dispatcher/*`、`rk-storage` 的 `log/*` 与 `tiered/*`、`rk-coordinator` 的 `group/*`/`transaction/*`/`share/*`）；内部实现模块收敛为 `pub(crate)`，仅在 Crate 根重导出稳定公开 API。
2. **单一真相来源（DRY）**：消除跨 Crate 重复实现的时钟获取、原子持久化落盘、配置脱敏、协议通用辅助与错误码映射：
   - 系统时间戳统一复用 `rk_common::clock::{system_now_ms, system_now_secs}`；
   - 原子持久化文件写入统一复用 `rk_common::fs::{unique_tmp_path, sync_parent_dir, write_atomic_durable}`；
   - 敏感凭据与 URL 内嵌账号密码脱敏统一复用 `rk_config::Config::redacted()`；
   - 协议错误处理、Coordinator 归属校验与 ACL 鉴权统一收敛至 `dispatcher/helpers.rs`。
3. **显式失败（Fail-Fast）与零生产 Panic**：保持全工作区 `#![forbid(unsafe_code)]` 与 `unused_must_use = "deny"`，清除核心运行时、加密、压缩与存储路径上的 `.unwrap()` 和静默吞错（`let _ = ...`），拒绝静默兜底转换。
4. **先持久化再改内存（Persist-Before-Mutate）**：Raft WAL `vote`/`committed`/`purge` 与存储层 `TxnIndex` 均先完成原子落盘再推进内存状态，避免崩溃后出现内存与磁盘分叉。
5. **严守锁粒度与锁序**：禁止跨 `.await` 持锁；避免在 `match` / `if let` 表达式头部持有 `parking_lot::RwLock` 临时守卫导致同线程重入自死锁；保持 `leader_states` 与 `log.write()` 单调锁序。
6. **清晰的测试金字塔**：`src/` 内保留毫秒级确定性单元测试；多节点 Raft/ISR、持久化恢复、HTTP/CLI 端到端与混沌测试独立拆入各 Crate 的 `tests/*.rs` 集成测试二进制，并全面使用 `tempfile::tempdir()` 隔离临时目录。
7. **依赖精简与自动化门禁**：清理未使用的工作区与 Crate 依赖、收窄底层 Crate 特性开关、补齐全部 14 个 Crate 的 `repository` 与 `description` 元信息，并在 `.github/workflows/{ci,release}.yml` 强制执行 `cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings` 与 `cargo test --workspace --locked`。

---

## 二、量化前后对比指标

| 工程维度 | 重构前（`v0.1.8`） | 重构后（`v0.1.9`） | 改进幅度 |
| :--- | :---: | :---: | :--- |
| **源码文件数（`crates/*/src/*.rs`）** | 60 | **159** | 按领域拆分为职责清晰的小模块 |
| **独立集成测试文件数（`crates/*/tests/*.rs`）** | 0（全部内联在 `src/`） | **16** | 建立清晰测试金字塔（含 `rk-broker` 7 个独立 E2E 二进制） |
| **最大源码文件行数** | 8,906 行（`rk-broker/src/lib.rs`） | **1,339 行**（`rk-broker/src/broker.rs`） | **下降 85.0%** |
| **最大分发器文件行数** | 3,213 行（`dispatcher/admin.rs`） | **1,144 行**（`dispatcher/txn/handlers.rs`） | **下降 64.4%** |
| **未使用依赖清理** | 存在 6 个工作区 / 15 个 Crate 冗余依赖 | **全部移除**（`rk-common` `tokio` 收窄至 `sync`） | 缩小依赖图与编译面 |
| **工作区自动化测试数** | 115 项 | **146 项**（60 单测 + 86 集成） | **+31 项（+27.0%）** |
| **默认 macOS `ulimit -n 256` 测试通过率** | 2 项 `TooManyOpenFiles` 失败 | **146 / 146 稳定通过** | 彻底消除测试句柄耗尽 |
| **代码规范与静态检查** | 无 `rustfmt.toml`、CI 未校验 `fmt` | `rustfmt.toml` + CI `fmt` + Clippy **0 警告** + **0 `unsafe`** | 门禁闭环 |

---

## 三、分 Crate 架构重构摘要（全部 14 个 Crate）

### 阶段 1：依赖治理与基础层（`Cargo.toml`、`rk-common`、`rk-config`）
- **Workspace 依赖清理**：从根 `Cargo.toml` 移除 6 个未使用的工作区依赖（`bincode`、`anyhow`、`libc`、`futures`、`xxhash-rust`、`tokio-util`）及各 Crate 中 15 处冗余依赖；将 `rk-common` 的 `tokio` 特性收窄为仅 `["sync"]`；为全部 14 个 Crate 补齐 `repository.workspace = true` 与 `description`。
- **`rk-common`**：新增 `src/fs.rs` 统一原子持久化原语（`unique_tmp_path`、`sync_parent_dir`、`write_atomic_durable`）；在 `clock.rs` 提供 `system_now_ms`/`system_now_secs`；通过 `define_error_codes!` 宏收敛 `error_code.rs` 样板代码；简化 `regex_util.rs`。
- **`rk-config`**：将 1,084 行 `config.rs` 按职责拆分为 `config/{mod,schema,loader,redact,validate,doctor}.rs`；建立 `Config::redacted()` 与 `redact_url_userinfo()` 单一脱敏源；消除加载期重复执行两次 `HardwareProfile::detect()`。

### 阶段 2：协议代码生成与编解码层（`rk-protocol-gen`、`rk-protocol`）
- **`rk-protocol-gen`**：将单体 `lib.rs` 拆分为 `{lib,spec,naming,codegen}.rs`，抽取 `ResolvedField` 消除重复字段解析逻辑，测试改用 `tempfile::tempdir()`。
- **`rk-protocol`**：去重 `wire.rs`、`frame.rs`、`compression.rs`；将 `record_batch.rs` 拆分为 `record_batch/{mod,header,builder,legacy,control}.rs`；将协议集成测试迁至 `tests/protocol_suite.rs`。

### 阶段 3：复制、元数据、共识与存储层（`rk-replication`、`rk-metadata`、`rk-raft`、`rk-storage`）
- **`rk-replication`**：拆分为 `{lib,leader,truncation,shutdown}.rs`，分离 Leader 水位状态、KIP-101 截断决策与受控停机逻辑。
- **`rk-metadata`**：将 2,086 行 `lib.rs` 拆分为 `{lib,model,acl,command,cache}.rs` 与 `apply/{mod,broker,topic,partition,config,security,runtime_state}.rs`，集成测试迁至 `tests/metadata_suite.rs`；新增 `resolve_topic_ref` 与 `active_broker_ids` 复用辅助，使用确定性 `BTreeMap` 存储 `topic_id_to_name`。
- **`rk-raft`**：将 2,469 行 `lib.rs` 拆分为 `{lib,types,rpc,log_store,state_machine,chaos,network,node}.rs` 与 `tests/raft_suite.rs`；复用 `rk_common::fs` 与 `system_now_ms()`；对 `network.rs` 中的 `RPCError` 进行装箱减小栈帧体积。
- **`rk-storage`**：在 `io.rs` 统一泛型 `FdCache<V>`；在 `segment.rs` 统一流式扫描 `Segment::scan_batches_from`；将 1,358 行 `log.rs` 拆分为 `log/{mod,write,read,maintenance,compaction_ops,tiered_ops}.rs`；将 688 行 `tiered.rs` 拆分为 `tiered/{mod,local,s3,sigv4}.rs`；集成测试迁至 `tests/storage_suite.rs`。

### 阶段 4：协调器与安全层（`rk-coordinator`、`rk-security`）
- **`rk-coordinator`**：将 1,627 行 `group.rs` 拆分为 `group/{mod,classic,kip848,offsets}.rs`，将 1,160 行 `transaction.rs` 拆分为 `transaction/{mod,state,replication}.rs`，将 1,173 行 `share.rs` 拆分为 `share/{mod,partition,session,persistence}.rs`；导出共享 `wrap_add_seq`；测试迁至 `tests/coordinator_suite.rs`。
- **`rk-security`**：抽取公共 `der.rs`；统一 `sasl.rs` 中的 SHA-256/512 路径；将 `jwks.rs` 拆分为 `jwks/{mod,http,verify}.rs`（延迟初始化 HTTPS TLS）；将 `kerberos.rs` 拆分为 `kerberos/{mod,keytab,crypto,codec,wrap,gssapi}.rs`；测试迁至 `tests/security_suite.rs`。

### 阶段 5：核心 Broker 运行时与 77 API 分发器（`rk-broker`）
- **测试金字塔重建**：将 8,906 行 `src/lib.rs` 中的 28 项多节点 E2E 测试按主题拆分为 `tests/common/mod.rs` + 7 个独立集成测试二进制（`protocol_core`、`security_acl_sasl`、`replication_ha`、`transactions`、`share_and_streams`、`tiered_storage`、`chaos_and_recovery`），并在 `src/` 内新增 7 项快速单元测试。
- **运行时模块收敛**：收窄 `lib.rs` 内部模块可见性为 `pub(crate)`；将 1,786 行 `broker.rs` 拆出 `connection.rs`、`tiered.rs`、`maintenance.rs`（含 RAII `ResetFlag`）；将 854 行 `replication_task.rs` 拆出 `inter_broker_client.rs`；抽象 `propose_unit`、`purge_local_partition`、`advance_hw_and_lso`、`preview_committed_messages`。
- **12,207 行分发器全面模块化**：
  - 新增 `dispatcher/helpers.rs` 沉淀 Coordinator 归属检查、Controller 查找、资源 ACL 鉴权与生产者隔离错误映射；
  - 从 `dispatcher/mod.rs` 拆出 `dispatcher/metadata.rs`；
  - 将 `groups.rs`、`data.rs`、`txn.rs`、`share.rs`、`admin.rs`（原 3,213 行）分别拆分为高内聚子包：`groups/{mod,classic,kip848,offsets}`、`data/{mod,produce,fetch,offsets}`、`txn/{mod,engine,handlers}`、`share/{mod,data,state,offsets}`、`admin/{mod,topics,configs,partitions,sasl,acls,quotas,scram,tokens,cluster_ops}`；以参数结构体（`FetchPassParams`、`RemoteFetchParams`、`MarkerWriteParams`）消除超长参数列表与 `#[allow(clippy::too_many_arguments)]`。

### 阶段 6：管理后台、CLI 与入口程序（`rk-admin-http`、`rk-cli`、`rk-server`）
- **`rk-admin-http`**：将 1,720 行 `src/lib.rs` 拆分为 `{lib,dto,auth}.rs` 与 `handlers/{mod,health,topics,messages,groups,cluster}.rs` + `tests/admin_http.rs`；统一调用 `broker.config.redacted()`、`broker.purge_local_partition()` 与 `broker.preview_committed_messages()`。
- **`rk-cli` & `rk-server`**：将 935 行 `src/lib.rs` 拆分为 `{lib,args,client}.rs` 与 `commands/{mod,start,topic,group,cluster,config,perf}.rs` + `tests/cli_e2e.rs`；引入强类型 `CliOutput::{Text(String), Silent}` 替代 `"stopped"` 魔法字符串；统一使用 `Config::redacted()` 与 `rk_common::clock::system_now_ms()`。

---

## 四、审核过程中发现并修复的真实缺陷清单

| 所属 Crate | 缺陷现象与根因 | 修复方案与回归验证 |
| :--- | :--- | :--- |
| **`rk-common`** | `MemoryBudget::units_for(0)` 返回 `1`，0 字节请求误扣配额；`IsolationLevel::from_i8` 对非法值静默回退 | 修正 `units_for(0) == 0`；改为严格 `TryFrom<i8>` 与显式 `From`，新增单测覆盖 |
| **`rk-config`** | TOML 中仅配置部分 `[security]` 字段时丢失默认 `super_users`（`["User:admin"]`） | 补齐 serde 字段级默认值，新增回归单测 |
| **`rk-protocol-gen`** | 注释剥离按字节切片存在多字节 UTF-8 风险，且缺少关键字转义与标签长度上限校验 | 改用字符安全扫描、补全关键字转义、`VersionRange::parse` 严格解析与 `u32::try_from` 长度校验 |
| **`rk-protocol`** | `patch_validated_batch` 对截断缓冲区缺少边界校验，可能触发切片 Panic | 补齐显式长度边界检查并返回协议错误，新增单测覆盖 |
| **`rk-replication`** | `sync_metadata` 状态同步不完整，且新 Leader 在未知 ISR Follower 偏移时高水位计算偏乐观 | 修复 `sync_metadata` epoch/HW/LSO 更新，未知 Follower 偏移采取保守 HW 计算 |
| **`rk-metadata`** | 负 `replication_factor` 存在整数回绕风险；`UnregisterController` 未妥善轮换副本/控制器归属 | 显式校验负副本因子，完善 `UnregisterController` 保护并新增集成回归测试 |
| **`rk-raft`** | WAL `vote`/`committed`/`purge` 存在先改内存后落盘窗口 | 全部改为先原子落盘持久化再推进内存状态 |
| **`rk-storage`** | `PosixIo` FD 缓存关闭时未清理 LRU 节点且未递增 `invalidation_gen`；`GlobalHotTailBudget::release` 存在下溢风险且 `hot_tail.rs` 含 `.unwrap()`；`TxnIndex` 先改内存后写盘；`Log::flush` 中途 `EIO` 会丢弃剩余 `pending_sealed_flush`；`mark_partition_offline`/`mark_dir_offline` 未持 `lifecycle_lock` 且失败迁移遗留孤儿目录；S3 分层存储忽略非法 CA 证书与畸形 HTTP 状态行 | 统一泛型 `FdCache<V>` 修正 LRU 与代际号；改用饱和 CAS 释放并消除 `.unwrap()`；`TxnIndex` 改为 persist-before-mutate；`flush` 失败保留未刷段队列并修正检查点回滚；补齐目录生命周期锁、关闭句柄与失败清理；S3 改为 Fail-Fast 校验，全部补充回归测试 |
| **`rk-coordinator`** | `GroupCoordinator` 残留死字段 `offsets` 遮蔽真实已提交位点，导致 Admin HTTP `/api/v1/groups` 始终返回空位点与 `0` Lag；`expire_classic_members` 在 Leader 过期时残留失效 `leader_id`；`ShareCoordinator` 接受 `member_epoch < -1` 且存在 `.unwrap()` | 删除死字段统一位点读取来源；Leader 过期自动重新指定；拒绝非法 `member_epoch < -1` 并消除 `.unwrap()`，配套 HTTP 与协调器回归测试 |
| **`rk-security`** | `QuotaManager` 未拦截 `NaN`/`<= 0.0` 速率；SCRAM 未拒绝非 SCRAM 机制、缺未知用户恒定时间校验且 `Debug` 输出明文凭据；`jwks.rs` 验证失败触发双倍刷新且未拦截缺失 EC/OKP 坐标；`kerberos.rs` 含 8 处 `.unwrap()` 并使用 `trim_start_matches("User:")` 误剥离用户名首字母 `U`/`s`/`e`/`r`/`:` | 强化配额数值校验与默认回退；统一 SCRAM-256/512、脱敏 `Debug` 与防枚举校验；修复 JWKS 双刷新并 Fail-Fast 坐标校验；清除 Kerberos 全部 `.unwrap()` 并改用 `strip_prefix("User:")` |
| **`rk-broker`** | `Heartbeat` / `LeaveGroup` / `ConsumerGroupHeartbeat` 缺失 `ensure_is_coordinator` 校验；`handle_fetch` 第二返回分支漏记 `bytes_out_total`、配额限流与 `node_endpoints`；`dispatcher/streams.rs` 序列化失败静默返回 `ErrorCode::None`；`ShareFetch` 吞掉状态持久化错误；`delegation token` 误用 `trim_start_matches("User:")`；`Broker::shutdown()` 超时分支未 `abort()` 后台任务且 TLS 初始化含 4 处 `.unwrap()`；`replication_task.rs` 截断分支存在写锁守卫跨越重入自死锁风险 | 全部 3 个组接口补齐异步 `ensure_is_coordinator`；合并 `finalize_fetch_response` 统一记账/限流/端点返回；`streams.rs` 记录错误并返回 `UnknownServerError`；记录 Share 持久化失败告警；改用 `strip_prefix("User:")`；修复超时任务取消与 `build_tls_pair` 无 Panic 构造；所有截断写锁守卫显式提前释放再重建生产者状态 |
| **`rk-admin-http`** | `api_delete_topic` 仅删存储未清理 `leader_states`/`producer_states`/`purgatory` 运行态；`api_preview_messages` 吞掉存储/解码错误返回不完整 `200 OK` | 统一调用 `broker.purge_local_partition(&tp)` 与 `broker.preview_committed_messages()`，错误显式返回 HTTP `500` |
| **`rk-cli`** | `rustkafka config` 手工脱敏遗漏 `oauth_jwks_endpoint_url` 与 `s3_endpoint` 内嵌账号密码 | 统一改为 `Config::redacted()` 并扩展 CLI 端到端脱敏断言 |

---

## 五、全量门禁实测验证记录

| 验证门禁 | 执行命令 | 实测结果 |
| :--- | :--- | :--- |
| **代码格式统一检查** | `cargo fmt --all -- --check` | ✅ **PASS**（按 `rustfmt.toml` 零差异） |
| **Clippy 静态零警告** | `cargo clippy --locked --workspace --all-targets -- -D warnings` | ✅ **PASS**（0 warnings，0 `unsafe`） |
| **默认句柄限制全仓测试（macOS `256`）** | `ulimit -n && cargo test --workspace --locked` | ✅ **PASS**（**146 / 146** 全通过：60 单测 + 86 集成，0 失败） |
| **高句柄限制全仓二次回归（`4096`）** | `ulimit -n 4096 && cargo test --workspace --locked` | ✅ **PASS**（**146 / 146** 全通过，0 失败） |
| **Release 二进制构建与体检** | `cargo build --release --locked --bin rustkafka && ./target/release/rustkafka --version && ./target/release/rustkafka doctor` | ✅ **PASS**（`rustkafka 0.1.9`，`doctor` 全部 `[OK]`） |
| **官网 TypeScript & Vite 构建** | `cd website && npm run build` | ✅ **PASS**（`tsc --noEmit && vite build` 构建通过） |

### 各 Crate 自动化测试明细（146 / 146 PASS）

| Crate | 单元测试（`src/`） | 集成测试（`tests/`） | 合计 |
| :--- | :---: | :---: | :---: |
| `rk-common` | 14 | 0 | **14** |
| `rk-config` | 10 | 0 | **10** |
| `rk-protocol-gen` | 4 | 0 | **4** |
| `rk-protocol` | 16 | 4 | **20** |
| `rk-storage` | 1 | 20 | **21** |
| `rk-metadata` | 0 | 5 | **5** |
| `rk-raft` | 4 | 3 | **7** |
| `rk-replication` | 4 | 0 | **4** |
| `rk-coordinator` | 0 | 10 | **10** |
| `rk-security` | 0 | 7 | **7** |
| `rk-broker` | 7 | 28（7 个独立测试目标） | **35** |
| `rk-admin-http` | 0 | 7 | **7** |
| `rk-cli` | 0 | 2 | **2** |
| `rk-server` | 0（Release CLI 冒烟验证） | 0 | **0** |
| **总计** | **60** | **86** | **146** |
