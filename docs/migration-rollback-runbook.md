# Apache Kafka → RustKafka 蓝绿迁移、一致性校验与回滚运维手册

## 1. 架构前提（为什么是双集群蓝绿，而不是原位混部）

RustKafka 的元数据控制器采用 **OpenRaft**，底层段日志与内部状态格式独立于 Apache Kafka KRaft，因此**不支持**把 RustKafka 节点直接加入现有 Apache Kafka KRaft Quorum 做原位滚动替换。

生产迁移采用标准的**双集群蓝绿（Blue-Green）+ 增量追平 + 反向回滚检查点**方案：
- 迁移工具：[scripts/kafka_blue_green_migrate.py](../scripts/kafka_blue_green_migrate.py)
- 本地双集群演练脚本：[scripts/run_migration_rollback_drill.sh](../scripts/run_migration_rollback_drill.sh)
- 协议基础：全部基于标准 Apache Kafka 线协议（`confluent-kafka` / `librdkafka`），因此**正向迁移（Apache Kafka 3.9–4.4 → RustKafka）与反向回滚（RustKafka → Apache Kafka）完全对称，共用同一套工具**。

---

## 2. 迁移前准备检查清单

1. **目标 RustKafka 集群就绪**：
   - 确认 3 节点以上（RF=3、`min.insync.replicas=2`）已上线，所有节点 `/readyz` 返回 `"ready": true`。
   - 若开启 SASL/SCRAM，先在目标集群预置相同用户名与密钥（Kafka 线协议不会明文导出 SCRAM 密码/盐值，`sync-metadata --check-scram` 会列出源集群 SCRAM 用户名单供逐一核对）。
2. **客户端连接参数文件**（可选，若启用 TLS / SASL）：
   - 准备 `src.properties` 与 `dst.properties`（标准 `key=value` 格式，例如 `security.protocol=SASL_SSL`、`sasl.mechanism=SCRAM-SHA-256`、`sasl.username=...`、`sasl.password=...`）。
3. **验证环境**：
   ```bash
   python3 -m venv tests/compat/python/.venv
   tests/compat/python/.venv/bin/pip install -r tests/compat/python/requirements.txt
   ```

---

## 3. 标准迁移步骤（零停机预同步 + 短窗切流）

设原 Apache Kafka 集群地址为 `SRC_BS`，新 RustKafka 集群地址为 `DST_BS`。

### Step 1：迁移元数据（Topic、分区数、非默认 Topic 配置、ACL）

```bash
PY=tests/compat/python/.venv/bin/python
$PY scripts/kafka_blue_green_migrate.py sync-metadata \
  --source "$SRC_BS" --target "$DST_BS" \
  --sync-acls --check-scram
```

> 若目标集群副本数需与源集群不同，可附加 `--replication-factor 3`。

### Step 2：全量数据镜像（保留分区号、Key、Value、Headers、Timestamp）

```bash
$PY scripts/kafka_blue_green_migrate.py mirror-data \
  --source "$SRC_BS" --target "$DST_BS" \
  --isolation-level read_committed \
  --checkpoint ./fwd-checkpoint.json
```

工具以 `acks=all` + `enable.idempotence=true` 写入目标集群，并将每个 `(topic, partition)` 的 `next_source_offset`、`next_target_offset` 与逐条 `source_offset -> target_offset` 映射原子落盘到 `./fwd-checkpoint.json`。

### Step 3：切流前增量追平（短写停窗）

1. 暂停源集群的生产者写入（对于事务型生产者，先等待在途事务提交/中止完成）。
2. 执行最后一次增量镜像（只复制上次 checkpoint 之后的新增记录）：
   ```bash
   $PY scripts/kafka_blue_green_migrate.py mirror-data \
     --source "$SRC_BS" --target "$DST_BS" \
     --checkpoint ./fwd-checkpoint.json
   ```
3. 同步所有业务 Consumer Group 的已提交位点（自动按 `offset_map` 翻译）：
   ```bash
   $PY scripts/kafka_blue_green_migrate.py sync-offsets \
     --source "$SRC_BS" --target "$DST_BS" \
     --checkpoint ./fwd-checkpoint.json
   ```

### Step 4：全量一致性校验（切流门禁）

```bash
$PY scripts/kafka_blue_green_migrate.py verify-parity \
  --source "$SRC_BS" --target "$DST_BS" \
  --require-acls --check-groups \
  --checkpoint ./fwd-checkpoint.json \
  --report ./parity-report.json
```

校验项（任一项不一致即返回非零退出码，禁止静默放行）：
1. Topic 列表与各 Topic 分区数一致；
2. 非默认 Topic 动态配置一致（如 `retention.ms`、`cleanup.policy`、`compression.type`）；
3. 源集群所有 ACL 均存在于目标集群；
4. 逐分区重扫两端全量数据，校验**消息条数**与**内容规范化 SHA-256 摘要（含 key、value、headers 与顺序）**完全一致；
5. 各业务消费组位点与 `offset_map` 映射结果完全一致。

### Step 5：生成反向回滚检查点并切流

在放量前**务必**从正向检查点生成反向检查点，记录切流瞬间两端的水位对齐点：

```bash
$PY scripts/kafka_blue_green_migrate.py init-reverse-checkpoint \
  --forward-checkpoint ./fwd-checkpoint.json \
  --out ./rev-checkpoint.json
```

随后将业务生产者与消费者的 `bootstrap.servers` 切换至 `DST_BS`（保留源集群 `SRC_BS` 处于只读待命状态直到观察期结束）。

---

## 4. 紧急回滚流程（RPO = 0，不丢失切流后写入的新消息）

若切流后观察期内发现异常，需将业务回退到原集群 `SRC_BS`：

1. **停止写入新集群 `DST_BS`**（暂停业务生产者）。
2. **仅增量回补切流后在 `DST_BS` 新写入的消息**（依赖 `rev-checkpoint.json`，不会重复回写历史数据）：
   ```bash
   $PY scripts/kafka_blue_green_migrate.py mirror-data \
     --source "$DST_BS" --target "$SRC_BS" \
     --checkpoint ./rev-checkpoint.json
   ```
3. **回同步切流期间消费组在 `DST_BS` 推进的位点**：
   ```bash
   $PY scripts/kafka_blue_green_migrate.py sync-offsets \
     --source "$DST_BS" --target "$SRC_BS" \
     --checkpoint ./rev-checkpoint.json
   ```
4. **回滚前双向校验（确认回滚后 RPO = 0）**：
   ```bash
   $PY scripts/kafka_blue_green_migrate.py verify-parity \
     --source "$DST_BS" --target "$SRC_BS" \
     --require-acls --check-groups \
     --checkpoint ./rev-checkpoint.json \
     --report ./rollback-parity-report.json
   ```
5. 校验输出 `"status": "PASS"` 后，将生产者与消费者切回 `SRC_BS`。

---

## 5. RPO / RTO 边界与已知限制

- **RPO**：在遵循“短写停窗 → 增量追平 → `verify-parity` PASS → 切流/回滚”流程的前提下，正向迁移与紧急回滚均达到 **RPO = 0**（本地双集群自动化演练已验证全量 + 增量 + 切流后回滚 205 条消息 100% SHA-256 一致）。
- **RTO**：取决于停写窗口内待追平的增量消息量与全量校验耗时；超大容量 Topic 建议在切流窗仅对增量区间做对账，或在放量前提前完成一轮全量 `verify-parity`。
- **已知边界**：
  - 事务型（EOS）生产者切流时须在源集群先完成在途事务并重建生产者实例，切流期间不应跨两个集群复用同一个进行中的事务。
  - SCRAM 凭据不可经 Kafka 协议反查明文密码，须由运维安全渠道在目标集群提前下发。
  - Compaction Topic 在两端独立压缩期间，若存在同 Key 旧版本被一端提前回收，需在 `verify-parity` 前保持两端相同的 `min.cleanable.dirty.ratio` 或在切流前对 compacted key 最终态做快照对比。

---

## 6. 本地自动化演练命令

```bash
bash scripts/run_migration_rollback_drill.sh
```
