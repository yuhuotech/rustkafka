import hashlib
import os
import time
import uuid
import pytest
from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    OFFSET_BEGINNING,
    Producer,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewPartitions,
    NewTopic,
    ResourceType,
)


BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:29092")
ENABLE_KIP848 = os.environ.get("ENABLE_KIP848", "false").lower() == "true"
RUN_ID = f"py-{uuid.uuid4().hex[:8]}"


def _topic(name: str) -> str:
    return f"{RUN_ID}-{name}"


@pytest.fixture(scope="module")
def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def _create_topic(admin: AdminClient, name: str, num_partitions: int = 3, config: dict | None = None):
    nt = NewTopic(name, num_partitions=num_partitions, replication_factor=1, config=config or {})
    fs = admin.create_topics([nt])
    fs[name].result(timeout=15)
    for _ in range(30):
        md = admin.list_topics(topic=name, timeout=5)
        if name in md.topics and len(md.topics[name].partitions) == num_partitions:
            return
        time.sleep(0.1)


def _delete_topic_quiet(admin: AdminClient, name: str):
    try:
        fs = admin.delete_topics([name])
        fs[name].result(timeout=10)
    except Exception:
        pass


def _poll_n(consumer: Consumer, expected: int, timeout_s: float = 15.0):
    out = []
    deadline = time.time() + timeout_s
    while len(out) < expected and time.time() < deadline:
        msg = consumer.poll(0.25)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise AssertionError(f"consumer error: {msg.error()}")
        out.append(msg)
    return out


def test_01_cluster_metadata_and_describe_cluster(admin: AdminClient):
    md = admin.list_topics(timeout=10)
    assert len(md.brokers) >= 1
    desc = admin.describe_cluster().result(timeout=10)
    assert desc.cluster_id
    assert len(desc.nodes) >= 1
    assert desc.controller is not None


def test_02_topic_lifecycle_scale_and_configs(admin: AdminClient):
    t = _topic("lifecycle")
    _create_topic(admin, t, num_partitions=3, config={"retention.ms": "86400000"})
    try:
        # Duplicate topic fails with TOPIC_ALREADY_EXISTS
        fs_dup = admin.create_topics([NewTopic(t, num_partitions=3, replication_factor=1)])
        with pytest.raises(Exception) as exc:
            fs_dup[t].result(timeout=10)
        assert "TOPIC_ALREADY_EXISTS" in str(exc.value) or "already exists" in str(exc.value).lower()

        # Describe topic
        dt = admin.describe_topics(TopicCollection([t]))[t].result(timeout=10)
        assert len(dt.partitions) == 3

        # Scale partitions 3 -> 5
        admin.create_partitions([NewPartitions(t, 5)])[t].result(timeout=10)
        for _ in range(20):
            if len(admin.list_topics(topic=t, timeout=5).topics[t].partitions) == 5:
                break
            time.sleep(0.1)
        assert len(admin.list_topics(topic=t, timeout=5).topics[t].partitions) == 5

        # IncrementalAlterConfigs + DescribeConfigs (wait briefly for KRaft propagation)
        res = ConfigResource(
            ResourceType.TOPIC,
            t,
            incremental_configs=[ConfigEntry("retention.ms", "3600000", incremental_operation=AlterConfigOpType.SET)],
        )
        admin.incremental_alter_configs([res])[res].result(timeout=10)
        cfg_res = ConfigResource(ResourceType.TOPIC, t)
        actual = None
        for _ in range(30):
            described = admin.describe_configs([cfg_res])[cfg_res].result(timeout=10)
            actual = described["retention.ms"].value
            if actual == "3600000":
                break
            time.sleep(0.05)
        assert actual == "3600000"
    finally:
        _delete_topic_quiet(admin, t)


def test_03_produce_all_five_codecs_acks_headers_tombstones_and_seek(admin: AdminClient):
    t = _topic("codecs")
    _create_topic(admin, t, num_partitions=2)
    try:
        codecs = ["none", "gzip", "snappy", "lz4", "zstd"]
        base_ts_ms = int(time.time() * 1000) - 5000

        for idx, codec in enumerate(codecs):
            p = Producer({
                "bootstrap.servers": BOOTSTRAP,
                "compression.type": codec,
                "acks": "1" if idx == 0 else "all",
            })
            p.produce(
                t,
                partition=0,
                key=f"k-{codec}".encode(),
                value=f"v-{codec}".encode(),
                headers=[("codec", codec.encode()), ("lang", b"python")],
                timestamp=base_ts_ms + idx * 1000,
            )
            assert p.flush(10) == 0

        # acks=0 on partition 1 + tombstone (value=None) + null key on partition 0
        p0 = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "0", "enable.idempotence": False})
        p0.produce(t, partition=1, key=b"ff", value=b"ok")
        assert p0.flush(10) == 0

        pm = Producer({"bootstrap.servers": BOOTSTRAP})
        pm.produce(t, partition=0, key=b"tombstone", value=None)
        pm.produce(t, partition=0, key=None, value=b"nullkey-val")
        assert pm.flush(10) == 0

        cons = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-manual",
            "enable.auto.commit": False,
        })
        try:
            tp0 = TopicPartition(t, 0, OFFSET_BEGINNING)
            low, high = cons.get_watermark_offsets(TopicPartition(t, 0), timeout=10)
            assert low == 0 and high == 7

            # Timestamp lookup via offsets_for_times
            ts_res = cons.offsets_for_times([TopicPartition(t, 0, base_ts_ms + 2000)], timeout=10)
            assert ts_res[0].offset == 2

            cons.assign([tp0])
            msgs = _poll_n(cons, 7, 15.0)
            assert len(msgs) == 7
            for idx, codec in enumerate(codecs):
                assert msgs[idx].key() == f"k-{codec}".encode()
                assert msgs[idx].value() == f"v-{codec}".encode()
                hdrs = dict(msgs[idx].headers() or [])
                assert hdrs["codec"] == codec.encode()
                assert hdrs["lang"] == b"python"
            assert msgs[5].key() == b"tombstone" and msgs[5].value() is None
            assert msgs[6].key() is None and msgs[6].value() == b"nullkey-val"

            # Seek to specific offset 4
            cons.seek(TopicPartition(t, 0, 4))
            tail = _poll_n(cons, 3, 10.0)
            assert len(tail) == 3 and tail[0].offset() == 4
        finally:
            cons.close()
    finally:
        _delete_topic_quiet(admin, t)


def test_04_idempotent_producer(admin: AdminClient):
    t = _topic("idempotent")
    _create_topic(admin, t, num_partitions=2)
    try:
        p = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
        })
        for i in range(20):
            p.produce(t, partition=i % 2, key=f"ik-{i}".encode(), value=f"iv-{i}".encode())
        assert p.flush(15) == 0

        cons = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-idemp-r",
            "enable.auto.commit": False,
        })
        try:
            cons.assign([TopicPartition(t, 0, 0), TopicPartition(t, 1, 0)])
            got = _poll_n(cons, 20, 10.0)
            assert len(got) == 20
        finally:
            cons.close()
    finally:
        _delete_topic_quiet(admin, t)


def test_05_consumer_group_commit_resume_and_admin(admin: AdminClient):
    t = _topic("cg")
    grp = f"{RUN_ID}-grp"
    _create_topic(admin, t, num_partitions=3)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(9):
            p.produce(t, partition=i % 3, key=b"k", value=f"m-{i}".encode())
        assert p.flush(10) == 0

        c1 = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": grp,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
        })
        try:
            c1.subscribe([t])
            got1 = _poll_n(c1, 9, 15.0)
            assert len(got1) == 9
            c1.commit(asynchronous=False)

            groups = admin.list_consumer_groups().result(timeout=10)
            assert any(g.group_id == grp for g in groups.valid)
            desc = admin.describe_consumer_groups([grp])[grp].result(timeout=10)
            assert len(desc.members) == 1
        finally:
            c1.close()

        # Produce 3 new records and verify consumer 2 resumes cleanly
        for i in range(3):
            p.produce(t, partition=i, value=f"new-{i}".encode())
        assert p.flush(10) == 0

        c2 = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": grp,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
        })
        try:
            c2.subscribe([t])
            got2 = _poll_n(c2, 3, 15.0)
            assert len(got2) == 3
            assert all(m.value().startswith(b"new-") for m in got2)
            c2.commit(asynchronous=False)
        finally:
            c2.close()

        # List, Alter & Delete group
        offs = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(grp)])[grp].result(timeout=10)
        assert sum(tp.offset for tp in offs.topic_partitions) == 12
        admin.alter_consumer_group_offsets([
            ConsumerGroupTopicPartitions(grp, [TopicPartition(t, 0, 1)])
        ])[grp].result(timeout=10)
        admin.delete_consumer_groups([grp])[grp].result(timeout=10)
    finally:
        _delete_topic_quiet(admin, t)


def test_06_transactions_eos_commit_abort_read_committed(admin: AdminClient):
    t = _topic("txn")
    txn_id = f"{RUN_ID}-txn"
    cg = f"{RUN_ID}-txn-cg"
    _create_topic(admin, t, num_partitions=2)
    try:
        p = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": txn_id,
            "enable.idempotence": True,
            "acks": "all",
        })
        p.init_transactions(15.0)

        # Txn 1: Commit + transactional offset commit
        p.begin_transaction()
        p.produce(t, partition=0, key=b"ok1", value=b"tx-committed-1")
        p.produce(t, partition=1, key=b"ok2", value=b"tx-committed-p1")
        c_meta = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": cg})
        try:
            p.send_offsets_to_transaction([TopicPartition(t, 0, 1)], c_meta.consumer_group_metadata(), 10.0)
        finally:
            c_meta.close()
        p.commit_transaction(15.0)

        # Txn 2: Abort — must NOT be visible to read_committed
        p.begin_transaction()
        p.produce(t, partition=0, key=b"bad", value=b"tx-aborted-hidden")
        p.flush(10)
        p.abort_transaction(15.0)

        # Txn 3: Commit after abort
        p.begin_transaction()
        p.produce(t, partition=0, key=b"ok3", value=b"tx-committed-2")
        p.commit_transaction(15.0)

        cons = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-rc",
            "isolation.level": "read_committed",
            "enable.auto.commit": False,
        })
        try:
            cons.assign([TopicPartition(t, 0, 0)])
            got = _poll_n(cons, 2, 15.0)
            vals = [m.value() for m in got]
            assert vals == [b"tx-committed-1", b"tx-committed-2"]
        finally:
            cons.close()

        offs = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(cg)])[cg].result(timeout=10)
        p0_off = [tp.offset for tp in offs.topic_partitions if tp.topic == t and tp.partition == 0]
        assert p0_off == [1]
    finally:
        _delete_topic_quiet(admin, t)


def test_07_delete_records(admin: AdminClient):
    t = _topic("delrec")
    _create_topic(admin, t, num_partitions=1)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(5):
            p.produce(t, partition=0, value=f"r-{i}".encode())
        assert p.flush(10) == 0

        res = admin.delete_records([TopicPartition(t, 0, 3)])
        low_wm = res[TopicPartition(t, 0)].result(timeout=10)
        assert low_wm.low_watermark == 3

        cons = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"{RUN_ID}-dr"})
        try:
            low, high = cons.get_watermark_offsets(TopicPartition(t, 0), timeout=10)
            assert low == 3 and high == 5
        finally:
            cons.close()
    finally:
        _delete_topic_quiet(admin, t)


def _wait_assignment(consumer: Consumer, expected_count: int, timeout_s: float = 15.0):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        consumer.poll(0.1)
        if len(consumer.assignment()) == expected_count:
            return
    assert len(consumer.assignment()) == expected_count, (
        f"timed out waiting for {expected_count} partitions, got {consumer.assignment()}"
    )


def test_08_multi_consumer_live_rebalance_and_failover(admin: AdminClient):
    t = _topic("rebal")
    grp = f"{RUN_ID}-rebal-g"
    _create_topic(admin, t, num_partitions=4)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(8):
            p.produce(t, partition=i % 4, key=f"k-{i}".encode(), value=f"v-{i}".encode())
        assert p.flush(10) == 0

        cfg = {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": grp,
            "group.protocol": "classic",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "heartbeat.interval.ms": 500,
            "session.timeout.ms": 10000,
        }
        c1 = Consumer(cfg)
        try:
            c1.subscribe([t])
            _wait_assignment(c1, 4, 15.0)

            c2 = Consumer(cfg)
            try:
                c2.subscribe([t])
                deadline = time.time() + 15.0
                while time.time() < deadline:
                    c1.poll(0.1)
                    c2.poll(0.1)
                    a1 = c1.assignment()
                    a2 = c2.assignment()
                    if a1 and a2 and len(a1) + len(a2) == 4:
                        break
                a1 = {(tp.topic, tp.partition) for tp in c1.assignment()}
                a2 = {(tp.topic, tp.partition) for tp in c2.assignment()}
                assert a1 and a2, f"expected both consumers assigned, got a1={a1} a2={a2}"
                assert len(a1) + len(a2) == 4
                assert len(a1 | a2) == 4, "assignments across c1 and c2 must be disjoint"
            finally:
                c2.close()

            # c2 closed -> c1 must reclaim all 4 partitions
            _wait_assignment(c1, 4, 15.0)
            assert len(c1.assignment()) == 4
        finally:
            c1.close()

        admin.delete_consumer_groups([grp])[grp].result(timeout=10)
    finally:
        _delete_topic_quiet(admin, t)


def test_09_static_membership_pause_resume_and_latest_reset(admin: AdminClient):
    # Part A: Static membership (group.instance.id)
    t_static = _topic("static")
    grp_static = f"{RUN_ID}-static-g"
    inst_id = f"{RUN_ID}-inst-1"
    _create_topic(admin, t_static, num_partitions=2)

    # Part B: Pause/Resume + auto.offset.reset=latest + auto-commit
    t_pause = _topic("pause")
    _create_topic(admin, t_pause, num_partitions=1)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        p.produce(t_static, partition=0, key=b"sk0", value=b"sv0")
        p.produce(t_static, partition=1, key=b"sk1", value=b"sv1")
        assert p.flush(10) == 0

        scfg = {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": grp_static,
            "group.protocol": "classic",
            "group.instance.id": inst_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
        }
        c1 = Consumer(scfg)
        try:
            c1.subscribe([t_static])
            got = _poll_n(c1, 2, 15.0)
            assert len(got) == 2
            c1.commit(asynchronous=False)
            desc = admin.describe_consumer_groups([grp_static])[grp_static].result(timeout=10)
            assert len(desc.members) == 1
            assert desc.members[0].group_instance_id == inst_id
        finally:
            c1.close()

        p.produce(t_static, partition=0, key=b"sk2", value=b"sv2")
        assert p.flush(10) == 0

        c2 = Consumer(scfg)
        try:
            c2.subscribe([t_static])
            got2 = _poll_n(c2, 1, 15.0)
            assert len(got2) == 1 and got2[0].value() == b"sv2"
        finally:
            c2.close()

        # Part B: auto.offset.reset=latest + pause/resume
        p.produce(t_pause, partition=0, key=b"old", value=b"before-latest")
        assert p.flush(10) == 0

        cp = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-latest-g",
            "group.protocol": "classic",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 200,
            "session.timeout.ms": 10000,
        })
        try:
            cp.subscribe([t_pause])
            _wait_assignment(cp, 1, 15.0)
            # Poll briefly so librdkafka resolves OFFSET_END to 1 before we pause & produce
            for _ in range(5):
                cp.poll(0.1)

            tp0 = TopicPartition(t_pause, 0)
            cp.pause([tp0])

            p.produce(t_pause, partition=0, key=b"new", value=b"after-resume")
            assert p.flush(10) == 0

            # Must yield 0 records while paused
            for _ in range(4):
                m = cp.poll(0.1)
                assert m is None or m.error() is not None, f"received message while paused: {m.value()}"

            cp.resume([tp0])
            resumed = _poll_n(cp, 1, 10.0)
            assert len(resumed) == 1
            assert resumed[0].value() == b"after-resume"
        finally:
            cp.close()
    finally:
        _delete_topic_quiet(admin, t_static)
        _delete_topic_quiet(admin, t_pause)


def test_10_regex_topic_subscription(admin: AdminClient):
    t_a = _topic("pat-alpha")
    t_b = _topic("pat-beta")
    t_other = _topic("other-ignored")
    _create_topic(admin, t_a, num_partitions=1)
    _create_topic(admin, t_b, num_partitions=1)
    _create_topic(admin, t_other, num_partitions=1)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        p.produce(t_a, value=b"va")
        p.produce(t_b, value=b"vb")
        p.produce(t_other, value=b"vo")
        assert p.flush(10) == 0

        cons = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-pat-g",
            "group.protocol": "classic",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "topic.metadata.refresh.interval.ms": 500,
        })
        try:
            cons.subscribe([f"^{RUN_ID}-pat-.*"])
            got = _poll_n(cons, 2, 15.0)
            vals = {m.value() for m in got}
            assert vals == {b"va", b"vb"}
        finally:
            cons.close()
    finally:
        _delete_topic_quiet(admin, t_a)
        _delete_topic_quiet(admin, t_b)
        _delete_topic_quiet(admin, t_other)


def test_11_async_batched_and_large_payload_512kb(admin: AdminClient):
    t = _topic("large-batch")
    _create_topic(admin, t, num_partitions=2)
    try:
        # 1. 200 async batched messages with linger.ms + lz4 + delivery callbacks
        delivered = []
        errors = []

        def on_delivery(err, msg):
            if err is not None:
                errors.append(err)
            else:
                delivered.append((msg.partition(), msg.offset()))

        p = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "linger.ms": 10,
            "batch.size": 32768,
            "compression.type": "lz4",
            "message.max.bytes": 2097152,
        })
        for i in range(200):
            p.produce(t, partition=i % 2, key=f"bk-{i}".encode(), value=f"bv-{i}".encode(), on_delivery=on_delivery)
        assert p.flush(15) == 0
        assert not errors, f"delivery errors: {errors}"
        assert len(delivered) == 200

        # 2. 512KB binary payload exact SHA-256 verification
        large = bytes((i * 31 + 17) & 0xFF for i in range(512 * 1024))
        expected_sha = hashlib.sha256(large).hexdigest()
        p.produce(t, partition=0, key=b"big", value=large)
        assert p.flush(15) == 0

        cons = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-large-r",
            "enable.auto.commit": False,
            "max.partition.fetch.bytes": 2097152,
        })
        try:
            cons.assign([TopicPartition(t, 0, 100)])
            got = _poll_n(cons, 1, 10.0)
            assert len(got) == 1
            assert hashlib.sha256(got[0].value()).hexdigest() == expected_sha
        finally:
            cons.close()
    finally:
        _delete_topic_quiet(admin, t)


def test_12_transactional_zombie_fencing_and_boundary_errors(admin: AdminClient):
    t = _topic("zombie")
    txn_id = f"{RUN_ID}-ztx"
    _create_topic(admin, t, num_partitions=1)
    try:
        tx_cfg = {
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": txn_id,
            "enable.idempotence": True,
            "acks": "all",
        }
        zombie = Producer(tx_cfg)
        zombie.init_transactions(15.0)
        zombie.begin_transaction()
        zombie.produce(t, partition=0, key=b"zk", value=b"zv")
        assert zombie.flush(10) == 0

        # Active producer takes over same transactional.id -> fences zombie
        active = Producer(tx_cfg)
        active.init_transactions(15.0)
        active.begin_transaction()
        active.produce(t, partition=0, key=b"ak", value=b"av")
        active.commit_transaction(15.0)

        with pytest.raises(KafkaException) as zexc:
            zombie.commit_transaction(15.0)
        assert zexc.value.args[0].fatal() or "FENCED" in str(zexc.value).upper() or "INVALID_PRODUCER_EPOCH" in str(zexc.value).upper()

        # Boundary Error 1: invalid topic name
        fs_bad = admin.create_topics([NewTopic("bad topic!", num_partitions=1, replication_factor=1)])
        with pytest.raises(KafkaException) as bad_topic:
            fs_bad["bad topic!"].result(timeout=10)
        assert bad_topic.value.args[0].code() == KafkaError.TOPIC_EXCEPTION

        # Boundary Error 2: invalid partitions (cannot keep/shrink)
        fs_part = admin.create_partitions([NewPartitions(t, 1)])
        with pytest.raises(KafkaException) as bad_part:
            fs_part[t].result(timeout=10)
        assert bad_part.value.args[0].code() == KafkaError.INVALID_PARTITIONS

        # Boundary Error 3: delete active non-empty group fails with NON_EMPTY_GROUP
        active_grp = f"{RUN_ID}-active-g"
        c = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": active_grp,
            "group.protocol": "classic",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        try:
            c.subscribe([t])
            _wait_assignment(c, 1, 10.0)
            with pytest.raises(KafkaException) as non_empty:
                admin.delete_consumer_groups([active_grp])[active_grp].result(timeout=10)
            assert non_empty.value.args[0].code() == KafkaError.NON_EMPTY_GROUP
        finally:
            c.close()
        admin.delete_consumer_groups([active_grp])[active_grp].result(timeout=10)

        # Broker DescribeConfigs
        desc = admin.describe_cluster().result(timeout=10)
        broker_id = str(desc.nodes[0].id)
        broker_res = ConfigResource(ResourceType.BROKER, broker_id)
        bcfg = admin.describe_configs([broker_res])[broker_res].result(timeout=10)
        assert bcfg is not None
    finally:
        _delete_topic_quiet(admin, t)


def test_13_kip848_nextgen_consumer_group(admin: AdminClient):
    if not ENABLE_KIP848:
        pytest.skip("KIP-848 disabled for target broker")
    t = _topic("kip848")
    grp = f"{RUN_ID}-g848"
    _create_topic(admin, t, num_partitions=3)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(6):
            p.produce(t, partition=i % 3, key=f"k8-{i}".encode(), value=f"v8-{i}".encode())
        assert p.flush(10) == 0

        c = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": grp,
            "group.protocol": "consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        try:
            c.subscribe([t])
            got = _poll_n(c, 6, 15.0)
            assert len(got) == 6
            c.commit(asynchronous=False)
        finally:
            c.close()
    finally:
        _delete_topic_quiet(admin, t)


def test_14_kip848_multi_consumer_rebalance_and_failover(admin: AdminClient):
    if not ENABLE_KIP848:
        pytest.skip("KIP-848 disabled for target broker")
    t = _topic("k848-rebal")
    grp = f"{RUN_ID}-k848-rebal-g"
    _create_topic(admin, t, num_partitions=4)
    try:
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(8):
            p.produce(t, partition=i % 4, value=f"v-{i}".encode())
        assert p.flush(10) == 0

        cfg = {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": grp,
            "group.protocol": "consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        c1 = Consumer(cfg)
        try:
            c1.subscribe([t])
            _wait_assignment(c1, 4, 15.0)
            c2 = Consumer(cfg)
            try:
                c2.subscribe([t])
                deadline = time.time() + 20.0
                while time.time() < deadline:
                    c1.poll(0.1)
                    c2.poll(0.1)
                    a1, a2 = c1.assignment(), c2.assignment()
                    if a1 and a2 and len(a1) + len(a2) == 4:
                        break
                s1 = {tp.partition for tp in c1.assignment()}
                s2 = {tp.partition for tp in c2.assignment()}
                assert s1 and s2 and len(s1 | s2) == 4 and len(s1) + len(s2) == 4
            finally:
                c2.close()
            _wait_assignment(c1, 4, 20.0)
        finally:
            c1.close()
    finally:
        _delete_topic_quiet(admin, t)


def test_15_multi_topic_eos_and_read_uncommitted_vs_committed(admin: AdminClient):
    t1, t2 = _topic("eos1"), _topic("eos2")
    _create_topic(admin, t1, num_partitions=1)
    _create_topic(admin, t2, num_partitions=1)
    try:
        p = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": f"{RUN_ID}-mteos",
            "enable.idempotence": True,
            "acks": "all",
        })
        p.init_transactions(15.0)

        p.begin_transaction()
        p.produce(t1, partition=0, value=b"c1")
        p.produce(t2, partition=0, value=b"c2")
        p.commit_transaction(15.0)

        p.begin_transaction()
        p.produce(t1, partition=0, value=b"aborted-secret")
        p.flush(10)
        p.abort_transaction(15.0)

        p.begin_transaction()
        p.produce(t1, partition=0, value=b"c3")
        p.commit_transaction(15.0)

        # read_uncommitted sees aborted-secret
        ru = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-ru",
            "isolation.level": "read_uncommitted",
            "enable.auto.commit": False,
        })
        try:
            ru.assign([TopicPartition(t1, 0, 0)])
            vals_ru = [m.value() for m in _poll_n(ru, 3, 10.0)]
            assert vals_ru == [b"c1", b"aborted-secret", b"c3"]
        finally:
            ru.close()

        # read_committed filters aborted-secret
        rc = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-rc2",
            "isolation.level": "read_committed",
            "enable.auto.commit": False,
        })
        try:
            rc.assign([TopicPartition(t1, 0, 0)])
            vals_rc = [m.value() for m in _poll_n(rc, 2, 10.0)]
            assert vals_rc == [b"c1", b"c3"]
        finally:
            rc.close()
    finally:
        _delete_topic_quiet(admin, t1)
        _delete_topic_quiet(admin, t2)


def test_16_long_poll_message_limit_duplicate_headers_and_key_order(admin: AdminClient):
    import threading

    t = _topic("edge")
    _create_topic(admin, t, num_partitions=3, config={"max.message.bytes": "2048"})
    try:
        # 1. Oversized message rejected by broker
        err_seen = []
        p_big = Producer({"bootstrap.servers": BOOTSTRAP, "message.max.bytes": 1048576})
        p_big.produce(t, partition=0, value=b"X" * 8192, on_delivery=lambda err, _: err_seen.append(err))
        p_big.flush(10)
        assert err_seen and err_seen[0] is not None and err_seen[0].code() == KafkaError.MSG_SIZE_TOO_LARGE

        # 2. Long-poll wakeup (fetch.wait.max.ms=4000) wakes immediately when record arrives
        cons_lp = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{RUN_ID}-lp",
            "fetch.min.bytes": 1,
            "fetch.wait.max.ms": 4000,
            "enable.auto.commit": False,
        })
        try:
            cons_lp.assign([TopicPartition(t, 0, 0)])
            cons_lp.poll(0.05)

            def delayed_write():
                time.sleep(0.25)
                pw = Producer({"bootstrap.servers": BOOTSTRAP})
                pw.produce(t, partition=0, key=b"", value=b"", headers=[("h", b"1"), ("h", b"2")])
                pw.produce(t, partition=0, key=None, value=None)
                pw.flush(10)

            th = threading.Thread(target=delayed_write)
            t0 = time.time()
            th.start()
            got = _poll_n(cons_lp, 2, 5.0)
            elapsed = time.time() - t0
            th.join(5.0)
            assert len(got) == 2 and elapsed < 3.0
            assert got[0].key() == b"" and got[0].value() == b""
            assert got[0].headers() == [("h", b"1"), ("h", b"2")]
            assert got[1].key() is None and got[1].value() is None
        finally:
            cons_lp.close()

        # 3. Key-hash deterministic partitioning
        parts = set()
        pk = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(12):
            pk.produce(t, key=b"same-key", value=f"v-{i}".encode(), on_delivery=lambda e, m: parts.add(m.partition()) if not e else None)
        assert pk.flush(10) == 0
        assert len(parts) == 1
    finally:
        _delete_topic_quiet(admin, t)


def test_17_topic_id_describe_and_unknown_topic_error(admin: AdminClient):
    t = _topic("tid-unk")
    _create_topic(admin, t, num_partitions=2)
    try:
        dt = admin.describe_topics(TopicCollection([t]))[t].result(timeout=10)
        assert dt.topic_id is not None and str(dt.topic_id) != "00000000-0000-0000-0000-000000000000"

        missing = f"{RUN_ID}-nonexistent"
        with pytest.raises(KafkaException) as exc:
            admin.describe_topics(TopicCollection([missing]))[missing].result(timeout=10)
        assert exc.value.args[0].code() == KafkaError.UNKNOWN_TOPIC_OR_PART
    finally:
        _delete_topic_quiet(admin, t)
