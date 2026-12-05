import hashlib
import os
import threading
import time
import uuid
import pytest
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import ConfigResource, ConfigResourceType, NewPartitions, NewTopic
from kafka.errors import (
    InvalidPartitionsError,
    InvalidTopicError,
    NonEmptyGroupError,
    TopicAlreadyExistsError,
)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:29092")
RUN_ID = f"pyng-{uuid.uuid4().hex[:8]}"


def _topic(name: str) -> str:
    return f"{RUN_ID}-{name}"


@pytest.fixture(scope="module")
def admin() -> KafkaAdminClient:
    cli = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, request_timeout_ms=15000)
    yield cli
    cli.close()


def _create_topic(admin: KafkaAdminClient, name: str, num_partitions: int = 3, configs: dict | None = None):
    admin.create_topics([NewTopic(name=name, num_partitions=num_partitions, replication_factor=1, topic_configs=configs or {})])
    for _ in range(30):
        try:
            descs = admin.describe_topics([name])
            if descs and len(descs[0]["partitions"]) == num_partitions:
                return
        except Exception:
            pass
        time.sleep(0.1)


def _delete_quiet(admin: KafkaAdminClient, names: list[str]):
    try:
        admin.delete_topics(names)
    except Exception:
        pass


def _poll_n(consumer: KafkaConsumer, expected: int, timeout_s: float = 15.0):
    out = []
    deadline = time.time() + timeout_s
    while len(out) < expected and time.time() < deadline:
        batch = consumer.poll(timeout_ms=250)
        for recs in batch.values():
            out.extend(recs)
    return out


def test_01_metadata_topic_lifecycle_scale_and_configs(admin: KafkaAdminClient):
    cluster = admin.describe_cluster()
    assert cluster["cluster_id"]
    assert len(cluster["brokers"]) >= 1

    t = _topic("life")
    _create_topic(admin, t, num_partitions=3, configs={"retention.ms": "86400000"})
    try:
        with pytest.raises(TopicAlreadyExistsError):
            admin.create_topics([NewTopic(name=t, num_partitions=3, replication_factor=1)])

        assert t in admin.list_topics()
        desc = admin.describe_topics([t])
        assert len(desc[0]["partitions"]) == 3

        # Scale partitions 3 -> 5 (poll briefly for KRaft propagation)
        admin.create_partitions({t: NewPartitions(total_count=5)})
        pcount = 0
        for _ in range(30):
            pcount = len(admin.describe_topics([t])[0]["partitions"])
            if pcount == 5:
                break
            time.sleep(0.05)
        assert pcount == 5

        # AlterConfigs + DescribeConfigs
        admin.alter_configs([ConfigResource(ConfigResourceType.TOPIC, t, configs={"retention.ms": "3600000"})])
        actual = None
        for _ in range(30):
            cfgs = admin.describe_configs([ConfigResource(ConfigResourceType.TOPIC, t)])
            for entry in cfgs[0].resources[0][4]:
                if entry[0] == "retention.ms":
                    actual = entry[1]
                    break
            if actual == "3600000":
                break
            time.sleep(0.05)
        assert actual == "3600000"
    finally:
        _delete_quiet(admin, [t])


def test_02_produce_codecs_acks_headers_tombstones_and_empty(admin: KafkaAdminClient):
    t = _topic("codecs")
    _create_topic(admin, t, num_partitions=2)
    try:
        base_ts = int(time.time() * 1000) - 5000
        for idx, (codec, acks) in enumerate([(None, 1), ("gzip", "all")]):
            p = KafkaProducer(bootstrap_servers=BOOTSTRAP, compression_type=codec, acks=acks)
            try:
                p.send(
                    t,
                    partition=0,
                    key=f"k-{codec}".encode(),
                    value=f"v-{codec}".encode(),
                    headers=[("codec", str(codec).encode()), ("dup", b"1"), ("dup", b"2")],
                    timestamp_ms=base_ts + idx * 1000,
                ).get(timeout=10)
            finally:
                p.close()

        # acks=0 on partition 1 + tombstone + empty vs null on partition 0
        p0 = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks=0)
        try:
            p0.send(t, partition=1, key=b"ff", value=b"ok")
            p0.flush(timeout=10)
        finally:
            p0.close()

        pm = KafkaProducer(bootstrap_servers=BOOTSTRAP)
        try:
            pm.send(t, partition=0, key=b"tomb", value=None).get(timeout=10)
            pm.send(t, partition=0, key=b"", value=b"").get(timeout=10)
            pm.send(t, partition=0, key=None, value=b"nullkey").get(timeout=10)
        finally:
            pm.close()

        c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False)
        try:
            tp0 = TopicPartition(t, 0)
            c.assign([tp0])
            c.seek_to_beginning(tp0)
            got = _poll_n(c, 5, 10.0)
            assert len(got) == 5
            assert got[0].value == b"v-None" and got[0].headers == [("codec", b"None"), ("dup", b"1"), ("dup", b"2")]
            assert got[1].value == b"v-gzip"
            assert got[2].key == b"tomb" and got[2].value is None
            assert got[3].key == b"" and got[3].value == b""
            assert got[4].key is None and got[4].value == b"nullkey"
        finally:
            c.close()
    finally:
        _delete_quiet(admin, [t])


def test_03_manual_assign_seek_watermarks_and_offsets_for_times(admin: KafkaAdminClient):
    t = _topic("seek")
    _create_topic(admin, t, num_partitions=1)
    try:
        t1 = int(time.time() * 1000) - 3000
        p = KafkaProducer(bootstrap_servers=BOOTSTRAP)
        try:
            p.send(t, partition=0, value=b"v1", timestamp_ms=t1).get(timeout=10)
            p.send(t, partition=0, value=b"v2", timestamp_ms=t1 + 1000).get(timeout=10)
            p.send(t, partition=0, value=b"v3", timestamp_ms=t1 + 2000).get(timeout=10)
        finally:
            p.close()

        c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False)
        try:
            tp0 = TopicPartition(t, 0)
            c.assign([tp0])
            assert c.beginning_offsets([tp0])[tp0] == 0
            assert c.end_offsets([tp0])[tp0] == 3
            ts_map = c.offsets_for_times({tp0: t1 + 1000})
            assert ts_map[tp0].offset == 1

            c.seek(tp0, 1)
            got = _poll_n(c, 2, 10.0)
            assert [r.value for r in got] == [b"v2", b"v3"]
            c.seek_to_end(tp0)
            assert c.position(tp0) == 3
        finally:
            c.close()
    finally:
        _delete_quiet(admin, [t])


def test_04_consumer_group_commit_resume_and_admin(admin: KafkaAdminClient):
    t = _topic("cg")
    grp = f"{RUN_ID}-grp"
    _create_topic(admin, t, num_partitions=3)
    try:
        p = KafkaProducer(bootstrap_servers=BOOTSTRAP)
        try:
            for i in range(9):
                p.send(t, partition=i % 3, value=f"m-{i}".encode()).get(timeout=10)

            c1 = KafkaConsumer(
                t,
                bootstrap_servers=BOOTSTRAP,
                group_id=grp,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                session_timeout_ms=10000,
                heartbeat_interval_ms=500,
            )
            try:
                got1 = _poll_n(c1, 9, 15.0)
                assert len(got1) == 9
                c1.commit()
                groups = admin.list_consumer_groups()
                assert any(g[0] == grp for g in groups)
                desc = admin.describe_consumer_groups([grp])
                assert len(desc[0].members) == 1
            finally:
                c1.close()

            for i in range(3):
                p.send(t, partition=i, value=f"new-{i}".encode()).get(timeout=10)

            c2 = KafkaConsumer(
                t,
                bootstrap_servers=BOOTSTRAP,
                group_id=grp,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                session_timeout_ms=10000,
            )
            try:
                got2 = _poll_n(c2, 3, 15.0)
                assert len(got2) == 3 and all(r.value.startswith(b"new-") for r in got2)
                c2.commit()
            finally:
                c2.close()

            offs = admin.list_consumer_group_offsets(grp)
            assert sum(om.offset for om in offs.values()) == 12
            admin.delete_consumer_groups([grp])
        finally:
            p.close()
    finally:
        _delete_quiet(admin, [t])


def test_05_multi_consumer_live_rebalance_and_failover(admin: KafkaAdminClient):
    t = _topic("rebal")
    grp = f"{RUN_ID}-rebal-g"
    _create_topic(admin, t, num_partitions=4)
    try:
        kw = dict(
            bootstrap_servers=BOOTSTRAP,
            group_id=grp,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            session_timeout_ms=10000,
            heartbeat_interval_ms=500,
        )
        c1 = KafkaConsumer(**kw)
        c1.subscribe([t])
        stop1 = threading.Event()
        a1_ref = [set()]

        def poll_loop(cons, stop_ev, out_ref):
            try:
                while not stop_ev.is_set():
                    cons.poll(timeout_ms=100)
                    out_ref[0] = set(cons.assignment())
            finally:
                cons.close()

        t1 = threading.Thread(target=poll_loop, args=(c1, stop1, a1_ref), daemon=True)
        t1.start()
        try:
            dl = time.time() + 15.0
            while len(a1_ref[0]) != 4 and time.time() < dl:
                time.sleep(0.1)
            assert len(a1_ref[0]) == 4

            c2 = KafkaConsumer(**kw)
            c2.subscribe([t])
            stop2 = threading.Event()
            a2_ref = [set()]
            t2 = threading.Thread(target=poll_loop, args=(c2, stop2, a2_ref), daemon=True)
            t2.start()
            try:
                dl = time.time() + 20.0
                while time.time() < dl:
                    s1, s2 = a1_ref[0], a2_ref[0]
                    if s1 and s2 and len(s1) + len(s2) == 4 and len(s1 | s2) == 4:
                        break
                    time.sleep(0.1)
                s1, s2 = a1_ref[0], a2_ref[0]
                assert s1 and s2, f"expected split, got s1={s1} s2={s2}"
                assert len(s1) + len(s2) == 4 and len(s1 | s2) == 4
            finally:
                stop2.set()
                t2.join(timeout=10)

            dl = time.time() + 20.0
            while len(a1_ref[0]) != 4 and time.time() < dl:
                time.sleep(0.1)
            assert len(a1_ref[0]) == 4
        finally:
            stop1.set()
            t1.join(timeout=10)
        admin.delete_consumer_groups([grp])
    finally:
        _delete_quiet(admin, [t])


def test_06_pause_resume_latest_reset_and_regex_subscribe(admin: KafkaAdminClient):
    t_a = _topic("pat-alpha")
    t_b = _topic("pat-beta")
    t_other = _topic("other-ignored")
    _create_topic(admin, t_a, num_partitions=1)
    _create_topic(admin, t_b, num_partitions=1)
    _create_topic(admin, t_other, num_partitions=1)
    try:
        p = KafkaProducer(bootstrap_servers=BOOTSTRAP)
        try:
            p.send(t_a, partition=0, value=b"va").get(timeout=10)
            p.send(t_b, partition=0, value=b"vb").get(timeout=10)
            p.send(t_other, partition=0, value=b"vo").get(timeout=10)

            c_pat = KafkaConsumer(
                bootstrap_servers=BOOTSTRAP,
                group_id=f"{RUN_ID}-pat",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
            )
            try:
                c_pat.subscribe(pattern=f"^{RUN_ID}-pat-.*")
                got = _poll_n(c_pat, 2, 15.0)
                assert {r.value for r in got} == {b"va", b"vb"}
            finally:
                c_pat.close()

            # auto_offset_reset=latest + pause/resume
            c_lp = KafkaConsumer(
                t_a,
                bootstrap_servers=BOOTSTRAP,
                group_id=f"{RUN_ID}-latest",
                auto_offset_reset="latest",
                enable_auto_commit=False,
            )
            try:
                tp0 = TopicPartition(t_a, 0)
                dl = time.time() + 15.0
                while tp0 not in c_lp.assignment() and time.time() < dl:
                    c_lp.poll(timeout_ms=100)
                assert c_lp.position(tp0) == 1
                c_lp.pause(tp0)
                p.send(t_a, partition=0, value=b"after-resume").get(timeout=10)
                assert c_lp.poll(timeout_ms=400) == {}
                c_lp.resume(tp0)
                got_r = _poll_n(c_lp, 1, 10.0)
                assert len(got_r) == 1 and got_r[0].value == b"after-resume"
            finally:
                c_lp.close()
        finally:
            p.close()
    finally:
        _delete_quiet(admin, [t_a, t_b, t_other])


def test_07_async_batched_512kb_and_key_ordering(admin: KafkaAdminClient):
    t = _topic("large")
    _create_topic(admin, t, num_partitions=2)
    try:
        p = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            linger_ms=10,
            batch_size=32768,
            compression_type="gzip",
            max_request_size=2 * 1024 * 1024,
        )
        try:
            futs = [p.send(t, partition=i % 2, key=f"bk-{i}".encode(), value=f"bv-{i}".encode()) for i in range(200)]
            for f in futs:
                f.get(timeout=15)

            large = bytes((i * 31 + 17) & 0xFF for i in range(512 * 1024))
            want_sha = hashlib.sha256(large).hexdigest()
            md = p.send(t, partition=0, key=b"big", value=large).get(timeout=15)
            assert md.offset == 100

            parts = {p.send(t, key=b"sticky", value=f"k-{i}".encode()).get(timeout=10).partition for i in range(12)}
            assert len(parts) == 1
        finally:
            p.close()

        c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, max_partition_fetch_bytes=2 * 1024 * 1024, enable_auto_commit=False)
        try:
            tp0 = TopicPartition(t, 0)
            c.assign([tp0])
            c.seek(tp0, 100)
            got = _poll_n(c, 1, 10.0)
            assert len(got) == 1 and hashlib.sha256(got[0].value).hexdigest() == want_sha
        finally:
            c.close()
    finally:
        _delete_quiet(admin, [t])


def test_08_boundary_errors_and_broker_configs(admin: KafkaAdminClient):
    t = _topic("bounds")
    _create_topic(admin, t, num_partitions=1)
    try:
        with pytest.raises(InvalidTopicError):
            admin.create_topics([NewTopic(name="bad topic!", num_partitions=1, replication_factor=1)])

        with pytest.raises(InvalidPartitionsError):
            admin.create_partitions({t: NewPartitions(total_count=1)})

        active_grp = f"{RUN_ID}-active-g"
        c = KafkaConsumer(
            t,
            bootstrap_servers=BOOTSTRAP,
            group_id=active_grp,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        try:
            dl = time.time() + 10.0
            while not c.assignment() and time.time() < dl:
                c.poll(timeout_ms=100)
            assert c.assignment()
            del_res = admin.delete_consumer_groups([active_grp])
            assert any(err is NonEmptyGroupError for _, err in del_res), f"expected NonEmptyGroupError, got {del_res}"
        finally:
            c.close()
        admin.delete_consumer_groups([active_grp])

        cluster = admin.describe_cluster()
        bid = str(cluster["brokers"][0]["node_id"])
        bcfg = admin.describe_configs([ConfigResource(ConfigResourceType.BROKER, bid)])
        assert bcfg is not None
    finally:
        _delete_quiet(admin, [t])
