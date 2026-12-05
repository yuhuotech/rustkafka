import base64
import hashlib
import hmac
import json
import os
import subprocess
import time
import uuid
import pytest
from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    Producer,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic


def _poll_n(consumer: Consumer, expected: int, timeout_s: float = 15.0):
    out = []
    deadline = time.time() + timeout_s
    while len(out) < expected and time.time() < deadline:
        m = consumer.poll(0.2)
        if m is None:
            continue
        if m.error():
            if m.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise AssertionError(f"consumer error: {m.error()}")
        out.append(m)
    return out


def _make_hs256_jwt(sub: str, secret: str, exp_offset_s: int = 3600) -> str:
    b64u = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
    hdr = b64u(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    pay = b64u(json.dumps({"sub": sub, "exp": int(time.time()) + exp_offset_s}).encode())
    sig = b64u(hmac.new(secret.encode(), f"{hdr}.{pay}".encode(), hashlib.sha256).digest())
    return f"{hdr}.{pay}.{sig}"


def test_sec_scram_acl_and_oauthbearer():
    bs = os.environ.get("SEC_SASL_BOOTSTRAP", "")
    if not bs:
        pytest.skip("SEC_SASL_BOOTSTRAP not set")

    # 1. SCRAM-SHA-256 (bob): sec-denied rejected with TOPIC_AUTHORIZATION_FAILED, sec-allowed succeeds
    bob_cfg = {
        "bootstrap.servers": bs,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": "bob",
        "sasl.password": "bobpass256",
    }
    denied_errs = []
    pb = Producer(bob_cfg)
    pb.produce("sec-denied", partition=0, value=b"blocked", on_delivery=lambda e, _: denied_errs.append(e))
    pb.flush(10)
    assert denied_errs and denied_errs[0] is not None and denied_errs[0].code() == KafkaError.TOPIC_AUTHORIZATION_FAILED

    pb.produce("sec-allowed", partition=0, value=b"py-scram256-ok")
    assert pb.flush(10) == 0

    # 2. SCRAM-SHA-512 (carol): sec-allowed succeeds
    carol_cfg = {
        "bootstrap.servers": bs,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": "carol",
        "sasl.password": "carolpass512",
    }
    pc = Producer(carol_cfg)
    pc.produce("sec-allowed", partition=0, value=b"py-scram512-ok")
    assert pc.flush(10) == 0

    # 3. OAUTHBEARER HS256 JWT: bad signature rejected, valid superuser JWT succeeds
    secret = os.environ.get("SEC_OAUTH_SECRET", "rustkafka-test-oauth-secret")
    bad_tok = _make_hs256_jwt("admin", "wrong-secret", 3600)
    bad_adm = AdminClient({
        "bootstrap.servers": bs,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "OAUTHBEARER",
        "oauth_cb": lambda _: (bad_tok, time.time() + 3600),
    })
    with pytest.raises(Exception):
        bad_adm.list_topics(timeout=3)

    good_tok = _make_hs256_jwt("admin", secret, 3600)
    po = Producer({
        "bootstrap.servers": bs,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "OAUTHBEARER",
        "oauth_cb": lambda _: (good_tok, time.time() + 3600),
    })
    po.produce("sec-allowed", partition=0, value=b"py-oauth-ok")
    assert po.flush(10) == 0


def test_sec_tls_and_mtls():
    bs = os.environ.get("SEC_TLS_BOOTSTRAP", "")
    ca = os.environ.get("SEC_CA_CERT", "")
    cert = os.environ.get("SEC_CLIENT_CERT", "")
    key = os.environ.get("SEC_CLIENT_KEY", "")
    if not bs or not ca:
        pytest.skip("SEC_TLS_BOOTSTRAP not set")

    # Without client cert when mTLS is enforced -> MUST fail
    if cert and key:
        no_client = AdminClient({
            "bootstrap.servers": bs,
            "security.protocol": "SSL",
            "ssl.ca.location": ca,
            "ssl.endpoint.identification.algorithm": "none",
        })
        with pytest.raises(Exception):
            no_client.list_topics(timeout=3)

    tls_cfg = {
        "bootstrap.servers": bs,
        "security.protocol": "SSL",
        "ssl.ca.location": ca,
        "ssl.endpoint.identification.algorithm": "none",
    }
    if cert and key:
        tls_cfg["ssl.certificate.location"] = cert
        tls_cfg["ssl.key.location"] = key

    t = f"py-mtls-{uuid.uuid4().hex[:6]}"
    adm = AdminClient(tls_cfg)
    adm.create_topics([NewTopic(t, 1, 1)])[t].result(timeout=10)
    p = Producer(tls_cfg)
    p.produce(t, partition=0, value=b"py-mtls-ok")
    assert p.flush(10) == 0

    c = Consumer({**tls_cfg, "group.id": f"cg-{t}", "enable.auto.commit": False})
    try:
        c.assign([TopicPartition(t, 0, 0)])
        got = _poll_n(c, 1, 10.0)
        assert len(got) == 1 and got[0].value() == b"py-mtls-ok"
    finally:
        c.close()


def test_durability_compaction_and_restart():
    bs = os.environ.get("DUR_BOOTSTRAP", "")
    restart_cmd = os.environ.get("DUR_RESTART_CMD", "")
    if not bs or not restart_cmd:
        pytest.skip("DUR_BOOTSTRAP / DUR_RESTART_CMD not set")

    adm = AdminClient({"bootstrap.servers": bs})

    # 1. Log Compaction (cleanup.policy=compact, delete.retention.ms=0)
    ct = f"compact-{uuid.uuid4().hex[:6]}"
    adm.create_topics([NewTopic(ct, 1, 1, config={"cleanup.policy": "compact", "delete.retention.ms": "0"})])[ct].result(timeout=10)
    p = Producer({"bootstrap.servers": bs})
    # Broker configured with small segment_size (4KB); produce duplicate keys + tombstone + padding to roll sealed segments
    p.produce(ct, partition=0, key=b"k1", value=b"v1-old-" + b"A" * 600)
    p.produce(ct, partition=0, key=b"k2", value=b"v2-drop-" + b"B" * 600)
    p.flush(10)
    p.produce(ct, partition=0, key=b"k1", value=b"v1-latest-" + b"C" * 600)
    p.produce(ct, partition=0, key=b"k2", value=None)
    p.flush(10)
    # Roll into fresh active segment so earlier segments are sealed and compacted
    for i in range(12):
        p.produce(ct, partition=0, key=f"pad-{i}".encode(), value=b"P" * 700)
        p.flush(10)

    # Wait up to 6s for background compaction to remove old k1=v1-old & tombstoned k2
    compacted_ok = False
    for _ in range(12):
        c = Consumer({"bootstrap.servers": bs, "group.id": f"cmp-{uuid.uuid4().hex[:6]}", "enable.auto.commit": False})
        try:
            low, high = c.get_watermark_offsets(TopicPartition(ct, 0), timeout=5)
            c.assign([TopicPartition(ct, 0, low)])
            msgs = []
            dl = time.time() + 1.5
            while time.time() < dl:
                m = c.poll(0.1)
                if m is None:
                    break
                if not m.error():
                    msgs.append((m.key(), m.value()))
            k1_vals = [v for k, v in msgs if k == b"k1"]
            k2_vals = [v for k, v in msgs if k == b"k2"]
            if len(k1_vals) == 1 and k1_vals[0].startswith(b"v1-latest-") and len(k2_vals) == 0:
                compacted_ok = True
                break
        finally:
            c.close()
        time.sleep(0.5)
    assert compacted_ok, "Log compaction did not deduplicate k1 and purge tombstoned k2 on sealed segments"

    # 2. Disk Persistence across full Broker STOP + RESTART on same data_dir
    dt = f"durable-{uuid.uuid4().hex[:6]}"
    dg = f"durable-grp-{uuid.uuid4().hex[:6]}"
    adm.create_topics([NewTopic(dt, 1, 1)])[dt].result(timeout=10)
    for i in range(5):
        p.produce(dt, partition=0, key=f"dk-{i}".encode(), value=f"dv-{i}".encode())
    assert p.flush(10) == 0

    c1 = Consumer({
        "bootstrap.servers": bs,
        "group.id": dg,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    try:
        c1.subscribe([dt])
        got1 = _poll_n(c1, 5, 10.0)
        assert len(got1) == 5
        c1.commit(asynchronous=False)
    finally:
        c1.close()

    # Stop and restart the broker process on the same data directory!
    subprocess.run(restart_cmd, shell=True, check=True)

    # Verify all 5 messages AND committed offset 5 survived restart!
    adm2 = AdminClient({"bootstrap.servers": bs})
    offs = adm2.list_consumer_group_offsets([ConsumerGroupTopicPartitions(dg)])[dg].result(timeout=10)
    p0_off = [tp.offset for tp in offs.topic_partitions if tp.topic == dt and tp.partition == 0]
    assert p0_off == [5], f"committed offset lost across restart: {p0_off}"

    c2 = Consumer({"bootstrap.servers": bs, "group.id": f"verify-{dg}", "enable.auto.commit": False})
    try:
        c2.assign([TopicPartition(dt, 0, 0)])
        got2 = _poll_n(c2, 5, 10.0)
        assert [m.value() for m in got2] == [f"dv-{i}".encode() for i in range(5)]
    finally:
        c2.close()


def test_cluster_3node_full_and_chaos_failover():
    bs = os.environ.get("CLUSTER_BOOTSTRAP", "")
    cluster_script = os.environ.get("CLUSTER_CONTROL_SCRIPT", "")
    if not bs:
        pytest.skip("CLUSTER_BOOTSTRAP not set")

    adm = AdminClient({"bootstrap.servers": bs})
    desc = adm.describe_cluster().result(timeout=10)
    assert len(desc.nodes) == 3, f"expected 3 brokers, got {desc.nodes}"

    t = f"py-c3-{uuid.uuid4().hex[:6]}"
    adm.create_topics([NewTopic(t, 6, 3, config={"min.insync.replicas": "2"})])[t].result(timeout=15)

    # Wait for all 6 partitions to have ISR=3 and leaders spread across all 3 brokers
    leaders = set()
    for _ in range(30):
        dt = adm.describe_topics(TopicCollection([t]))[t].result(timeout=10)
        leaders = {p.leader.id for p in dt.partitions}
        if len(leaders) == 3 and all(len(p.isr) == 3 for p in dt.partitions):
            break
        time.sleep(0.1)
    assert len(leaders) == 3, f"leaders not spread across 3 nodes: {leaders}"

    # Produce 30 acks=all records across all 6 partitions
    p = Producer({"bootstrap.servers": bs, "acks": "all", "enable.idempotence": True})
    for i in range(30):
        p.produce(t, partition=i % 6, key=f"pre-{i}".encode(), value=f"pre-v-{i}".encode())
    assert p.flush(15) == 0

    # Verify KIP-848 consumer group works across 3-node cluster
    c848 = Consumer({
        "bootstrap.servers": bs,
        "group.id": f"c3-k848-{t}",
        "group.protocol": "consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    try:
        c848.subscribe([t])
        got = _poll_n(c848, 30, 20.0)
        assert len(got) == 30
        c848.commit(asynchronous=False)
    finally:
        c848.close()

    # Cross-broker EOS transactions (commit + abort + read_committed)
    tx_t = f"py-c3-tx-{uuid.uuid4().hex[:6]}"
    adm.create_topics([NewTopic(tx_t, 6, 3, config={"min.insync.replicas": "2"})])[tx_t].result(timeout=15)
    time.sleep(0.2)
    txp = Producer({
        "bootstrap.servers": bs,
        "transactional.id": f"py-tx-{uuid.uuid4().hex[:6]}",
        "enable.idempotence": True,
        "acks": "all",
    })
    txp.init_transactions(15.0)
    txp.begin_transaction()
    for part in range(6):
        txp.produce(tx_t, partition=part, value=f"ok-{part}".encode())
    txp.commit_transaction(15.0)
    txp.begin_transaction()
    for part in range(6):
        txp.produce(tx_t, partition=part, value=f"aborted-{part}".encode())
    txp.flush(10)
    txp.abort_transaction(15.0)
    txp.begin_transaction()
    for part in range(6):
        txp.produce(tx_t, partition=part, value=f"ok2-{part}".encode())
    txp.commit_transaction(15.0)

    rc = Consumer({
        "bootstrap.servers": bs,
        "group.id": f"rc-{tx_t}",
        "isolation.level": "read_committed",
        "enable.auto.commit": False,
    })
    try:
        rc.assign([TopicPartition(tx_t, part, 0) for part in range(6)])
        got_tx = _poll_n(rc, 12, 15.0)
        assert len(got_tx) == 12
        assert all(not m.value().startswith(b"aborted-") for m in got_tx)
    finally:
        rc.close()

    # Real Chaos Failover Test: hard SIGKILL Node 3 -> automatic leader failover + ISR=2 + zero data loss -> restart Node 3 -> ISR=3!
    if cluster_script:
        subprocess.run([cluster_script, "kill-node", "3"], check=True)
        try:
            # Wait for automatic failover (node 3 fenced, no partition led by node 3, all partitions have ISR=2)
            failed_over = False
            for _ in range(40):
                dt = adm.describe_topics(TopicCollection([t]))[t].result(timeout=10)
                if all(p.leader.id in (1, 2) and len(p.isr) == 2 for p in dt.partitions):
                    failed_over = True
                    break
                time.sleep(0.25)
            assert failed_over, "Cluster did not automatically fail over partitions from killed Node 3"

            # Continue writing 30 NEW acks=all records while Node 3 is dead (min.insync.replicas=2 still satisfied!)
            p2 = Producer({"bootstrap.servers": bs, "acks": "all", "enable.idempotence": True})
            for i in range(30):
                p2.produce(t, partition=i % 6, key=f"post-{i}".encode(), value=f"post-v-{i}".encode())
            assert p2.flush(15) == 0

            # Verify ALL 60 records (30 pre-crash + 30 post-crash) are intact with ZERO data loss!
            cv = Consumer({"bootstrap.servers": bs, "group.id": f"failover-v-{t}", "enable.auto.commit": False})
            try:
                cv.assign([TopicPartition(t, part, 0) for part in range(6)])
                all60 = _poll_n(cv, 60, 15.0)
                assert len(all60) == 60
            finally:
                cv.close()
        finally:
            # Restart Node 3 and verify it rejoins cluster and catches up into ISR=3
            subprocess.run([cluster_script, "start-node", "3"], check=True)

        recovered = False
        for _ in range(40):
            dcl = adm.describe_cluster().result(timeout=10)
            dt = adm.describe_topics(TopicCollection([t]))[t].result(timeout=10)
            if len(dcl.nodes) == 3 and all(len(p.isr) == 3 for p in dt.partitions):
                recovered = True
                break
            time.sleep(0.25)
        assert recovered, "Restarted Node 3 did not rejoin cluster and catch up ISR=3"

        # Phase 2 Real Chaos: hard SIGKILL the active Raft Controller (Node 1)!
        # Verify Nodes 2 & 3 elect a new Controller, preserve committed KIP-848 offsets, keep accepting acks=all, and recover Node 1!
        bs_surv = "127.0.0.1:39093,127.0.0.1:39094"
        subprocess.run([cluster_script, "kill-node", "1"], check=True)
        try:
            adm2 = AdminClient({
                "bootstrap.servers": bs_surv,
                "topic.metadata.refresh.interval.ms": 1000,
            })
            ctrl_failed_over = False
            for _ in range(40):
                try:
                    adm2.list_topics(timeout=2.0)
                    dt = adm2.describe_topics(TopicCollection([t]), request_timeout=2.0)[t].result(timeout=3.0)
                    if all(p.leader.id in (2, 3) and len(p.isr) == 2 for p in dt.partitions):
                        ctrl_failed_over = True
                        break
                except Exception:
                    pass
                time.sleep(0.25)
            assert ctrl_failed_over, "Cluster did not elect new Controller and fail over from killed Node 1"

            # Verify consumer group offsets committed before Node 1 crash survived on new Controller!
            c_check = Consumer({"bootstrap.servers": bs_surv, "group.id": f"c3-k848-{t}", "enable.auto.commit": False})
            try:
                committed = c_check.committed([TopicPartition(t, part) for part in range(6)], timeout=10.0)
                total_committed = sum(tp.offset for tp in committed if tp.offset > 0)
                assert total_committed == 30, f"expected 30 committed offsets preserved after Controller SIGKILL, got {total_committed}"
            finally:
                c_check.close()

            # Continue writing 12 more acks=all records while original Controller Node 1 is dead
            p3 = Producer({"bootstrap.servers": bs_surv, "acks": "all", "enable.idempotence": True})
            for i in range(12):
                p3.produce(t, partition=i % 6, key=f"ctrl-kill-{i}".encode(), value=f"ctrl-kill-v-{i}".encode())
            assert p3.flush(15) == 0
        finally:
            subprocess.run([cluster_script, "start-node", "1"], check=True)

        recovered_ctrl = False
        adm_rec = AdminClient({
            "bootstrap.servers": bs_surv,
            "topic.metadata.refresh.interval.ms": 1000,
        })
        for _ in range(40):
            try:
                adm_rec.list_topics(timeout=2.0)
                dcl = adm_rec.describe_cluster(request_timeout=2.0).result(timeout=3.0)
                dt = adm_rec.describe_topics(TopicCollection([t]), request_timeout=2.0)[t].result(timeout=3.0)
                if len(dcl.nodes) == 3 and all(len(p.isr) == 3 for p in dt.partitions):
                    recovered_ctrl = True
                    break
            except Exception:
                pass
            time.sleep(0.25)
        assert recovered_ctrl, "Restarted Controller Node 1 did not rejoin cluster and catch up ISR=3"

    adm_clean = AdminClient({"bootstrap.servers": "127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094"})
    adm_clean.delete_topics([t, tx_t])
