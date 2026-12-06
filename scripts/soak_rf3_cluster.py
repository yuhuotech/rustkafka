#!/usr/bin/env python3
"""
3-Node RF=3 acks=all (min.insync.replicas=2) Soak & SIGKILL Crash-Recovery Harness.

Supports two execution modes:
  1. --mode local-drill
     Spins up a real 3-node RustKafka cluster on 127.0.0.1 (RF=3, min.insync.replicas=2,
     racks az-a/az-b/az-c), runs concurrent mixed workloads (idempotent acks=all stream,
     EOS transactional commit/abort, compacted hot-key updates), injects real SIGKILL
     crashes against both a follower node and the active controller leader while writes
     are live, restarts killed nodes, and verifies 100% client-confirmed ledger parity
     and 0 EOS isolation leaks.
  2. --mode external --bootstrap h1:9092,h2:9092,h3:9092 --duration-secs 259200
     Runs the exact same RF=3 acks=all workload, periodic telemetry CSV capture, and
     end-of-run client-confirmed ledger / EOS / compaction parity verification against
     an external 3-host Linux cluster for 24-72h soak acceptance.
"""

from __future__ import annotations

import argparse
import bisect
import csv
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
import zlib
from typing import Any, Dict, List, Optional, Set, Tuple

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


class IntervalSet:
    """Memory-bounded sorted disjoint inclusive integer interval set [lo, hi].

    Keeps O(1) memory across 72-hour soak runs with hundreds of millions of
    mostly-contiguous sequence numbers instead of O(N) Python `set[int]`.
    """

    def __init__(self) -> None:
        self._starts: List[int] = []
        self._ends: List[int] = []
        self._count: int = 0

    def add(self, value: int) -> None:
        idx = bisect.bisect_right(self._starts, value)
        # Check if already covered by preceding interval
        if idx > 0 and self._ends[idx - 1] >= value:
            return
        merge_left = idx > 0 and self._ends[idx - 1] + 1 == value
        merge_right = idx < len(self._starts) and self._starts[idx] - 1 == value
        if merge_left and merge_right:
            self._ends[idx - 1] = self._ends[idx]
            del self._starts[idx]
            del self._ends[idx]
        elif merge_left:
            self._ends[idx - 1] = value
        elif merge_right:
            self._starts[idx] = value
        else:
            self._starts.insert(idx, value)
            self._ends.insert(idx, value)
        self._count += 1

    def __len__(self) -> int:
        return self._count

    def count_missing_from(self, other: "IntervalSet") -> int:
        """Returns number of integers in `self` that are NOT present in `other`."""
        missing = 0
        j = 0
        other_len = len(other._starts)
        for lo, hi in zip(self._starts, self._ends):
            cur = lo
            while j < other_len and other._ends[j] < cur:
                j += 1
            k = j
            while k < other_len and other._starts[k] <= hi:
                if other._starts[k] > cur:
                    missing += other._starts[k] - cur
                cur = max(cur, other._ends[k] + 1)
                if cur > hi:
                    break
                k += 1
            if cur <= hi:
                missing += hi - cur + 1
        return missing


def http_get_json(url: str, timeout: float = 2.0) -> Optional[Dict[str, Any]]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            if resp.status != 200:
                return None
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def rss_mb_for_pid(pid: Optional[int]) -> float:
    if not pid:
        return 0.0
    try:
        out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip()
        return round(int(out) / 1024.0, 2) if out else 0.0
    except Exception:
        return 0.0


class LocalThreeNodeCluster:
    def __init__(self, binary: str, work_dir: str, flush_policy: str, base_port: int = 40090) -> None:
        self.binary = binary
        self.work_dir = work_dir
        self.flush_policy = flush_policy
        self.nodes: Dict[int, Dict[str, Any]] = {}
        racks = {1: "az-a", 2: "az-b", 3: "az-c"}
        for nid in (1, 2, 3):
            kp = base_port + nid
            rp = base_port + 100 + nid
            hp = base_port - 10 + nid
            self.nodes[nid] = {
                "id": nid,
                "kafka_port": kp,
                "raft_port": rp,
                "http_port": hp,
                "rack": racks[nid],
                "data_dir": os.path.join(work_dir, f"data-node{nid}"),
                "config_path": os.path.join(work_dir, f"node{nid}.toml"),
                "log_path": os.path.join(work_dir, f"node{nid}.log"),
                "proc": None,
            }

        for nid, n in self.nodes.items():
            os.makedirs(n["data_dir"], exist_ok=True)
            seeds = [
                f"127.0.0.1:{self.nodes[peer]['raft_port']}"
                for peer in (1, 2, 3)
                if peer != nid
            ]
            # Node 1 bootstraps quorum; nodes 2 and 3 join node 1 (and include all peers).
            seed_toml = ", ".join(f'"{s}"' for s in (seeds if nid != 1 else []))
            cfg = f"""mode = "cluster"
node_id = {nid}
listen_addr = "127.0.0.1:{n['kafka_port']}"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:{n['raft_port']}"
http_addr = "127.0.0.1:{n['http_port']}"
rack = "{n['rack']}"
data_dirs = ["{n['data_dir']}"]
seed_nodes = [{seed_toml}]

[defaults]
num_partitions = 3
replication_factor = 3
min_insync_replicas = 2

[advanced]
flush_policy = "{self.flush_policy}"
replica_lag_time_max_ms = 2500
"""
            with open(n["config_path"], "w", encoding="utf-8") as f:
                f.write(cfg)

    @property
    def bootstrap(self) -> str:
        return ",".join(f"127.0.0.1:{self.nodes[nid]['kafka_port']}" for nid in (1, 2, 3))

    @property
    def http_urls(self) -> List[str]:
        return [f"http://127.0.0.1:{self.nodes[nid]['http_port']}" for nid in (1, 2, 3)]

    def start_node(self, nid: int, wait_ready_secs: float = 20.0) -> None:
        n = self.nodes[nid]
        if n["proc"] is not None and n["proc"].poll() is None:
            return
        log_f = open(n["log_path"], "a", encoding="utf-8")
        proc = subprocess.Popen(
            [self.binary, "start", "--config", n["config_path"]],
            stdout=log_f,
            stderr=subprocess.STDOUT,
        )
        n["proc"] = proc
        n["log_f"] = log_f
        deadline = time.monotonic() + wait_ready_secs
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"Node {nid} exited prematurely with rc={proc.returncode}")
            ready = http_get_json(f"http://127.0.0.1:{n['http_port']}/readyz", timeout=1.0)
            if ready and ready.get("ready") is True:
                return
            time.sleep(0.15)
        raise RuntimeError(f"Node {nid} did not become ready within {wait_ready_secs}s")

    def start_all(self) -> None:
        # Start node 1 first so initial Raft leader forms cleanly, then nodes 2 and 3.
        self.start_node(1)
        self.start_node(2)
        self.start_node(3)
        # Wait until metadata sees all 3 live brokers via Kafka AdminClient.
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            try:
                md = admin.list_topics(timeout=3)
                if len(md.brokers) == 3:
                    return
            except Exception:
                pass
            time.sleep(0.2)
        raise RuntimeError("Cluster did not converge to 3 active brokers")

    def kill_node(self, nid: int, sig: int = signal.SIGKILL) -> None:
        n = self.nodes[nid]
        proc = n.get("proc")
        if proc is not None and proc.poll() is None:
            os.kill(proc.pid, sig)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
        n["proc"] = None
        lf = n.get("log_f")
        if lf:
            try:
                lf.close()
            except Exception:
                pass
            n["log_f"] = None

    def current_controller_leader(self) -> Optional[int]:
        for nid in (1, 2, 3):
            ready = http_get_json(f"http://127.0.0.1:{self.nodes[nid]['http_port']}/readyz", timeout=1.0)
            if ready and ready.get("controller_leader"):
                return int(ready["controller_leader"])
        return None

    def wait_new_leader(self, exclude_nid: int, timeout_secs: float = 20.0) -> int:
        deadline = time.monotonic() + timeout_secs
        while time.monotonic() < deadline:
            for nid in (1, 2, 3):
                if nid == exclude_nid:
                    continue
                ready = http_get_json(
                    f"http://127.0.0.1:{self.nodes[nid]['http_port']}/readyz", timeout=1.0
                )
                if ready and ready.get("ready") and ready.get("controller_leader"):
                    leader = int(ready["controller_leader"])
                    if leader != exclude_nid:
                        return leader
            time.sleep(0.2)
        raise RuntimeError(f"Timed out waiting for leader failover away from node {exclude_nid}")

    def stop_all(self) -> None:
        for nid in (3, 2, 1):
            self.kill_node(nid, signal.SIGINT)
            lf = self.nodes[nid].get("log_f")
            if lf:
                try:
                    lf.close()
                except Exception:
                    pass


def make_stream_payload(seq: int, part: int, payload_bytes: int) -> bytes:
    pad_len = max(16, payload_bytes - 64)
    body = f"{seq}:{part}:" + ("x" * pad_len)
    crc = zlib.crc32(body.encode("ascii")) & 0xFFFFFFFF
    return f"{crc:08x}|{body}".encode("ascii")


def verify_stream_payload(raw: bytes) -> Tuple[bool, int, int]:
    try:
        text = raw.decode("ascii")
        crc_hex, body = text.split("|", 1)
        expected_crc = int(crc_hex, 16)
        actual_crc = zlib.crc32(body.encode("ascii")) & 0xFFFFFFFF
        if expected_crc != actual_crc:
            return False, -1, -1
        seq_s, part_s, _ = body.split(":", 2)
        return True, int(seq_s), int(part_s)
    except Exception:
        return False, -1, -1


def run_soak(args: argparse.Namespace) -> int:
    run_id = uuid.uuid4().hex[:8]
    out_dir = args.out_dir or tempfile.mkdtemp(prefix=f"rk-rf3-soak-{run_id}-")
    os.makedirs(out_dir, exist_ok=True)
    cleanup_dir = args.out_dir is None and not args.keep_workdir

    cluster: Optional[LocalThreeNodeCluster] = None
    try:
        if args.mode == "local-drill":
            cluster = LocalThreeNodeCluster(
                binary=args.binary,
                work_dir=out_dir,
                flush_policy=args.flush_policy,
                base_port=args.base_port,
            )
            print(
                f">>> [Init] Starting local 3-node RF=3 cluster (flush_policy={args.flush_policy}, "
                f"min.insync.replicas=2)..."
            )
            cluster.start_all()
            bootstrap = cluster.bootstrap
            http_urls = cluster.http_urls
        else:
            if not args.bootstrap:
                raise ValueError("--bootstrap is required in --mode external")
            bootstrap = args.bootstrap
            http_urls = [u.strip() for u in (args.http_urls or "").split(",") if u.strip()]

        topic_stream = f"soak-rf3-stream-{run_id}"
        topic_eos = f"soak-rf3-eos-{run_id}"
        topic_compact = f"soak-rf3-compact-{run_id}"
        stream_parts = 6
        eos_parts = 3
        compact_parts = 2

        admin = AdminClient({"bootstrap.servers": bootstrap})
        new_topics = [
            NewTopic(
                topic_stream,
                num_partitions=stream_parts,
                replication_factor=3,
                config={"min.insync.replicas": "2"},
            ),
            NewTopic(
                topic_eos,
                num_partitions=eos_parts,
                replication_factor=3,
                config={"min.insync.replicas": "2"},
            ),
            NewTopic(
                topic_compact,
                num_partitions=compact_parts,
                replication_factor=3,
                config={"min.insync.replicas": "2", "cleanup.policy": "compact"},
            ),
        ]
        for tname, fut in admin.create_topics(new_topics, request_timeout=20).items():
            fut.result(timeout=20)
        print(
            f">>> [Topics] Created RF=3 min.insync.replicas=2 topics: "
            f"{topic_stream} ({stream_parts}p), {topic_eos} ({eos_parts}p), {topic_compact} ({compact_parts}p)"
        )

        # Shared state guarded by lock
        lock = threading.Lock()
        stop_evt = threading.Event()

        confirmed_stream_seqs: Dict[int, IntervalSet] = {p: IntervalSet() for p in range(stream_parts)}
        stream_failed_deliveries = 0
        stream_latencies_ms: List[float] = []

        eos_committed_seqs = IntervalSet()
        eos_aborted_seqs = IntervalSet()
        eos_transient_retries = 0

        compact_latest: Dict[str, int] = {}
        compact_failed = 0

        fault_events: List[Dict[str, Any]] = []
        worker_fatal_errors: List[str] = []

        # Worker 1: High-rate idempotent acks=all stream producer
        def stream_worker() -> None:
            nonlocal stream_failed_deliveries
            prod = Producer(
                {
                    "bootstrap.servers": bootstrap,
                    "acks": "all",
                    "enable.idempotence": True,
                    "retries": 2147483647,
                    "delivery.timeout.ms": 30000,
                    "request.timeout.ms": 10000,
                    "linger.ms": 5,
                    "batch.num.messages": 200,
                }
            )
            seq = 0
            try:
                while not stop_evt.is_set():
                    part = seq % stream_parts
                    payload = make_stream_payload(seq, part, args.payload_bytes)
                    t_send = time.monotonic()

                    def _make_cb(s: int, p: int, ts: float):
                        def _cb(err, msg):
                            nonlocal stream_failed_deliveries
                            lat_ms = (time.monotonic() - ts) * 1000.0
                            with lock:
                                if err is None:
                                    confirmed_stream_seqs[p].add(s)
                                    if len(stream_latencies_ms) < 50000:
                                        stream_latencies_ms.append(lat_ms)
                                else:
                                    stream_failed_deliveries += 1

                        return _cb

                    while not stop_evt.is_set():
                        try:
                            prod.produce(
                                topic_stream,
                                partition=part,
                                key=f"k-{seq}".encode("ascii"),
                                value=payload,
                                on_delivery=_make_cb(seq, part, t_send),
                            )
                            break
                        except BufferError:
                            prod.poll(0.05)
                    prod.poll(0)
                    seq += 1
                    if args.stream_sleep_ms > 0:
                        time.sleep(args.stream_sleep_ms / 1000.0)
                prod.flush(35.0)
            except Exception as exc:
                worker_fatal_errors.append(f"stream_worker: {exc!r}")

        # Worker 2: EOS transactional commit/abort producer
        def eos_worker() -> None:
            nonlocal eos_transient_retries
            tx_id = f"soak-eos-tx-{run_id}"
            seq = 0
            prod: Optional[Producer] = None

            def _init_prod() -> Producer:
                p = Producer(
                    {
                        "bootstrap.servers": bootstrap,
                        "transactional.id": tx_id,
                        "acks": "all",
                        "enable.idempotence": True,
                        "transaction.timeout.ms": 15000,
                        "request.timeout.ms": 10000,
                    }
                )
                p.init_transactions(15.0)
                return p

            try:
                while not stop_evt.is_set():
                    try:
                        if prod is None:
                            prod = _init_prod()
                        prod.begin_transaction()
                        should_abort = (seq % 3 == 1)
                        part = seq % eos_parts
                        tag = "ABORT" if should_abort else "COMMIT"
                        prod.produce(
                            topic_eos,
                            partition=part,
                            key=f"eos-{seq}".encode("ascii"),
                            value=f"{tag}:{seq}".encode("ascii"),
                        )
                        prod.flush(15.0)
                        if should_abort:
                            prod.abort_transaction(15.0)
                            with lock:
                                eos_aborted_seqs.add(seq)
                        else:
                            prod.commit_transaction(15.0)
                            with lock:
                                eos_committed_seqs.add(seq)
                        seq += 1
                        time.sleep(0.08)
                    except Exception:
                        # During active controller/leader SIGKILL failover, an in-flight
                        # transaction may legitimately fail and be retried on a fresh session;
                        # critically, only seqs where commit_transaction() returned cleanly are
                        # added to eos_committed_seqs, and any aborted/failed txns must NEVER leak.
                        with lock:
                            eos_transient_retries += 1
                        prod = None
                        seq += 1
                        time.sleep(0.3)
            except Exception as exc:
                worker_fatal_errors.append(f"eos_worker: {exc!r}")

        # Worker 3: Compacted hot-key producer
        def compact_worker() -> None:
            nonlocal compact_failed
            prod = Producer(
                {
                    "bootstrap.servers": bootstrap,
                    "acks": "all",
                    "enable.idempotence": True,
                    "retries": 2147483647,
                    "delivery.timeout.ms": 30000,
                }
            )
            ver = 0
            try:
                while not stop_evt.is_set():
                    key_idx = ver % 64
                    key_s = f"hot-key-{key_idx:02d}"
                    part = key_idx % compact_parts
                    v = ver

                    def _make_cb(ks: str, vv: int):
                        def _cb(err, msg):
                            nonlocal compact_failed
                            with lock:
                                if err is None:
                                    if vv > compact_latest.get(ks, -1):
                                        compact_latest[ks] = vv
                                else:
                                    compact_failed += 1

                        return _cb

                    while not stop_evt.is_set():
                        try:
                            prod.produce(
                                topic_compact,
                                partition=part,
                                key=key_s.encode("ascii"),
                                value=str(v).encode("ascii"),
                                on_delivery=_make_cb(key_s, v),
                            )
                            break
                        except BufferError:
                            prod.poll(0.1)
                    prod.poll(0)
                    ver += 1
                    time.sleep(0.01)
                prod.flush(35.0)
            except Exception as exc:
                worker_fatal_errors.append(f"compact_worker: {exc!r}")

        threads = [
            threading.Thread(target=stream_worker, daemon=True),
            threading.Thread(target=eos_worker, daemon=True),
            threading.Thread(target=compact_worker, daemon=True),
        ]
        for t in threads:
            t.start()

        # Telemetry CSV + optional SIGKILL fault schedule
        metrics_csv = os.path.join(out_dir, "metrics.csv")
        start_ts = time.monotonic()
        end_ts = start_ts + args.duration_secs

        follower_fault_done = not (args.mode == "local-drill" and args.fault_injection)
        leader_fault_done = not (args.mode == "local-drill" and args.fault_injection)
        follower_fault_at = start_ts + max(4.0, args.duration_secs * 0.25)
        leader_fault_at = start_ts + max(12.0, args.duration_secs * 0.58)

        with open(metrics_csv, "w", newline="", encoding="utf-8") as cf:
            writer = csv.writer(cf)
            writer.writerow(
                [
                    "elapsed_secs",
                    "confirmed_stream",
                    "eos_committed",
                    "eos_aborted",
                    "compact_keys",
                    "controller_leader",
                    "node1_rss_mb",
                    "node2_rss_mb",
                    "node3_rss_mb",
                ]
            )
            while time.monotonic() < end_ts:
                now = time.monotonic()
                elapsed = round(now - start_ts, 2)

                # Fault 1: SIGKILL a follower while acks=all writes continue uninterrupted
                if not follower_fault_done and now >= follower_fault_at and cluster is not None:
                    follower_fault_done = True
                    leader_id = cluster.current_controller_leader() or 1
                    victim = next(nid for nid in (1, 2, 3) if nid != leader_id)
                    with lock:
                        before_cnt = sum(len(s) for s in confirmed_stream_seqs.values())
                    print(
                        f">>> [Fault 1 @ {elapsed}s] SIGKILL follower Node {victim} "
                        f"(leader=Node {leader_id}, confirmed_before={before_cnt})..."
                    )
                    cluster.kill_node(victim, signal.SIGKILL)
                    time.sleep(3.0)
                    with lock:
                        during_cnt = sum(len(s) for s in confirmed_stream_seqs.values())
                    print(
                        f"    [Fault 1] Writes continued under RF=3/minISR=2 while Node {victim} down "
                        f"(confirmed_during={during_cnt}, delta=+{during_cnt - before_cnt}). Restarting Node {victim}..."
                    )
                    t_rec = time.monotonic()
                    cluster.start_node(victim)
                    rec_s = round(time.monotonic() - t_rec, 2)
                    fault_events.append(
                        {
                            "fault": "follower_sigkill",
                            "victim_node": victim,
                            "leader_node": leader_id,
                            "writes_during_outage": during_cnt - before_cnt,
                            "recovery_secs": rec_s,
                        }
                    )
                    print(f"    [Fault 1] Node {victim} rejoined & READY in {rec_s}s.")

                # Fault 2: SIGKILL active controller leader -> Raft failover -> rejoin
                if not leader_fault_done and now >= leader_fault_at and cluster is not None:
                    leader_fault_done = True
                    victim = cluster.current_controller_leader() or 1
                    with lock:
                        before_cnt = sum(len(s) for s in confirmed_stream_seqs.values())
                    print(
                        f">>> [Fault 2 @ {elapsed}s] SIGKILL active controller leader Node {victim} "
                        f"(confirmed_before={before_cnt})..."
                    )
                    t_fo = time.monotonic()
                    cluster.kill_node(victim, signal.SIGKILL)
                    new_leader = cluster.wait_new_leader(exclude_nid=victim, timeout_secs=25.0)
                    fo_s = round(time.monotonic() - t_fo, 2)
                    time.sleep(4.0)
                    with lock:
                        after_fo_cnt = sum(len(s) for s in confirmed_stream_seqs.values())
                    print(
                        f"    [Fault 2] Failover -> Node {new_leader} in {fo_s}s; "
                        f"confirmed_after_failover={after_fo_cnt} (+{after_fo_cnt - before_cnt}). "
                        f"Restarting old leader Node {victim}..."
                    )
                    t_rec = time.monotonic()
                    cluster.start_node(victim)
                    rec_s = round(time.monotonic() - t_rec, 2)
                    fault_events.append(
                        {
                            "fault": "leader_sigkill",
                            "victim_node": victim,
                            "new_leader": new_leader,
                            "failover_secs": fo_s,
                            "writes_after_failover": after_fo_cnt - before_cnt,
                            "recovery_secs": rec_s,
                        }
                    )
                    print(f"    [Fault 2] Old leader Node {victim} rejoined & READY in {rec_s}s.")

                with lock:
                    c_stream = sum(len(s) for s in confirmed_stream_seqs.values())
                    c_eos_ok = len(eos_committed_seqs)
                    c_eos_ab = len(eos_aborted_seqs)
                    c_comp = len(compact_latest)
                leader = cluster.current_controller_leader() if cluster else None
                if leader is None and http_urls:
                    for u in http_urls:
                        ready = http_get_json(f"{u.rstrip('/')}/readyz", timeout=1.0)
                        if ready and ready.get("controller_leader"):
                            leader = int(ready["controller_leader"])
                            break
                if cluster is not None:
                    rss = [
                        rss_mb_for_pid(cluster.nodes[nid]["proc"].pid if cluster.nodes[nid]["proc"] else None)
                        for nid in (1, 2, 3)
                    ]
                else:
                    rss = []
                    for idx in range(3):
                        mb = 0.0
                        if idx < len(http_urls):
                            ov = http_get_json(f"{http_urls[idx].rstrip('/')}/api/v1/overview", timeout=1.0)
                            if ov and isinstance(ov.get("metrics"), dict):
                                mb = round(float(ov["metrics"].get("memory_allocated_bytes", 0)) / (1024.0 * 1024.0), 2)
                        rss.append(mb)
                writer.writerow([elapsed, c_stream, c_eos_ok, c_eos_ab, c_comp, leader, rss[0], rss[1], rss[2]])
                cf.flush()
                time.sleep(1.0)

        print(">>> [Drain] Stopping workload writers and flushing in-flight acks=all batches...")
        stop_evt.set()
        for t in threads:
            t.join(timeout=45.0)

        # Ensure all nodes are up & healthy before final parity scan
        if cluster is not None:
            for nid in (1, 2, 3):
                cluster.start_node(nid)
            time.sleep(1.0)

        # ---------------- FINAL INDEPENDENT PARITY VERIFICATION ----------------
        print(">>> [Verify] Scanning all 3 topics independently against client-confirmed ledgers...")

        # 1. Verify stream topic (0 lost confirmed messages, 0 CRC corruptions)
        observed_stream: Dict[int, IntervalSet] = {p: IntervalSet() for p in range(stream_parts)}
        stream_corrupted = 0
        stream_scanned = 0
        cons_stream = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"soak-verify-stream-{run_id}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            for p in range(stream_parts):
                low, high = cons_stream.get_watermark_offsets(
                    TopicPartition(topic_stream, p), timeout=15.0, cached=False
                )
                if low >= high:
                    continue
                cons_stream.assign([TopicPartition(topic_stream, p, low)])
                last_off = low - 1
                idle_since = time.monotonic()
                while last_off + 1 < high:
                    msg = cons_stream.poll(0.2)
                    if msg is None:
                        if time.monotonic() - idle_since >= 3.0:
                            break
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            break
                        raise RuntimeError(f"Verify stream error p={p}: {msg.error()}")
                    idle_since = time.monotonic()
                    ok, seq_n, part_n = verify_stream_payload(msg.value())
                    if not ok or part_n != p:
                        stream_corrupted += 1
                    else:
                        observed_stream[p].add(seq_n)
                    stream_scanned += 1
                    last_off = int(msg.offset())
        finally:
            cons_stream.close()

        lost_confirmed = 0
        for p in range(stream_parts):
            lost_confirmed += confirmed_stream_seqs[p].count_missing_from(observed_stream[p])

        # 2. Verify EOS topic with isolation.level=read_committed
        observed_eos_committed = IntervalSet()
        leaked_eos_aborted: Set[int] = set()
        cons_eos = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"soak-verify-eos-{run_id}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
                "auto.offset.reset": "earliest",
                "isolation.level": "read_committed",
            }
        )
        try:
            for p in range(eos_parts):
                low, high = cons_eos.get_watermark_offsets(
                    TopicPartition(topic_eos, p), timeout=15.0, cached=False
                )
                if low >= high:
                    continue
                cons_eos.assign([TopicPartition(topic_eos, p, low)])
                last_off = low - 1
                idle_since = time.monotonic()
                while last_off + 1 < high:
                    msg = cons_eos.poll(0.2)
                    if msg is None:
                        if time.monotonic() - idle_since >= 2.0:
                            break
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            break
                        raise RuntimeError(f"Verify EOS error p={p}: {msg.error()}")
                    idle_since = time.monotonic()
                    tag, seq_s = msg.value().decode("ascii").split(":", 1)
                    seq_n = int(seq_s)
                    if tag == "COMMIT":
                        observed_eos_committed.add(seq_n)
                    else:
                        leaked_eos_aborted.add(seq_n)
                    last_off = int(msg.offset())
        finally:
            cons_eos.close()

        eos_missing_committed = eos_committed_seqs.count_missing_from(observed_eos_committed)
        eos_leaked_aborted = len(leaked_eos_aborted)

        # 3. Verify Compacted topic (every key's latest observed version >= latest client-acked version)
        observed_compact: Dict[str, int] = {}
        cons_comp = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"soak-verify-compact-{run_id}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            for p in range(compact_parts):
                low, high = cons_comp.get_watermark_offsets(
                    TopicPartition(topic_compact, p), timeout=15.0, cached=False
                )
                if low >= high:
                    continue
                cons_comp.assign([TopicPartition(topic_compact, p, low)])
                last_off = low - 1
                idle_since = time.monotonic()
                while last_off + 1 < high:
                    msg = cons_comp.poll(0.2)
                    if msg is None:
                        if time.monotonic() - idle_since >= 2.0:
                            break
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            break
                        raise RuntimeError(f"Verify compact error p={p}: {msg.error()}")
                    idle_since = time.monotonic()
                    ks = msg.key().decode("ascii")
                    vv = int(msg.value().decode("ascii"))
                    observed_compact[ks] = vv
                    last_off = int(msg.offset())
        finally:
            cons_comp.close()

        compact_mismatches = 0
        for ks, expected_v in compact_latest.items():
            if observed_compact.get(ks, -1) < expected_v:
                compact_mismatches += 1

        lat_sorted = sorted(stream_latencies_ms)
        p50 = round(lat_sorted[len(lat_sorted) // 2], 2) if lat_sorted else 0.0
        p99 = round(lat_sorted[int(len(lat_sorted) * 0.99)], 2) if lat_sorted else 0.0
        total_confirmed_stream = sum(len(s) for s in confirmed_stream_seqs.values())

        passed = (
            not worker_fatal_errors
            and total_confirmed_stream > 0
            and len(eos_committed_seqs) > 0
            and len(eos_aborted_seqs) > 0
            and len(compact_latest) > 0
            and lost_confirmed == 0
            and stream_corrupted == 0
            and eos_missing_committed == 0
            and eos_leaked_aborted == 0
            and compact_mismatches == 0
        )

        summary = {
            "status": "PASS" if passed else "FAIL",
            "mode": args.mode,
            "duration_secs": args.duration_secs,
            "flush_policy": args.flush_policy if args.mode == "local-drill" else "external",
            "replication_factor": 3,
            "min_insync_replicas": 2,
            "acks": "all",
            "stream": {
                "confirmed_by_client": total_confirmed_stream,
                "scanned_on_cluster": stream_scanned,
                "lost_confirmed": lost_confirmed,
                "corrupted_crc": stream_corrupted,
                "failed_deliveries_unconfirmed": stream_failed_deliveries,
                "produce_p50_ms": p50,
                "produce_p99_ms": p99,
            },
            "eos": {
                "committed_confirmed": len(eos_committed_seqs),
                "aborted_confirmed": len(eos_aborted_seqs),
                "missing_committed": eos_missing_committed,
                "leaked_aborted": eos_leaked_aborted,
                "transient_failover_retries": eos_transient_retries,
            },
            "compacted": {
                "hot_keys_acked": len(compact_latest),
                "mismatches": compact_mismatches,
            },
            "fault_events": fault_events,
            "worker_fatal_errors": worker_fatal_errors,
            "metrics_csv": metrics_csv if not cleanup_dir else "(cleaned up)",
        }

        summary_path = os.path.join(out_dir, "summary.json")
        with open(summary_path, "w", encoding="utf-8") as sf:
            json.dump(summary, sf, indent=2, sort_keys=True)
        print(json.dumps(summary, indent=2, sort_keys=True))
        return 0 if passed else 1
    finally:
        if cluster is not None:
            cluster.stop_all()
        if cleanup_dir and os.path.exists(out_dir):
            shutil.rmtree(out_dir, ignore_errors=True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="3-Node RF=3 acks=all Soak & SIGKILL Crash-Recovery Harness"
    )
    p.add_argument("--mode", choices=["local-drill", "external"], default="local-drill")
    p.add_argument("--binary", default="./target/release/rustkafka")
    p.add_argument("--bootstrap", default=None, help="External 3-node bootstrap.servers")
    p.add_argument("--http-urls", default=None, help="Optional comma-separated HTTP URLs for external mode")
    p.add_argument("--duration-secs", type=int, default=35, help="Workload duration in seconds")
    p.add_argument("--payload-bytes", type=int, default=512, help="Stream record payload size in bytes")
    p.add_argument("--stream-sleep-ms", type=float, default=1.5, help="Pacing sleep between stream produces")
    p.add_argument(
        "--flush-policy",
        choices=["replicated-async", "periodic", "strict-sync"],
        default="replicated-async",
        help="Flush policy for local-drill mode (use strict-sync for power-loss equivalent fsync)",
    )
    p.add_argument("--fault-injection", action="store_true", help="Enable SIGKILL follower & leader injection")
    p.add_argument("--base-port", type=int, default=40090)
    p.add_argument("--out-dir", default=None, help="Persist logs, metrics.csv, and summary.json here")
    p.add_argument("--keep-workdir", action="store_true")
    return p.parse_args()


if __name__ == "__main__":
    sys.exit(run_soak(parse_args()))
