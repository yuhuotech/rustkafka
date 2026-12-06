#!/usr/bin/env python3
"""
Kafka <-> RustKafka Blue-Green Migration, Parity Verification & Rollback CLI.

Uses standard Apache Kafka wire protocol (via confluent-kafka / librdkafka), so the
same commands work symmetrically for:
  - Apache Kafka 3.9-4.4 -> RustKafka (forward migration & delta catch-up)
  - RustKafka -> Apache Kafka 3.9-4.4 (post-cutover reverse-mirror & rollback)
  - RustKafka Cluster A <-> RustKafka Cluster B (cluster upgrade / drill)

Subcommands:
  sync-metadata   Copy user topics, non-default topic configs, and ACL bindings.
  mirror-data     Copy partition records preserving partition, key, value, headers,
                  and timestamp; supports incremental catch-up via checkpoint JSON.
  sync-offsets    Migrate consumer group committed offsets (translating via ledger map).
  verify-parity   Independently verify topic topology, configs, ACLs, per-partition
                  message counts & SHA-256 content digests, and group offsets.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from typing import Any, Dict, List, Optional, Sequence, Tuple

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AclBinding,
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    ConfigSource,
    NewTopic,
    ResourcePatternType,
    ResourceType,
)

INTERNAL_TOPIC_PREFIXES = ("__", "_schemas", "_confluent")


def parse_kv_file(path: Optional[str]) -> Dict[str, str]:
    cfg: Dict[str, str] = {}
    if not path:
        return cfg
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                raise ValueError(f"Invalid config line in {path}: {line!r}")
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip()
    return cfg


def client_config(bootstrap: str, extra_file: Optional[str] = None) -> Dict[str, Any]:
    cfg: Dict[str, Any] = {"bootstrap.servers": bootstrap}
    cfg.update(parse_kv_file(extra_file))
    return cfg


def is_user_topic(name: str, include_internal: bool = False) -> bool:
    if include_internal:
        return True
    return not any(name.startswith(p) for p in INTERNAL_TOPIC_PREFIXES)


def list_user_topics(
    admin: AdminClient,
    explicit_topics: Optional[Sequence[str]] = None,
    include_internal: bool = False,
) -> Dict[str, int]:
    md = admin.list_topics(timeout=15)
    selected = set(explicit_topics) if explicit_topics else None
    out: Dict[str, int] = {}
    for name, tmeta in sorted(md.topics.items()):
        if tmeta.error is not None:
            raise RuntimeError(f"Topic metadata error for {name}: {tmeta.error}")
        if selected is not None:
            if name not in selected:
                continue
        elif not is_user_topic(name, include_internal=include_internal):
            continue
        out[name] = len(tmeta.partitions)
    if selected is not None:
        missing = sorted(selected - set(out.keys()))
        if missing:
            raise RuntimeError(f"Requested topics not found on cluster: {missing}")
    return out


def fetch_non_default_topic_configs(
    admin: AdminClient, topics: Sequence[str]
) -> Dict[str, Dict[str, str]]:
    if not topics:
        return {}
    resources = [ConfigResource(ResourceType.TOPIC, t) for t in topics]
    futures = admin.describe_configs(resources, request_timeout=15)
    result: Dict[str, Dict[str, str]] = {}
    for res, fut in futures.items():
        entries = fut.result(timeout=15)
        overrides: Dict[str, str] = {}
        for k, entry in entries.items():
            # Keep dynamically configured / non-default topic overrides.
            if entry.is_read_only or entry.is_sensitive:
                continue
            if not entry.is_default or entry.source == ConfigSource.DYNAMIC_TOPIC_CONFIG:
                if entry.value is not None:
                    overrides[k] = str(entry.value)
        result[res.name] = overrides
    return result


def fetch_all_acls(admin: AdminClient) -> List[AclBinding]:
    flt = AclBindingFilter(
        ResourceType.ANY,
        None,
        ResourcePatternType.ANY,
        None,
        None,
        AclOperation.ANY,
        AclPermissionType.ANY,
    )
    fut = admin.describe_acls(flt, request_timeout=15)
    return list(fut.result(timeout=15))


def acl_tuple(b: AclBinding) -> Tuple[str, str, str, str, str, str, str]:
    return (
        str(b.restype),
        str(b.name),
        str(b.resource_pattern_type),
        str(b.principal),
        str(b.host),
        str(b.operation),
        str(b.permission_type),
    )


def record_digest_update(
    hasher: "hashlib._Hash",
    key: Optional[bytes],
    value: Optional[bytes],
    headers: Optional[List[Tuple[str, Optional[bytes]]]],
) -> None:
    def _feed_opt(b: Optional[bytes]) -> None:
        if b is None:
            hasher.update(b"\x00")
        else:
            hasher.update(b"\x01")
            hasher.update(len(b).to_bytes(8, "big"))
            hasher.update(b)

    _feed_opt(key)
    _feed_opt(value)
    hdrs = headers or []
    hasher.update(len(hdrs).to_bytes(4, "big"))
    for hk, hv in hdrs:
        hk_b = hk.encode("utf-8")
        hasher.update(len(hk_b).to_bytes(4, "big"))
        hasher.update(hk_b)
        _feed_opt(hv)


def get_watermarks(consumer: Consumer, topic: str, partition: int) -> Tuple[int, int]:
    low, high = consumer.get_watermark_offsets(
        TopicPartition(topic, partition), timeout=15.0, cached=False
    )
    return int(low), int(high)


def cmd_sync_metadata(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    src_admin = AdminClient(client_config(args.source, args.source_config))
    dst_admin = AdminClient(client_config(args.target, args.target_config))

    explicit = [t.strip() for t in args.topics.split(",") if t.strip()] if args.topics else None
    src_topics = list_user_topics(src_admin, explicit_topics=explicit)
    dst_topics = list_user_topics(dst_admin)
    src_configs = fetch_non_default_topic_configs(src_admin, sorted(src_topics.keys()))

    # Discover default RF on source partitions when no override is given.
    src_md = src_admin.list_topics(timeout=15)
    to_create: List[NewTopic] = []
    for name, num_parts in sorted(src_topics.items()):
        if name in dst_topics:
            if dst_topics[name] != num_parts:
                raise RuntimeError(
                    f"Partition count mismatch for existing target topic {name}: "
                    f"source={num_parts}, target={dst_topics[name]}"
                )
            continue
        if args.replication_factor is not None:
            rf = args.replication_factor
        else:
            pmeta = next(iter(src_md.topics[name].partitions.values()))
            rf = max(1, len(pmeta.replicas))
        to_create.append(
            NewTopic(
                topic=name,
                num_partitions=num_parts,
                replication_factor=rf,
                config=src_configs.get(name, {}),
            )
        )

    created_names: List[str] = []
    if to_create:
        futs = dst_admin.create_topics(to_create, request_timeout=15)
        for name, fut in futs.items():
            try:
                fut.result(timeout=15)
                created_names.append(name)
            except Exception as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    raise

    # Ensure topic configs match even for pre-existing topics on target.
    cfg_resources: List[ConfigResource] = []
    for name, overrides in sorted(src_configs.items()):
        if not overrides:
            continue
        entries = [
            ConfigEntry(k, v, incremental_operation=AlterConfigOpType.SET)
            for k, v in sorted(overrides.items())
        ]
        cfg_resources.append(ConfigResource(ResourceType.TOPIC, name, incremental_configs=entries))
    if cfg_resources:
        futs = dst_admin.incremental_alter_configs(cfg_resources, request_timeout=15)
        for res, fut in futs.items():
            fut.result(timeout=15)

    acls_synced = 0
    if args.sync_acls:
        src_acls = fetch_all_acls(src_admin)
        dst_acls_set = {acl_tuple(a) for a in fetch_all_acls(dst_admin)}
        missing_acls = [a for a in src_acls if acl_tuple(a) not in dst_acls_set]
        if missing_acls:
            futs = dst_admin.create_acls(missing_acls, request_timeout=15)
            for binding, fut in futs.items():
                fut.result(timeout=15)
                acls_synced += 1

    scram_users: List[str] = []
    if args.check_scram:
        try:
            futs = src_admin.describe_user_scram_credentials(request_timeout=10)
            if isinstance(futs, dict):
                scram_users = sorted(futs.keys())
            else:
                res = futs.result(timeout=10)
                scram_users = sorted(res.keys())
        except Exception:
            scram_users = []

    summary = {
        "action": "sync-metadata",
        "elapsed_secs": round(time.monotonic() - t0, 3),
        "topics_total": len(src_topics),
        "topics_created": created_names,
        "topic_configs_applied": {k: v for k, v in src_configs.items() if v},
        "acls_synced": acls_synced,
        "scram_users_detected": scram_users,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def cmd_mirror_data(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    src_admin = AdminClient(client_config(args.source, args.source_config))
    explicit = [t.strip() for t in args.topics.split(",") if t.strip()] if args.topics else None
    topics = list_user_topics(src_admin, explicit_topics=explicit)

    checkpoint: Dict[str, Any] = {"partitions": {}, "offset_map": {}}
    if args.checkpoint and os.path.exists(args.checkpoint):
        with open(args.checkpoint, "r", encoding="utf-8") as f:
            checkpoint = json.load(f)

    cons_cfg = client_config(args.source, args.source_config)
    cons_cfg.update(
        {
            "group.id": f"rk-bg-mirror-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "earliest",
            "isolation.level": args.isolation_level,
        }
    )
    prod_cfg = client_config(args.target, args.target_config)
    prod_cfg.update(
        {
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "batch.num.messages": 1000,
        }
    )

    consumer = Consumer(cons_cfg)
    producer = Producer(prod_cfg)

    total_copied = 0
    partition_stats: Dict[str, Dict[str, Any]] = {}
    delivery_errors: List[str] = []

    try:
        for topic, num_parts in sorted(topics.items()):
            for part in range(num_parts):
                tp_key = f"{topic}:{part}"
                low, high = get_watermarks(consumer, topic, part)
                saved_next = checkpoint.get("partitions", {}).get(tp_key, {}).get("next_source_offset")
                start_offset = max(low, int(saved_next)) if saved_next is not None else low

                if start_offset >= high:
                    partition_stats[tp_key] = {
                        "start_offset": start_offset,
                        "end_watermark": high,
                        "copied": 0,
                    }
                    continue

                consumer.assign([TopicPartition(topic, part, start_offset)])
                copied = 0
                last_src_offset = start_offset - 1
                part_offset_map: Dict[str, int] = checkpoint.setdefault("offset_map", {}).setdefault(
                    tp_key, {}
                )
                hasher = hashlib.sha256()

                def _make_cb(src_off: int):
                    def _cb(err, msg):
                        if err is not None:
                            delivery_errors.append(f"{tp_key}@{src_off}: {err}")
                        else:
                            part_offset_map[str(src_off)] = int(msg.offset())

                    return _cb

                idle_since = time.monotonic()
                reached_eof = False
                while last_src_offset + 1 < high:
                    msg = consumer.poll(0.2)
                    if msg is None:
                        if time.monotonic() - idle_since >= args.max_idle_secs:
                            break
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            reached_eof = True
                            break
                        raise RuntimeError(f"Consume error on {tp_key}: {msg.error()}")
                    if msg.topic() != topic or msg.partition() != part:
                        raise RuntimeError(
                            f"Unexpected record from {msg.topic()}:{msg.partition()} while mirroring {tp_key}"
                        )

                    src_off = int(msg.offset())
                    if src_off >= high:
                        reached_eof = True
                        break
                    idle_since = time.monotonic()
                    key = msg.key()
                    val = msg.value()
                    headers = msg.headers()
                    ts_type, ts_val = msg.timestamp()

                    produce_kwargs: Dict[str, Any] = {
                        "topic": topic,
                        "partition": part,
                        "key": key,
                        "value": val,
                        "headers": headers,
                        "on_delivery": _make_cb(src_off),
                    }
                    if ts_val is not None and ts_val > 0:
                        produce_kwargs["timestamp"] = int(ts_val)

                    while True:
                        try:
                            producer.produce(**produce_kwargs)
                            break
                        except BufferError:
                            producer.poll(0.05)

                    producer.poll(0)
                    record_digest_update(hasher, key, val, headers)
                    copied += 1
                    last_src_offset = src_off

                remaining = producer.flush(30.0)
                if remaining > 0:
                    raise RuntimeError(f"Timed out flushing {remaining} records for {tp_key}")
                if delivery_errors:
                    raise RuntimeError(f"Delivery errors during mirror: {delivery_errors[:5]}")
                if not reached_eof and last_src_offset + 1 < high:
                    raise RuntimeError(
                        f"Mirror stalled on {tp_key} at offset {last_src_offset} before watermark {high} "
                        f"without receiving PARTITION_EOF; refusing to advance checkpoint and skip records"
                    )

                total_copied += copied
                next_off = high
                prev_part_ckpt = checkpoint.get("partitions", {}).get(tp_key, {})
                prev_next_target = int(prev_part_ckpt.get("next_target_offset", 0))
                if part_offset_map:
                    next_target_off = max(prev_next_target, max(int(v) for v in part_offset_map.values()) + 1)
                else:
                    next_target_off = prev_next_target
                checkpoint.setdefault("partitions", {})[tp_key] = {
                    "next_source_offset": next_off,
                    "next_target_offset": next_target_off,
                    "last_copied_source_offset": last_src_offset,
                    "batch_copied": copied,
                    "batch_sha256": hasher.hexdigest(),
                }
                partition_stats[tp_key] = {
                    "start_offset": start_offset,
                    "end_watermark": high,
                    "copied": copied,
                    "next_source_offset": next_off,
                    "next_target_offset": next_target_off,
                }
    finally:
        consumer.close()

    if args.checkpoint:
        tmp = args.checkpoint + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(checkpoint, f, indent=2, sort_keys=True)
        os.replace(tmp, args.checkpoint)

    summary = {
        "action": "mirror-data",
        "elapsed_secs": round(time.monotonic() - t0, 3),
        "total_copied": total_copied,
        "partitions": partition_stats,
        "checkpoint": args.checkpoint,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def translate_offset(
    tp_key: str, src_committed: int, offset_map: Dict[str, Dict[str, int]]
) -> int:
    mapping = offset_map.get(tp_key)
    if not mapping:
        return src_committed
    # Committed offset points to the NEXT unread record. Find target offset after the
    # highest mapped source offset < src_committed.
    if str(src_committed) in mapping:
        return int(mapping[str(src_committed)])
    mapped_src = sorted(int(k) for k in mapping.keys())
    prev_keys = [k for k in mapped_src if k < src_committed]
    if prev_keys:
        best_prev = prev_keys[-1]
        return int(mapping[str(best_prev)]) + 1
    # src_committed precedes the earliest mirrored source offset (e.g. retention-trimmed low > 0):
    # clamp to the earliest mirrored destination offset so consumers never jump past target LEO.
    return int(mapping[str(mapped_src[0])])


def cmd_init_reverse_checkpoint(args: argparse.Namespace) -> int:
    with open(args.forward_checkpoint, "r", encoding="utf-8") as f:
        fwd = json.load(f)

    rev: Dict[str, Any] = {"partitions": {}, "offset_map": {}}
    for tp_key, pinfo in fwd.get("partitions", {}).items():
        rev["partitions"][tp_key] = {
            "next_source_offset": int(pinfo.get("next_target_offset", 0)),
            "next_target_offset": int(pinfo.get("next_source_offset", 0)),
            "last_copied_source_offset": int(pinfo.get("next_target_offset", 0)) - 1,
            "batch_copied": 0,
        }
    for tp_key, omap in fwd.get("offset_map", {}).items():
        rev["offset_map"][tp_key] = {str(dst_off): int(src_off) for src_off, dst_off in omap.items()}

    tmp = args.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(rev, f, indent=2, sort_keys=True)
    os.replace(tmp, args.out)
    print(
        json.dumps(
            {
                "action": "init-reverse-checkpoint",
                "partitions_seeded": len(rev["partitions"]),
                "out": args.out,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


def cmd_sync_offsets(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    src_admin = AdminClient(client_config(args.source, args.source_config))
    dst_admin = AdminClient(client_config(args.target, args.target_config))

    offset_map: Dict[str, Dict[str, int]] = {}
    if args.checkpoint and os.path.exists(args.checkpoint):
        with open(args.checkpoint, "r", encoding="utf-8") as f:
            offset_map = json.load(f).get("offset_map", {})

    if args.groups:
        group_ids = [g.strip() for g in args.groups.split(",") if g.strip()]
    else:
        listed = src_admin.list_consumer_groups(request_timeout=15).result(timeout=15)
        group_ids = sorted(
            g.group_id
            for g in listed.valid
            if not g.group_id.startswith("rk-bg-mirror-")
            and not g.group_id.startswith("rk-bg-verify-")
        )

    explicit = {t.strip() for t in args.topics.split(",") if t.strip()} if args.topics else None
    synced: Dict[str, Dict[str, int]] = {}
    for gid in group_ids:
        futs = src_admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(gid)], request_timeout=15
        )
        cg_tp = futs[gid].result(timeout=15)
        target_tps: List[TopicPartition] = []
        group_summary: Dict[str, int] = {}
        for tp in cg_tp.topic_partitions:
            if tp.offset < 0:
                continue
            if explicit is not None:
                if tp.topic not in explicit:
                    continue
            elif not is_user_topic(tp.topic):
                continue
            tp_key = f"{tp.topic}:{tp.partition}"
            dst_off = translate_offset(tp_key, int(tp.offset), offset_map)
            target_tps.append(TopicPartition(tp.topic, tp.partition, dst_off))
            group_summary[tp_key] = dst_off
        if target_tps:
            afuts = dst_admin.alter_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(gid, target_tps)], request_timeout=15
            )
            res = afuts[gid].result(timeout=15)
            for tp in res.topic_partitions:
                if tp.error is not None:
                    raise RuntimeError(
                        f"Failed to alter offset for group={gid} {tp.topic}:{tp.partition}: {tp.error}"
                    )
            synced[gid] = group_summary

    summary = {
        "action": "sync-offsets",
        "elapsed_secs": round(time.monotonic() - t0, 3),
        "groups_synced": synced,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def digest_cluster_topics(
    bootstrap: str,
    cfg_file: Optional[str],
    topics: Dict[str, int],
    isolation_level: str,
    max_idle_secs: float,
) -> Dict[str, Dict[str, Any]]:
    cons_cfg = client_config(bootstrap, cfg_file)
    cons_cfg.update(
        {
            "group.id": f"rk-bg-verify-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "earliest",
            "isolation.level": isolation_level,
        }
    )
    consumer = Consumer(cons_cfg)
    digests: Dict[str, Dict[str, Any]] = {}
    try:
        for topic, num_parts in sorted(topics.items()):
            for part in range(num_parts):
                tp_key = f"{topic}:{part}"
                low, high = get_watermarks(consumer, topic, part)
                hasher = hashlib.sha256()
                count = 0
                if low < high:
                    consumer.assign([TopicPartition(topic, part, low)])
                    last_off = low - 1
                    idle_since = time.monotonic()
                    while last_off + 1 < high:
                        msg = consumer.poll(0.2)
                        if msg is None:
                            if time.monotonic() - idle_since >= max_idle_secs:
                                break
                            continue
                        if msg.error():
                            if msg.error().code() == KafkaError._PARTITION_EOF:
                                break
                            raise RuntimeError(f"Verify consume error on {tp_key}: {msg.error()}")
                        if msg.topic() != topic or msg.partition() != part:
                            raise RuntimeError(
                                f"Verify received record from {msg.topic()}:{msg.partition()} while scanning {tp_key}"
                            )
                        off = int(msg.offset())
                        if off >= high:
                            break
                        idle_since = time.monotonic()
                        record_digest_update(hasher, msg.key(), msg.value(), msg.headers())
                        count += 1
                        last_off = off
                digests[tp_key] = {
                    "low": low,
                    "high": high,
                    "count": count,
                    "sha256": hasher.hexdigest(),
                }
    finally:
        consumer.close()
    return digests


def cmd_verify_parity(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    src_admin = AdminClient(client_config(args.source, args.source_config))
    dst_admin = AdminClient(client_config(args.target, args.target_config))

    explicit = [t.strip() for t in args.topics.split(",") if t.strip()] if args.topics else None
    src_topics = list_user_topics(src_admin, explicit_topics=explicit)
    dst_topics = list_user_topics(dst_admin, explicit_topics=explicit)

    mismatches: List[str] = []

    # 1. Topic & partition topology parity
    for topic, parts in sorted(src_topics.items()):
        if dst_topics.get(topic) != parts:
            mismatches.append(
                f"topic topology mismatch for {topic}: source={parts}, target={dst_topics.get(topic)}"
            )

    # 2. Non-default topic config parity
    src_cfgs = fetch_non_default_topic_configs(src_admin, sorted(src_topics.keys()))
    dst_cfgs = fetch_non_default_topic_configs(
        dst_admin, [t for t in sorted(src_topics.keys()) if t in dst_topics]
    )
    for topic, expected in sorted(src_cfgs.items()):
        actual = dst_cfgs.get(topic, {})
        for k, v in sorted(expected.items()):
            if actual.get(k) != v:
                mismatches.append(
                    f"topic config mismatch {topic}.{k}: source={v!r}, target={actual.get(k)!r}"
                )

    # 3. ACL parity
    acl_count_src = 0
    acl_count_dst = 0
    if args.require_acls:
        src_acls = {acl_tuple(a) for a in fetch_all_acls(src_admin)}
        dst_acls = {acl_tuple(a) for a in fetch_all_acls(dst_admin)}
        acl_count_src = len(src_acls)
        acl_count_dst = len(dst_acls)
        missing_acls = sorted(src_acls - dst_acls)
        if missing_acls:
            mismatches.append(f"missing {len(missing_acls)} ACL(s) on target: {missing_acls[:3]}")

    # 4. Data count & SHA-256 content digest parity
    common_topics = {t: p for t, p in src_topics.items() if dst_topics.get(t) == p}
    src_digests = digest_cluster_topics(
        args.source, args.source_config, common_topics, args.isolation_level, args.max_idle_secs
    )
    dst_digests = digest_cluster_topics(
        args.target, args.target_config, common_topics, args.isolation_level, args.max_idle_secs
    )
    total_records_verified = 0
    for tp_key, sd in sorted(src_digests.items()):
        dd = dst_digests.get(tp_key)
        if dd is None:
            mismatches.append(f"missing partition {tp_key} on target")
            continue
        total_records_verified += sd["count"]
        if sd["count"] != dd["count"] or sd["sha256"] != dd["sha256"]:
            mismatches.append(
                f"data mismatch on {tp_key}: "
                f"source=(count={sd['count']}, sha256={sd['sha256'][:12]}) vs "
                f"target=(count={dd['count']}, sha256={dd['sha256'][:12]})"
            )

    # 5. Consumer group offset parity
    offset_map: Dict[str, Dict[str, int]] = {}
    if args.checkpoint and os.path.exists(args.checkpoint):
        with open(args.checkpoint, "r", encoding="utf-8") as f:
            offset_map = json.load(f).get("offset_map", {})

    groups_checked: Dict[str, int] = {}
    if args.groups or args.check_groups:
        if args.groups:
            group_ids = [g.strip() for g in args.groups.split(",") if g.strip()]
        else:
            listed = src_admin.list_consumer_groups(request_timeout=15).result(timeout=15)
            group_ids = sorted(
                g.group_id
                for g in listed.valid
                if not g.group_id.startswith("rk-bg-mirror-")
                and not g.group_id.startswith("rk-bg-verify-")
            )
        for gid in group_ids:
            s_cg = src_admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(gid)], request_timeout=15
            )[gid].result(timeout=15)
            d_cg = dst_admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(gid)], request_timeout=15
            )[gid].result(timeout=15)
            d_map = {f"{tp.topic}:{tp.partition}": int(tp.offset) for tp in d_cg.topic_partitions}
            checked = 0
            for tp in s_cg.topic_partitions:
                if tp.offset < 0:
                    continue
                if explicit is not None:
                    if tp.topic not in explicit:
                        continue
                elif not is_user_topic(tp.topic):
                    continue
                tp_key = f"{tp.topic}:{tp.partition}"
                expected_off = translate_offset(tp_key, int(tp.offset), offset_map)
                actual_off = d_map.get(tp_key)
                if actual_off != expected_off:
                    mismatches.append(
                        f"group offset mismatch group={gid} {tp_key}: expected={expected_off}, target={actual_off}"
                    )
                checked += 1
            groups_checked[gid] = checked

    report = {
        "action": "verify-parity",
        "status": "PASS" if not mismatches else "FAIL",
        "elapsed_secs": round(time.monotonic() - t0, 3),
        "topics_verified": len(common_topics),
        "partitions_verified": len(src_digests),
        "records_verified": total_records_verified,
        "acls_source": acl_count_src,
        "acls_target": acl_count_dst,
        "groups_verified": groups_checked,
        "mismatches": mismatches,
    }
    if args.report:
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, sort_keys=True)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if not mismatches else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Blue-Green Kafka <-> RustKafka Migration, Parity & Rollback CLI"
    )
    sub = p.add_subparsers(dest="command", required=True)

    def add_common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--source", required=True, help="Source cluster bootstrap.servers")
        sp.add_argument("--target", required=True, help="Target cluster bootstrap.servers")
        sp.add_argument("--source-config", default=None, help="Optional properties file for source")
        sp.add_argument("--target-config", default=None, help="Optional properties file for target")
        sp.add_argument("--topics", default=None, help="Comma-separated topic allowlist")

    sm = sub.add_parser("sync-metadata", help="Migrate topics, topic configs, and ACLs")
    add_common(sm)
    sm.add_argument("--replication-factor", type=int, default=None, help="Override target RF")
    sm.add_argument("--sync-acls", action="store_true", help="Copy ACL bindings to target")
    sm.add_argument("--check-scram", action="store_true", help="Report source SCRAM user inventory")
    sm.set_defaults(func=cmd_sync_metadata)

    md = sub.add_parser("mirror-data", help="Mirror partition records with incremental checkpoint")
    add_common(md)
    md.add_argument("--checkpoint", default=None, help="Path to incremental checkpoint & offset map JSON")
    md.add_argument(
        "--isolation-level",
        default="read_committed",
        choices=["read_committed", "read_uncommitted"],
    )
    md.add_argument("--max-idle-secs", type=float, default=2.0)
    md.set_defaults(func=cmd_mirror_data)

    irc = sub.add_parser(
        "init-reverse-checkpoint",
        help="Generate a reverse-mirror checkpoint from a forward cutover checkpoint for zero-duplicate rollback",
    )
    irc.add_argument("--forward-checkpoint", required=True, help="Forward migration checkpoint JSON")
    irc.add_argument("--out", required=True, help="Output reverse checkpoint JSON")
    irc.set_defaults(func=cmd_init_reverse_checkpoint)

    so = sub.add_parser("sync-offsets", help="Migrate consumer group committed offsets")
    add_common(so)
    so.add_argument("--groups", default=None, help="Comma-separated consumer group IDs")
    so.add_argument("--checkpoint", default=None, help="Checkpoint JSON containing offset_map")
    so.set_defaults(func=cmd_sync_offsets)

    vp = sub.add_parser("verify-parity", help="Verify topology, config, ACL, SHA-256 data & offset parity")
    add_common(vp)
    vp.add_argument("--groups", default=None, help="Comma-separated consumer group IDs to verify")
    vp.add_argument("--check-groups", action="store_true", help="Verify all non-internal consumer groups")
    vp.add_argument("--require-acls", action="store_true", help="Assert all source ACLs exist on target")
    vp.add_argument("--checkpoint", default=None, help="Checkpoint JSON for translated offset check")
    vp.add_argument(
        "--isolation-level",
        default="read_committed",
        choices=["read_committed", "read_uncommitted"],
    )
    vp.add_argument("--max-idle-secs", type=float, default=2.0)
    vp.add_argument("--report", default=None, help="Write JSON verification report to path")
    vp.set_defaults(func=cmd_verify_parity)

    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
