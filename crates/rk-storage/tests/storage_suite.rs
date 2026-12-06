use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use rk_common::TopicPartition;
use rk_config::FlushPolicy;
use rk_protocol::{CompressionType, RecordBatchBuilder, decode_batch_records};
use rk_storage::*;

fn make_batch(ts: i64, pairs: &[(&[u8], Option<&[u8]>)]) -> Bytes {
    let mut b = RecordBatchBuilder::new(0, ts);
    b.compression = CompressionType::Lz4;
    for (k, v) in pairs {
        b.push_record(
            Some(Bytes::copy_from_slice(k)),
            v.map(Bytes::copy_from_slice),
        );
    }
    b.build().unwrap()
}

#[test]
fn append_hot_tail_cold_read_roll_and_timestamp_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = PartitionLogConfig {
        segment_size_bytes: 200,
        hot_tail_cache_bytes: 256,
        flush_policy: FlushPolicy::StrictSync,
        log_append_time: false,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, Arc::new(PosixIo::new())).unwrap();

    for i in 0..10 {
        let batch = make_batch(
            1000 + i * 100,
            &[(b"key", Some(b"payload-0123456789abcdef"))],
        );
        let res = log.append_raw(batch, 1, 1000 + i * 100, true).unwrap();
        assert_eq!(res.base_offset, i);
        assert_eq!(res.records_appended, 1);
    }
    assert!(log.segment_count() >= 3);
    assert_eq!(log.log_end_offset(), 10);
    assert_eq!(log.high_watermark(), 10);

    // Hot-tail read for latest offset
    let hot = log.read(9, 4096, false, false).unwrap();
    assert!(hot.served_from_hot_tail);
    assert_eq!(hot.batches.len(), 1);
    assert_eq!(hot.batches[0].0.base_offset, 9);

    // Cold read from offset 0 (evicted from tiny 256B hot-tail cache)
    let cold = log.read(0, 4096, false, false).unwrap();
    assert!(!cold.served_from_hot_tail);
    assert!(cold.file_slice.is_some());
    assert!(!cold.batches.is_empty());

    // Timestamp lookup
    let found = log.find_offset_by_timestamp(1450).unwrap().unwrap();
    assert!(found.0 >= 1450);

    // Epoch lookup
    assert_eq!(log.end_offset_for_epoch(1), (1, 10));
    assert_eq!(log.end_offset_for_epoch(0), (-1, -1));
}

#[test]
fn torn_write_crash_recovery_and_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let fault_io = Arc::new(FaultInjectingIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 1024 * 1024,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        log_append_time: false,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg.clone(), fault_io.clone()).unwrap();
    log.append_raw(make_batch(1000, &[(b"a", Some(b"1"))]), 1, 1000, true)
        .unwrap();
    log.append_raw(make_batch(2000, &[(b"b", Some(b"2"))]), 2, 2000, true)
        .unwrap();

    // Inject torn write (writes 20 bytes and fails)
    fault_io.set_torn_write_bytes(20);
    assert!(
        log.append_raw(make_batch(3000, &[(b"c", Some(b"3"))]), 2, 3000, true)
            .is_err()
    );
    drop(log);

    // Reopen recovers cleanly to offset 2 by truncating partial tail
    let mut recovered = PartitionLog::open(dir.path(), cfg, Arc::new(PosixIo::new())).unwrap();
    assert_eq!(recovered.log_end_offset(), 2);
    assert_eq!(recovered.end_offset_for_epoch(1), (1, 1));
    assert_eq!(recovered.end_offset_for_epoch(2), (2, 2));

    // Truncate back to offset 1 (simulating follower epoch fence truncation)
    recovered.truncate_to(1).unwrap();
    assert_eq!(recovered.log_end_offset(), 1);
    let r = recovered.read(0, 4096, false, false).unwrap();
    assert_eq!(r.batches.len(), 1);
}

#[test]
fn retention_delete_records_and_log_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = PartitionLogConfig {
        segment_size_bytes: 120,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        log_append_time: false,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, Arc::new(PosixIo::new())).unwrap();
    log.append_raw(
        make_batch(1000, &[(b"k1", Some(b"v1-old-padding-data"))]),
        1,
        1000,
        true,
    )
    .unwrap();
    log.append_raw(make_batch(2000, &[(b"k2", None)]), 1, 2000, true) // tombstone
        .unwrap();
    log.append_raw(
        make_batch(3000, &[(b"k1", Some(b"v1-new-padding-data"))]),
        1,
        3000,
        true,
    )
    .unwrap();
    log.append_raw(
        make_batch(9000, &[(b"k3", Some(b"active-segment-data"))]),
        1,
        9000,
        true,
    )
    .unwrap();
    assert!(log.segment_count() >= 3);

    // Compact sealed segments with tombstone retention expired (now=10_000, delete_retention=5000)
    let stats = log.compact(10_000, 5_000).unwrap();
    assert!(stats.segments_cleaned >= 2);
    assert_eq!(stats.tombstones_removed, 1);

    // First sealed segment had k1-old which was superseded by offset 2 -> now empty;
    // verify offset 2 still reads k1=v1-new
    let fetched = log.read(2, 4096, false, false).unwrap();
    let (_, recs) = decode_batch_records(&fetched.batches[0].1).unwrap();
    assert_eq!(
        recs[0].value.as_deref(),
        Some(b"v1-new-padding-data".as_slice())
    );

    // Enforce retention_ms deleting old sealed segments
    let deleted = log.enforce_retention(3000, -1, 10_000).unwrap();
    assert!(deleted >= 1);
    assert!(log.log_start_offset() > 0);
}

#[test]
fn aborted_txn_tracking_and_jbod_storage_manager() {
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let mgr = StorageManager::open(
        vec![dir1.path().to_path_buf(), dir2.path().to_path_buf()],
        PartitionLogConfig::default(),
    )
    .unwrap();

    let tp0 = TopicPartition::new("orders", 0);
    let tp1 = TopicPartition::new("orders", 1);
    let p0 = mgr.get_or_create_partition(&tp0).unwrap();
    let _p1 = mgr.get_or_create_partition(&tp1).unwrap();
    assert_eq!(mgr.list_partitions().len(), 2);

    {
        let mut log = p0.write();
        log.append_raw(make_batch(1000, &[(b"k", Some(b"v"))]), 1, 1000, true)
            .unwrap();
        log.record_aborted_txn(AbortedTxn {
            producer_id: 7,
            first_offset: 0,
            last_offset: 0,
            last_stable_offset: 1,
        })
        .unwrap();
        let res = log.read(0, 4096, true, false).unwrap();
        assert_eq!(res.aborted_txns.len(), 1);
        assert_eq!(res.aborted_txns[0].producer_id, 7);
    }

    mgr.flush_all_and_mark_clean_shutdown().unwrap();
    assert!(dir1.path().join(".rustkafka_cleanshutdown").exists());

    // Simulate bad disk isolation on dir1
    let affected = mgr.mark_dir_offline(dir1.path().to_path_buf());
    assert_eq!(affected.len(), 1);
    assert!(mgr.is_dir_offline(dir1.path()));

    // Reopen discovers persisted partitions cleanly
    let mgr2 = StorageManager::open(
        vec![dir1.path().to_path_buf(), dir2.path().to_path_buf()],
        PartitionLogConfig::default(),
    )
    .unwrap();
    assert_eq!(mgr2.list_partitions().len(), 2);
    mgr2.delete_partition(&tp1).unwrap();
    assert_eq!(mgr2.list_partitions().len(), 1);
}

#[test]
fn indexes_persistence_follower_append_and_io_faults() {
    let dir = tempfile::tempdir().unwrap();
    let io = PosixIo::new();

    // OffsetIndex & TimeIndex load/roundtrip
    let mut oidx = OffsetIndex::new(10);
    assert!(oidx.is_empty());
    oidx.append(10, 0).unwrap();
    oidx.append(20, 500).unwrap();
    oidx.append(30, 1200).unwrap();
    assert_eq!(oidx.len(), 3);
    assert_eq!(oidx.lookup(25), 500);
    let idx_p = dir.path().join("000.index");
    io.write_all_overwrite(&idx_p, &oidx.encode_all()).unwrap();
    let loaded_o = OffsetIndex::load(10, &idx_p, &io).unwrap();
    assert_eq!(loaded_o.lookup(30), 1200);

    let mut tidx = TimeIndex::new(10);
    tidx.append(1000, 10);
    tidx.append(2000, 20);
    assert_eq!(tidx.max_timestamp(), Some((2000, 20)));
    let tidx_p = dir.path().join("000.timeindex");
    io.write_all_overwrite(&tidx_p, &tidx.encode_all()).unwrap();
    let loaded_t = TimeIndex::load(10, &tidx_p, &io).unwrap();
    assert_eq!(loaded_t.lookup(1500), Some((2000, 20)));

    // Follower append & delete_records_before
    let log_dir = tempfile::tempdir().unwrap();
    let mut follower_log = PartitionLog::open(
        log_dir.path(),
        PartitionLogConfig::default(),
        Arc::new(PosixIo::new()),
    )
    .unwrap();
    let b0 = make_batch(1000, &[(b"k", Some(b"v0"))]);
    let (_, patched0) = rk_protocol::validate_and_patch_batch(&b0, 0, 1, None).unwrap();
    assert_eq!(follower_log.append_follower_batches(patched0).unwrap(), 1);
    follower_log.set_high_watermark(1);
    assert_eq!(follower_log.delete_records_before(1).unwrap(), 1);
    // Out-of-range follower offset rejected
    assert!(follower_log.append_follower_batches(b0).is_err());

    // FaultInjectingIo error paths
    let fio = FaultInjectingIo::new();
    let fp = dir.path().join("fault.bin");
    fio.append_vectored(&fp, &[b"ok"]).unwrap();
    assert_eq!(fio.file_len(&fp).unwrap(), 2);
    fio.set_fail_writes(true);
    assert!(fio.append_vectored(&fp, &[b"x"]).is_err());
    assert!(fio.write_all_overwrite(&fp, b"x").is_err());
    fio.set_fail_writes(false);
    fio.set_fail_sync(true);
    assert!(fio.sync_file(&fp).is_err());
    fio.set_fail_sync(false);
    fio.sync_file(&fp).unwrap();

    // ENOSPC quota simulation & recovery
    fio.reset_bytes_written();
    fio.set_disk_quota_bytes(5);
    fio.append_vectored(&fp, &[b"1234"]).unwrap();
    assert_eq!(fio.bytes_written(), 4);
    let enospc = fio.append_vectored(&fp, &[b"56"]).unwrap_err();
    assert!(matches!(
        enospc,
        rk_common::RkError::Io(ref e) if e.kind() == std::io::ErrorKind::StorageFull
    ));
    fio.set_disk_quota_bytes(0);
    fio.append_vectored(&fp, &[b"56"]).unwrap();
}

#[tokio::test]
async fn local_dir_remote_storage_and_sigv4_signing() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = rk_config::TieredStorageConfig {
        enabled: true,
        backend: rk_config::TieredBackendKind::LocalDir,
        local_dir: Some(dir.path().to_path_buf()),
        ..Default::default()
    };
    let mgr = build_remote_storage(&cfg, None).unwrap().unwrap();
    assert_eq!(mgr.backend_name(), "local-dir");
    mgr.upload_segment("t-0/0000.log", Bytes::from_static(b"cold-segment-bytes"))
        .await
        .unwrap();
    assert_eq!(
        mgr.fetch_segment("t-0/0000.log").await.unwrap(),
        Bytes::from_static(b"cold-segment-bytes")
    );
    mgr.delete_segment("t-0/0000.log").await.unwrap();
    assert!(mgr.fetch_segment("t-0/0000.log").await.is_err());

    let auth = compute_sigv4_authorization(
        "PUT",
        "/bucket/key",
        "127.0.0.1:9000",
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "20261205T000000Z",
        "20261205",
        "us-east-1",
        "AKIAEXAMPLE",
        "SECRETEXAMPLE",
    );
    assert!(
        auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261205/us-east-1/s3/aws4_request"
        )
    );
}

#[test]
fn log_start_offset_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = PartitionLogConfig {
        segment_size_bytes: 1024 * 1024,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::StrictSync,
        log_append_time: false,
        ..Default::default()
    };
    {
        let mut log =
            PartitionLog::open(dir.path(), cfg.clone(), Arc::new(PosixIo::new())).unwrap();
        for i in 0..5 {
            let batch = make_batch(1000 + i * 100, &[(b"k", Some(b"val"))]);
            log.append_raw(batch, 1, 1000 + i * 100, true).unwrap();
        }
        assert_eq!(log.delete_records_before(3).unwrap(), 3);
        assert_eq!(log.log_start_offset(), 3);
        log.flush().unwrap();
    }
    // Reopen on the same active segment: logical start MUST remain 3
    let reopened =
        PartitionLog::open_with_clean_flag(dir.path(), cfg, Arc::new(PosixIo::new()), true)
            .unwrap();
    assert_eq!(reopened.log_start_offset(), 3);
    assert_eq!(reopened.log_end_offset(), 5);
    assert!(reopened.read(0, 4096, false, false).is_err());
    let ok = reopened.read(3, 4096, false, false).unwrap();
    assert_eq!(ok.batches.len(), 2);
    assert_eq!(ok.batches[0].0.base_offset, 3);
}

#[test]
fn compaction_io_failure_preserves_segments_and_skips_aborted_txns() {
    let dir = tempfile::tempdir().unwrap();
    let fio = Arc::new(FaultInjectingIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 120,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        log_append_time: false,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, fio.clone()).unwrap();
    log.append_raw(
        make_batch(1000, &[(b"k1", Some(b"committed-val-pad"))]),
        1,
        1000,
        true,
    )
    .unwrap();
    // Write an aborted transactional batch overwriting k1 in a sealed segment
    let mut ab_builder = RecordBatchBuilder::new(0, 2000);
    ab_builder.producer_id = 77;
    ab_builder.producer_epoch = 0;
    ab_builder.base_sequence = 0;
    ab_builder.is_transactional = true;
    ab_builder.push_record(
        Some(Bytes::from_static(b"k1")),
        Some(Bytes::from_static(b"aborted-val-padding")),
    );
    let ar = log
        .append_raw(ab_builder.build().unwrap(), 1, 2000, true)
        .unwrap();
    log.record_aborted_txn(AbortedTxn {
        producer_id: 77,
        first_offset: ar.base_offset,
        last_offset: ar.base_offset,
        last_stable_offset: ar.next_offset,
    })
    .unwrap();
    log.append_raw(
        make_batch(3000, &[(b"k2", Some(b"active-segment-pad"))]),
        1,
        3000,
        true,
    )
    .unwrap();
    let seg_count_before = log.segment_count();
    assert!(seg_count_before >= 2);

    // Inject write failure during compaction -> error returned, ALL segments intact
    fio.set_fail_writes(true);
    assert!(log.compact(5000, 1000).is_err());
    fio.set_fail_writes(false);
    assert_eq!(log.segment_count(), seg_count_before);
    // Active segment still writable and readable
    log.append_raw(
        make_batch(4000, &[(b"k3", Some(b"after-err"))]),
        1,
        4000,
        true,
    )
    .unwrap();

    // Now run compaction cleanly -> committed k1 preserved, aborted k1 skipped
    log.compact(5000, 1000).unwrap();
    let fetched = log.read(0, 4096, false, false).unwrap();
    let (_, recs) = decode_batch_records(&fetched.batches[0].1).unwrap();
    assert_eq!(
        recs[0].value.as_deref(),
        Some(b"committed-val-pad".as_slice())
    );
}

#[test]
fn sealed_segment_corruption_fails_and_quarantines_without_truncation() {
    let root = tempfile::tempdir().unwrap();
    let cfg = PartitionLogConfig {
        segment_size_bytes: 120,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::StrictSync,
        log_append_time: false,
        ..Default::default()
    };
    let mgr = StorageManager::open(vec![root.path().to_path_buf()], cfg.clone()).unwrap();
    let tp_bad = TopicPartition::new("corrupt-topic", 0);
    let tp_good = TopicPartition::new("healthy-topic", 0);
    {
        let p_bad = mgr.get_or_create_partition(&tp_bad).unwrap();
        let mut l = p_bad.write();
        for i in 0..4 {
            l.append_raw(
                make_batch(1000 + i * 100, &[(b"k", Some(b"payload-0123456789abcdef"))]),
                1,
                1000 + i * 100,
                true,
            )
            .unwrap();
        }
        assert!(l.segment_count() >= 2);
        let p_good = mgr.get_or_create_partition(&tp_good).unwrap();
        p_good
            .write()
            .append_raw(make_batch(1000, &[(b"g", Some(b"ok"))]), 1, 1000, true)
            .unwrap();
    }
    mgr.flush_all_and_mark_clean_shutdown().unwrap();
    drop(mgr);

    // Flip a byte inside the first (sealed) segment of corrupt-topic-0
    let sealed_path = root
        .path()
        .join("corrupt-topic-0")
        .join("00000000000000000000.log");
    let mut raw = std::fs::read(&sealed_path).unwrap();
    let orig_len = raw.len();
    raw[orig_len - 1] ^= 0xFF;
    std::fs::write(&sealed_path, &raw).unwrap();

    // Direct PartitionLog::open MUST return CorruptData and NOT truncate sealed segment
    let err = PartitionLog::open(
        root.path().join("corrupt-topic-0"),
        cfg.clone(),
        Arc::new(PosixIo::new()),
    )
    .unwrap_err();
    assert!(matches!(err, rk_common::RkError::CorruptData(_)));
    assert_eq!(
        std::fs::metadata(&sealed_path).unwrap().len() as usize,
        orig_len
    );

    // StorageManager quarantines the corrupt partition offline while keeping healthy partitions
    let mgr2 = StorageManager::open(vec![root.path().to_path_buf()], cfg).unwrap();
    assert!(mgr2.offline_partitions().contains(&tp_bad));
    assert!(mgr2.get_or_create_partition(&tp_bad).is_err());
    assert!(mgr2.get_partition(&tp_good).is_some());
}

#[test]
fn compaction_and_offload_respect_lso_and_hw_checkpoint_persists() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = PartitionLogConfig {
        segment_size_bytes: 200,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg.clone(), Arc::new(PosixIo::new())).unwrap();

    // Offset 0: committed key "k" = "A"
    let mut b0 = RecordBatchBuilder::new(0, 1000);
    b0.push_record(
        Some(Bytes::from_static(b"k")),
        Some(Bytes::from_static(b"A")),
    );
    log.append_raw(b0.build().unwrap(), 0, 1000, true).unwrap();

    // Offset 1: open transactional batch writing key "k" = "B" (LSO pinned at 1!)
    let mut b1 = RecordBatchBuilder::new(0, 1001);
    b1.producer_id = 77;
    b1.producer_epoch = 0;
    b1.base_sequence = 0;
    b1.is_transactional = true;
    b1.push_record(
        Some(Bytes::from_static(b"k")),
        Some(Bytes::from_static(b"B")),
    );
    log.append_raw(b1.build().unwrap(), 0, 1001, true).unwrap();
    log.set_last_stable_offset(1);

    // Offset 2+: pad records to force segment roll while txn at offset 1 is still open
    for i in 0..4 {
        let mut pad = RecordBatchBuilder::new(0, 1002 + i);
        pad.push_record(
            Some(Bytes::from(format!("pad-{i}"))),
            Some(Bytes::from(vec![b'x'; 80])),
        );
        log.append_raw(pad.build().unwrap(), 0, 1002 + i, true)
            .unwrap();
    }
    assert!(log.segment_count() >= 2);
    assert_eq!(log.last_stable_offset(), 1);

    // While LSO = 1, sealed segment 0 (next_offset > 1) MUST NOT be compacted or offloaded!
    assert!(log.snapshot_sealed_for_compaction().is_none());
    assert!(
        log.sealed_segments_for_offload(&BTreeSet::new())
            .unwrap()
            .is_empty()
    );

    // Now abort the transaction in a later segment (cross-segment abort) and advance LSO
    let abort_off = log.log_end_offset();
    let abort_ctrl =
        rk_protocol::build_txn_control_batch(abort_off, 0, 1010, 77, 0, 1, false).unwrap();
    log.append_raw(abort_ctrl, 0, 1010, true).unwrap();
    log.record_aborted_txn(AbortedTxn {
        producer_id: 77,
        first_offset: 1,
        last_offset: abort_off,
        last_stable_offset: log.high_watermark(),
    })
    .unwrap();
    let hw_now = log.high_watermark();
    log.set_last_stable_offset(hw_now);

    // Compaction now runs safely and MUST keep key "k" = "A" (skipping aborted "B")
    let stats = log.compact(2000, 86_400_000).unwrap();
    assert!(stats.segments_cleaned >= 1);
    let fetched = log.read(0, 65536, true, false).unwrap();
    let mut found_k = None;
    for (hdr, frame) in &fetched.batches {
        if hdr.is_control() || (hdr.is_transactional() && hdr.producer_id == 77) {
            continue;
        }
        let (_, recs) = rk_protocol::decode_batch_records(frame).unwrap();
        for r in recs {
            if r.key.as_deref() == Some(b"k") {
                found_k = r.value.clone();
            }
        }
    }
    assert_eq!(found_k.as_deref(), Some(b"A".as_slice()));

    // Verify HW checkpoint persists lower HW than LEO across reopen
    let mut tail = RecordBatchBuilder::new(0, 2010);
    tail.push_record(
        Some(Bytes::from_static(b"u")),
        Some(Bytes::from_static(b"uncommitted-tail")),
    );
    log.append_raw(tail.build().unwrap(), 0, 2010, false)
        .unwrap();
    assert!(log.log_end_offset() > log.high_watermark());
    let expected_hw = log.high_watermark();
    log.flush().unwrap();
    drop(log);

    let reopened =
        PartitionLog::open_with_clean_flag(dir.path(), cfg, Arc::new(PosixIo::new()), true)
            .unwrap();
    assert!(reopened.has_persisted_high_watermark());
    assert_eq!(reopened.high_watermark(), expected_hw);
}

#[test]
fn compaction_skips_clean_segments_until_new_roll_or_tombstone_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = PartitionLogConfig {
        segment_size_bytes: 120,
        hot_tail_cache_bytes: 64 * 1024,
        flush_policy: FlushPolicy::Periodic,
        log_append_time: false,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, Arc::new(PosixIo::new())).unwrap();

    log.append_raw(
        make_batch(1000, &[(b"k1", Some(b"v1-old-padding-data"))]),
        1,
        1000,
        true,
    )
    .unwrap();
    log.append_raw(make_batch(1500, &[(b"k2", None)]), 1, 1500, true) // tombstone
        .unwrap();
    log.append_raw(
        make_batch(2000, &[(b"k1", Some(b"v1-new-padding-data"))]),
        1,
        2000,
        true,
    )
    .unwrap();
    log.append_raw(
        make_batch(2500, &[(b"k3", Some(b"active-segment-data"))]),
        1,
        2500,
        true,
    )
    .unwrap();
    assert!(log.segment_count() >= 3);

    // First compaction cleans superseded k1 but retains unexpired tombstone k2 (ts=1500, ret=5000)
    let st1 = log.compact(3000, 5000).unwrap();
    assert!(st1.segments_cleaned >= 1);
    assert_eq!(st1.tombstones_removed, 0);

    // Immediately polling again before tombstone expiry or new segment roll MUST be a no-op
    assert!(log.snapshot_sealed_for_compaction_at(4000, 5000).is_none());
    let st2 = log.compact(4000, 5000).unwrap();
    assert_eq!(st2.segments_cleaned, 0);
    assert_eq!(st2.records_in, 0);

    // Once tombstone retention expires (7000 - 1500 >= 5000), compaction wakes up and removes it
    assert!(log.snapshot_sealed_for_compaction_at(7000, 5000).is_some());
    let st3 = log.compact(7000, 5000).unwrap();
    assert_eq!(st3.tombstones_removed, 1);

    // Clean again after tombstone removal
    assert!(log.snapshot_sealed_for_compaction_at(8000, 5000).is_none());

    // Rolling a new sealed segment re-arms compaction
    log.append_raw(
        make_batch(9000, &[(b"k3", Some(b"k3-updated-padding-1"))]),
        1,
        9000,
        true,
    )
    .unwrap();
    log.append_raw(
        make_batch(9500, &[(b"k4", Some(b"k4-active-padding-2"))]),
        1,
        9500,
        true,
    )
    .unwrap();
    assert!(log.snapshot_sealed_for_compaction_at(9600, 5000).is_some());
}

#[test]
fn sealed_segments_release_writer_handles_and_report_resident_memory() {
    let root = tempfile::tempdir().unwrap();
    let io = Arc::new(PosixIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 160,
        hot_tail_cache_bytes: 64 * 1024,
        flush_policy: FlushPolicy::Periodic,
        log_append_time: false,
        ..Default::default()
    };
    let mgr =
        StorageManager::open_with_io(vec![root.path().to_path_buf()], cfg, io.clone()).unwrap();
    let tp = TopicPartition::new("fd-test", 0);
    let log_arc = mgr.get_or_create_partition(&tp).unwrap();

    {
        let mut log = log_arc.write();
        for i in 0..8 {
            let val = vec![b'a' + (i as u8); 120];
            log.append_raw(
                make_batch(1000 + i * 10, &[(b"k", Some(&val))]),
                1,
                1000 + i * 10,
                true,
            )
            .unwrap();
        }
        assert!(log.segment_count() >= 5);
    }

    // Only the single active segment's files (.log/.index/.timeindex) may stay cached as writers
    assert!(
        io.cached_writer_count() <= 3,
        "sealed segments leaked writer FDs: cached_writers={}",
        io.cached_writer_count()
    );
    assert!(mgr.hot_tail_used_bytes() > 0);
    assert!(mgr.resident_memory_bytes() >= mgr.hot_tail_used_bytes());
}

#[test]
fn concurrent_write_atomic_durable_never_races_on_tmp_file() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("high-watermark-checkpoint");
    let io = Arc::new(PosixIo::new());

    std::thread::scope(|s| {
        for worker in 0..8usize {
            let io = Arc::clone(&io);
            let target = target.clone();
            s.spawn(move || {
                for iter in 0..25usize {
                    let payload = format!("{}\n", worker * 1000 + iter);
                    io.write_atomic_durable(&target, payload.as_bytes())
                        .expect("concurrent atomic write must not race on .tmp");
                }
            });
        }
    });

    let final_text = std::fs::read_to_string(&target).unwrap();
    assert!(final_text.trim().parse::<usize>().is_ok());
    let leftovers: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "leftover tmp files: {leftovers:?}");
}

#[test]
fn hot_tail_oversized_batch_clears_ring_without_creating_offset_hole() {
    let dir = tempfile::tempdir().unwrap();
    let io = Arc::new(PosixIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 64 * 1024,
        hot_tail_cache_bytes: 256, // smaller than middle batch
        flush_policy: FlushPolicy::Periodic,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, io).unwrap();
    log.append_raw(
        make_batch(1000, &[(b"k0", Some(b"small-0"))]),
        1,
        1000,
        true,
    )
    .unwrap();
    let big_val = vec![b'X'; 512];
    log.append_raw(make_batch(1001, &[(b"k1", Some(&big_val))]), 1, 1001, true)
        .unwrap();
    log.append_raw(
        make_batch(1002, &[(b"k2", Some(b"small-2"))]),
        1,
        1002,
        true,
    )
    .unwrap();

    // Reading offset 1 MUST return the oversized batch at offset 1 (never skip to offset 2!)
    let fr = log.read(1, 64 * 1024, false, false).unwrap();
    assert!(!fr.batches.is_empty());
    assert_eq!(fr.batches[0].0.base_offset, 1);
}

#[test]
fn compaction_preserves_base_sequence_advances_past_gaps_and_rejects_stale_generation() {
    let dir = tempfile::tempdir().unwrap();
    let io = Arc::new(PosixIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 180,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, io).unwrap();

    // Multi-record idempotent batch at offset 0..2 with base_sequence = 10
    let mut b = RecordBatchBuilder::new(0, 1000);
    b.producer_id = 42;
    b.producer_epoch = 0;
    b.base_sequence = 10;
    b.push_record(
        Some(Bytes::from_static(b"k1")),
        Some(Bytes::from_static(b"old-v1")),
    );
    b.push_record(
        Some(Bytes::from_static(b"k2")),
        Some(Bytes::from_static(b"keep-v2")),
    );
    log.append_raw(b.build().unwrap(), 1, 1000, true).unwrap();

    // Overwrite k1 in a newer sealed segment so offset 0 is compacted out while offset 1 stays
    log.append_raw(
        make_batch(
            1500,
            &[(b"k1", Some(b"new-v1-padding-to-roll-segment-1234567890"))],
        ),
        1,
        1500,
        true,
    )
    .unwrap();
    // Push an active segment
    log.append_raw(
        make_batch(2000, &[(b"k3", Some(b"active-segment-padding-1234567890"))]),
        1,
        2000,
        true,
    )
    .unwrap();

    // Snapshot before truncate, then truncate and verify stale compaction is discarded
    let (snap_io, inputs, aborted) = log
        .snapshot_sealed_for_compaction_at(2100, 86_400_000)
        .unwrap();
    let staged = prepare_compaction(&inputs, &aborted, 2100, 86_400_000, snap_io.as_ref()).unwrap();
    log.truncate_to(3).unwrap();
    let stale_stats = log.apply_staged_compaction(staged).unwrap();
    assert_eq!(stale_stats.segments_cleaned, 0);

    // Now add active segment again and compact cleanly
    log.append_raw(
        make_batch(
            2500,
            &[(b"k4", Some(b"active-segment-padding-2-1234567890"))],
        ),
        1,
        2500,
        true,
    )
    .unwrap();
    let stats = log.compact(2600, 86_400_000).unwrap();
    assert!(stats.segments_cleaned >= 1);

    // Verify surviving record at offset 1 has adjusted base_sequence = 11 (10 + 1)
    let fr = log.read(0, 64 * 1024, false, false).unwrap();
    assert!(!fr.batches.is_empty());
    assert_eq!(fr.batches[0].0.base_offset, 1);
    assert_eq!(fr.batches[0].0.base_sequence, 11);
}

#[test]
fn timestamp_floor_scan_never_skips_unindexed_batches_and_reset_to_offset_works() {
    let dir = tempfile::tempdir().unwrap();
    let io = Arc::new(PosixIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 64 * 1024,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, io).unwrap();
    // Write > 4KB of small batches so multiple sparse timeindex entries exist
    let payload = vec![b'a'; 200];
    for i in 0..40_i64 {
        let ts = 10_000 + i * 100;
        log.append_raw(make_batch(ts, &[(b"k", Some(&payload))]), 1, ts, true)
            .unwrap();
    }
    // Every single timestamp (including unindexed mid-interval ones) must map to its exact offset
    for i in 0..40_i64 {
        let ts = 10_000 + i * 100;
        let (found_ts, found_off) = log.find_offset_by_timestamp(ts).unwrap().unwrap();
        assert_eq!(found_off, i, "skipped unindexed batch at offset {i}");
        assert_eq!(found_ts, ts);
    }
    let (max_ts, max_off) = log.find_max_timestamp(false, false).unwrap().unwrap();
    assert_eq!(max_ts, 10_000 + 39 * 100);
    assert_eq!(max_off, 39);

    // reset_to_offset cleanly re-bases lagging follower log to leader's log_start_offset
    log.reset_to_offset(500).unwrap();
    assert_eq!(log.log_start_offset(), 500);
    assert_eq!(log.log_end_offset(), 500);
    assert_eq!(log.high_watermark(), 500);
}

#[test]
fn jbod_mark_dir_offline_and_in_place_alter_log_dir_preserve_handles() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let mgr = StorageManager::open(
        vec![d1.path().to_path_buf(), d2.path().to_path_buf()],
        PartitionLogConfig::default(),
    )
    .unwrap();

    // Pin unmaterialized partition to d2 and verify get_or_create honors pin
    let tp_pin = TopicPartition::new("pinned", 0);
    mgr.alter_replica_log_dir(&tp_pin, d2.path()).unwrap();
    let _ = mgr.get_or_create_partition(&tp_pin).unwrap();
    assert_eq!(mgr.partition_dir(&tp_pin).as_deref(), Some(d2.path()));

    // Move active partition to d1 while holding existing Arc; writes on held Arc must survive!
    let held_arc = mgr.get_partition(&tp_pin).unwrap();
    held_arc
        .write()
        .append_raw(
            make_batch(1000, &[(b"k", Some(b"before-move"))]),
            1,
            1000,
            true,
        )
        .unwrap();
    mgr.alter_replica_log_dir(&tp_pin, d1.path()).unwrap();
    assert_eq!(mgr.partition_dir(&tp_pin).as_deref(), Some(d1.path()));
    held_arc
        .write()
        .append_raw(
            make_batch(1001, &[(b"k", Some(b"after-move"))]),
            1,
            1001,
            true,
        )
        .unwrap();
    let fr = mgr
        .get_partition(&tp_pin)
        .unwrap()
        .read()
        .read(0, 64 * 1024, false, false)
        .unwrap();
    assert_eq!(fr.batches.len(), 2);

    // Marking d1 offline must quarantine tp_pin offline and mark the held handle deleted
    mgr.mark_dir_offline(d1.path().to_path_buf());
    assert!(held_arc.read().is_deleted());
    let err = mgr
        .get_or_create_partition(&tp_pin)
        .expect_err("must stay offline");
    assert_eq!(err.to_error_code(), rk_common::ErrorCode::KafkaStorageError);
}

#[tokio::test]
async fn local_tiered_rejects_traversal_and_s3_rejects_truncated_body_and_bad_status() {
    let dir = tempfile::tempdir().unwrap();
    let local = LocalDirRemoteStorage::new(dir.path().to_path_buf()).unwrap();
    assert!(
        local
            .upload_segment("../escape.log", Bytes::from_static(b"x"))
            .await
            .is_err()
    );

    // Explicit invalid CA cert path for HTTPS S3 must fail fast at construction time.
    let bad_ca_err = S3RemoteStorage::new(
        "https://127.0.0.1:9000".into(),
        "bucket".into(),
        "us-east-1".into(),
        "ak".into(),
        "sk".into(),
        Some(dir.path().join("nonexistent-ca.pem")),
    )
    .unwrap_err();
    assert!(matches!(bad_ca_err, rk_common::RkError::Config(_)));

    // Start a mock TCP HTTP server returning Content-Length: 100 with only 5 body bytes
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        for _ in 0..3 {
            if let Ok((mut s, _)) = listener.accept().await {
                let mut req_buf = [0u8; 2048];
                let _ = tokio::io::AsyncReadExt::read(&mut s, &mut req_buf).await;
                let _ = tokio::io::AsyncWriteExt::write_all(
                    &mut s,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort",
                )
                .await;
            }
        }
    });
    let s3 = S3RemoteStorage::new(
        format!("http://{addr}"),
        "bucket".into(),
        "us-east-1".into(),
        "ak".into(),
        "sk".into(),
        None,
    )
    .unwrap();
    assert!(s3.fetch_segment("seg-0.log").await.is_err());

    // Malformed HTTP status line must return an error rather than status 0
    let bad_status_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = bad_status_listener.local_addr().unwrap();
    tokio::spawn(async move {
        for _ in 0..3 {
            if let Ok((mut s, _)) = bad_status_listener.accept().await {
                let mut req_buf = [0u8; 2048];
                let _ = tokio::io::AsyncReadExt::read(&mut s, &mut req_buf).await;
                let _ = tokio::io::AsyncWriteExt::write_all(
                    &mut s,
                    b"GARBAGE_STATUS_LINE\r\nContent-Length: 0\r\n\r\n",
                )
                .await;
            }
        }
    });
    let s3_bad = S3RemoteStorage::new(
        format!("http://{bad_addr}"),
        "bucket".into(),
        "us-east-1".into(),
        "ak".into(),
        "sk".into(),
        None,
    )
    .unwrap();
    let err = s3_bad.fetch_segment("seg-0.log").await.unwrap_err();
    assert!(
        err.to_string().contains("malformed HTTP status line"),
        "unexpected error: {err}"
    );
}

#[test]
fn flush_preserves_remaining_sealed_targets_on_sync_error_and_txnindex_persists_before_mutating() {
    let dir = tempfile::tempdir().unwrap();
    let fio = Arc::new(FaultInjectingIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 120,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, fio.clone()).unwrap();
    for i in 0..4 {
        let payload = vec![b'z'; 90];
        log.append_raw(
            make_batch(1000 + i * 10, &[(b"k", Some(&payload))]),
            1,
            1000 + i * 10,
            true,
        )
        .unwrap();
    }
    assert!(log.segment_count() >= 3);

    // Inject fsync failure during flush: pending sealed paths MUST remain queued instead of dropped
    fio.set_fail_sync(true);
    assert!(log.flush().is_err());
    fio.set_fail_sync(false);

    let (_, queued_paths) = log
        .take_dirty_flush_targets()
        .expect("failed flush must keep pending sealed paths queued");
    assert!(
        queued_paths.len() >= 2,
        "expected sealed + active flush paths preserved, got {queued_paths:?}"
    );

    // TxnIndex::append must not mutate in-memory state if disk persistence fails
    let mut txn_idx = TxnIndex::default();
    let txn_path = dir.path().join("test.txnindex");
    fio.set_fail_writes(true);
    assert!(
        txn_idx
            .append(
                AbortedTxn {
                    producer_id: 99,
                    first_offset: 0,
                    last_offset: 1,
                    last_stable_offset: 2,
                },
                &txn_path,
                fio.as_ref(),
            )
            .is_err()
    );
    assert!(txn_idx.entries().is_empty());
    fio.set_fail_writes(false);

    // GlobalHotTailBudget::release saturates at 0 without underflow
    let budget = GlobalHotTailBudget::new(1024);
    assert!(budget.try_reserve(256));
    budget.release(10_000);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn segment_streaming_scan_handles_cross_64kb_boundary_and_oversized_batch() {
    let dir = tempfile::tempdir().unwrap();
    let io = Arc::new(PosixIo::new());
    let cfg = PartitionLogConfig {
        segment_size_bytes: 4 * 1024 * 1024,
        hot_tail_cache_bytes: 0,
        flush_policy: FlushPolicy::Periodic,
        ..Default::default()
    };
    let mut log = PartitionLog::open(dir.path(), cfg, io).unwrap();

    // Write batches spanning across the 64 KiB scan chunk boundary plus an oversized 80 KiB batch
    let medium = vec![b'm'; 20 * 1024];
    let oversized = vec![b'B'; 80 * 1024];
    for i in 0..4_i64 {
        let mut b = RecordBatchBuilder::new(0, 1000 + i * 100);
        b.compression = CompressionType::None;
        b.push_record(
            Some(Bytes::from_static(b"k")),
            Some(Bytes::from(medium.clone())),
        );
        log.append_raw(b.build().unwrap(), 1, 1000 + i * 100, true)
            .unwrap();
    }
    let mut big_b = RecordBatchBuilder::new(0, 5000);
    big_b.compression = CompressionType::None;
    big_b.push_record(
        Some(Bytes::from_static(b"big")),
        Some(Bytes::from(oversized)),
    );
    log.append_raw(big_b.build().unwrap(), 1, 5000, true)
        .unwrap();

    let mut tail_b = RecordBatchBuilder::new(0, 6000);
    tail_b.compression = CompressionType::None;
    tail_b.push_record(
        Some(Bytes::from_static(b"tail")),
        Some(Bytes::from_static(b"end")),
    );
    log.append_raw(tail_b.build().unwrap(), 1, 6000, true)
        .unwrap();

    assert_eq!(log.find_offset_by_timestamp(5000).unwrap(), Some((5000, 4)));
    assert_eq!(log.find_offset_by_timestamp(6000).unwrap(), Some((6000, 5)));
    assert_eq!(
        log.find_max_timestamp(false, false).unwrap(),
        Some((6000, 5))
    );

    let mut scanned = 0usize;
    log.scan_all_batches(|_, _| {
        scanned += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(scanned, 6);

    // Truncate right after the oversized 80 KiB batch
    log.truncate_to(5).unwrap();
    assert_eq!(log.log_end_offset(), 5);
    assert_eq!(
        log.find_max_timestamp(false, false).unwrap(),
        Some((5000, 4))
    );
}
