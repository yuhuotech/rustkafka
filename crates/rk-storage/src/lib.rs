pub mod compaction;
pub mod hot_tail;
pub mod index;
pub mod io;
pub mod log;
pub mod manager;
pub mod segment;
pub mod tiered;

pub use compaction::{
    CompactionStats, SealedSegmentCompactInput, StagedCompactedSegment, StagedCompaction,
    prepare_compaction,
};
pub use hot_tail::{GlobalHotTailBudget, HotTailRing};
pub use index::{AbortedTxn, EpochEntry, LeaderEpochIndex, OffsetIndex, TimeIndex, TxnIndex};
pub use io::{FaultInjectingIo, FileSlice, PosixIo, StorageIo};
pub use log::{
    AppendResult, FetchLogResult, PartitionLog, PartitionLogConfig, SealedSegmentSnapshot,
};
pub use manager::StorageManager;
pub use segment::{Segment, SegmentReadResult};
pub use tiered::{
    LocalDirRemoteStorage, RemoteStorageManager, S3RemoteStorage, build_remote_storage,
    compute_sigv4_authorization,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use rk_common::TopicPartition;
    use rk_config::FlushPolicy;
    use rk_protocol::{CompressionType, RecordBatchBuilder, decode_batch_records};

    use super::*;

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
            let batch = make_batch(1000 + i * 100, &[(b"key", Some(b"payload-0123456789abcdef"))]);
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
        log.append_raw(make_batch(1000, &[(b"k1", Some(b"v1-old-padding-data"))]), 1, 1000, true)
            .unwrap();
        log.append_raw(make_batch(2000, &[(b"k2", None)]), 1, 2000, true) // tombstone
            .unwrap();
        log.append_raw(make_batch(3000, &[(b"k1", Some(b"v1-new-padding-data"))]), 1, 3000, true)
            .unwrap();
        log.append_raw(make_batch(9000, &[(b"k3", Some(b"active-segment-data"))]), 1, 9000, true)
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
        assert_eq!(recs[0].value.as_deref(), Some(b"v1-new-padding-data".as_slice()));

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
        assert!(mgr.is_dir_offline(&dir1.path().to_path_buf()));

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
        let mut follower_log =
            PartitionLog::open(log_dir.path(), PartitionLogConfig::default(), Arc::new(PosixIo::new()))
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
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261205/us-east-1/s3/aws4_request"
        ));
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
            let mut log = PartitionLog::open(dir.path(), cfg.clone(), Arc::new(PosixIo::new())).unwrap();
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
        log.append_raw(make_batch(1000, &[(b"k1", Some(b"committed-val-pad"))]), 1, 1000, true)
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
        log.append_raw(make_batch(3000, &[(b"k2", Some(b"active-segment-pad"))]), 1, 3000, true)
            .unwrap();
        let seg_count_before = log.segment_count();
        assert!(seg_count_before >= 2);

        // Inject write failure during compaction -> error returned, ALL segments intact
        fio.set_fail_writes(true);
        assert!(log.compact(5000, 1000).is_err());
        fio.set_fail_writes(false);
        assert_eq!(log.segment_count(), seg_count_before);
        // Active segment still writable and readable
        log.append_raw(make_batch(4000, &[(b"k3", Some(b"after-err"))]), 1, 4000, true)
            .unwrap();

        // Now run compaction cleanly -> committed k1 preserved, aborted k1 skipped
        log.compact(5000, 1000).unwrap();
        let fetched = log.read(0, 4096, false, false).unwrap();
        let (_, recs) = decode_batch_records(&fetched.batches[0].1).unwrap();
        assert_eq!(recs[0].value.as_deref(), Some(b"committed-val-pad".as_slice()));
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
        let sealed_path = root.path().join("corrupt-topic-0").join("00000000000000000000.log");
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
        assert_eq!(std::fs::metadata(&sealed_path).unwrap().len() as usize, orig_len);

        // StorageManager quarantines the corrupt partition offline while keeping healthy partitions
        let mgr2 = StorageManager::open(vec![root.path().to_path_buf()], cfg).unwrap();
        assert!(mgr2.offline_partitions().contains(&tp_bad));
        assert!(mgr2.get_or_create_partition(&tp_bad).is_err());
        assert!(mgr2.get_partition(&tp_good).is_some());
    }
}
