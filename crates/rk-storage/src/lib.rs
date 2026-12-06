//! Append-only partitioned log storage engine for RustKafka.
//!
//! Provides sparse offset/timestamp/transaction/leader-epoch indexes, crash-safe segment
//! recovery, bounded hot-tail RAM caching, zero-lock-contention log compaction, JBOD
//! multi-directory management with bad-disk isolation, and KIP-405 tiered storage backends.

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
