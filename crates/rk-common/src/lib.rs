//! Shared foundational types, Kafka error codes, deterministic clock, bounded regex,
//! atomic durable filesystem helpers, and RAII memory backpressure primitives for RustKafka.

pub mod clock;
pub mod error;
pub mod error_code;
pub mod fs;
pub mod memory;
pub mod regex_util;
pub mod types;

pub use clock::{Clock, MockClock, SystemClock, system_now_ms, system_now_secs};
pub use error::{RkError, RkResult};
pub use error_code::ErrorCode;
pub use fs::{sync_parent_dir, unique_tmp_path, write_atomic_durable};
pub use memory::{MemoryBudget, MemoryPermit};
pub use regex_util::{BoundedRegex, BoundedRegexError};
pub use types::*;
