//! Kafka-compatible distributed broker runtime for RustKafka.
//!
//! Coordinates the TCP/TLS listener, Kafka wire protocol request dispatchers (77 APIs),
//! Raft control-plane integration, ISR follower replication, incremental fetch sessions,
//! event-driven purgatory, tiered storage lifecycle, and Prometheus metrics.

pub(crate) mod broker;
pub(crate) mod connection;
pub(crate) mod dispatcher;
pub(crate) mod fetch_session;
pub(crate) mod inter_broker_client;
pub(crate) mod maintenance;
pub(crate) mod metrics;
pub(crate) mod purgatory;
pub(crate) mod replication_task;
pub(crate) mod tiered;

pub use broker::{Broker, BrokerInner, PreviewedRecord};
pub use metrics::{BrokerMetrics, MetricsSnapshot};
