//! Deterministic network-partition fault injector for Raft split-brain and CP chaos testing.

use std::collections::HashSet;
use std::sync::Arc;

use parking_lot::RwLock;
use rk_common::NodeId;

/// Programmable Chaos Network Fault Injector for deterministic split-brain / network partition
/// testing. Disabled (`None`) in production with zero runtime overhead.
#[derive(Debug, Default)]
pub struct ChaosNetworkController {
    blocked_links: RwLock<HashSet<(NodeId, NodeId)>>,
}

impl ChaosNetworkController {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn block_link(&self, from: NodeId, to: NodeId) {
        self.blocked_links.write().insert((from, to));
    }

    /// Creates a symmetric network partition between `group_a` and `group_b`.
    pub fn partition(&self, group_a: &[NodeId], group_b: &[NodeId]) {
        let mut g = self.blocked_links.write();
        for &a in group_a {
            for &b in group_b {
                g.insert((a, b));
                g.insert((b, a));
            }
        }
    }

    /// Isolates a single node from all specified peers symmetrically.
    pub fn isolate_node(&self, node: NodeId, peers: &[NodeId]) {
        self.partition(&[node], peers);
    }

    /// Completely severs communication between every pair of nodes (1-1-1 total split).
    pub fn partition_all(&self, nodes: &[NodeId]) {
        let mut g = self.blocked_links.write();
        for &a in nodes {
            for &b in nodes {
                if a != b {
                    g.insert((a, b));
                }
            }
        }
    }

    pub fn heal_all(&self) {
        self.blocked_links.write().clear();
    }

    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked_links.read().contains(&(from, to))
    }
}
