import type { Dictionary } from './types';

export const en: Dictionary = {
  meta: {
    title: 'RustKafka — Kafka-Compatible Event Streaming in 100% Safe Rust',
    description:
      'Single 23 MB static binary event streaming platform in 100% Safe Rust. Zero JVM, 3 ms cold start, 4.12x faster cold reads, built-in Web Console, OpenRaft consensus, and S3 tiered storage.',
  },
  nav: {
    benchmarks: 'Benchmarks',
    deployment: 'Deployment',
    console: 'Web Console',
    architecture: 'Architecture',
    ecosystem: 'Ecosystem',
    security: 'Security',
    getStarted: 'Quick Start',
    themeDark: 'Switch to dark mode',
    themeLight: 'Switch to light mode',
  },
  hero: {
    badge: 'v0.1.9 Released · 100% Safe Rust · Apache-2.0',
    headlineLine1: 'Kafka Protocol Compatible.',
    headlineAccent: 'Zero JVM. 3 ms Cold Start.',
    subtitle:
      'A single ~23 MB static binary written in 100% Safe Rust (#![forbid(unsafe_code)]). Built-in OpenRaft consensus, Epoch-Fenced ISR replication, KIP-405 S3 tiered storage, KIP-932 Share Groups, Web Console, and Prometheus metrics — zero ZooKeeper, zero JVM tuning.',
    ctaPrimary: 'Get Started',
    ctaBenchmarks: 'Explore Benchmarks',
    ctaGithub: 'Star on GitHub',
    cmdTabs: {
      standalone: 'Single Node',
      ephemeral: 'Ephemeral CI',
      cluster: '3-Node HA Cluster',
    },
    copied: 'Copied',
    copy: 'Copy',
    stats: {
      coldStartVal: '3 ms',
      coldStartLabel: 'Cold Start Ready',
      coldStartSub: '815× faster than Kafka 4.4 (2,446 ms)',
      coldReadVal: '535k msg/s',
      coldReadLabel: 'Cold-Read Catch-Up',
      coldReadSub: '4.12× total · 682.9 MB/s pure fetch',
      memoryVal: '440 MB',
      memoryLabel: 'Peak-Load RSS',
      memorySub: '2.63× lower than Kafka 4.4 (1,158 MB)',
      safeRustVal: '0 lines',
      safeRustLabel: 'unsafe Rust Code',
      safeRustSub: '#![forbid(unsafe_code)] · 84% coverage',
    },
  },
  benchmarks: {
    eyebrow: 'Verified Linux 6.8 Benchmarks',
    title: 'Measured Speed. Predictable Tail Latency.',
    subtitle:
      'Head-to-head on identical cloud hardware using Apache Kafka’s own kafka-producer-perf-test.sh and kafka-consumer-perf-test.sh — comparing RustKafka out-of-the-box default (100 ms periodic fdatasync) against Apache Kafka 4.4.0 and 4.2.2.',
    envBadge:
      'Tencent Cloud CVM · Ubuntu 24.04 (Linux 6.8) · 4 vCPU Intel Xeon 8576C · 7.4 GiB RAM · 12 Partitions, acks=1 · Kafka -Xmx3G',
    tabs: {
      throughput: 'Throughput (msg/s)',
      latency: 'Latency (avg & p99)',
      resources: 'Resources & 60.5 GiB Soak',
    },
    legendRk: 'RustKafka (Default 100ms fsync)',
    legendK44: 'Apache Kafka 4.4.0 (-Xmx3G)',
    legendK42: 'Apache Kafka 4.2.2 (-Xmx3G)',
    workloads: {
      w1: 'W1 · Single Producer',
      w2: 'W2 · Low Latency (linger=0)',
      w3: 'W3 · LZ4 Compressed Write',
      w4: 'W4 · 4 Concurrent Producers',
      w5: 'W5 · Single Cold-Read Consumer',
      w6: 'W6 · 4 Concurrent Consumers',
    },
    avgLatencyLabel: 'Avg Latency',
    p99LatencyLabel: 'p99 Latency',
    w2Note:
      'Transparent note: on W2 linger=0, RustKafka beats Kafka 4.4.0 on throughput (+2.0%), avg (-28%), and p50 (5 ms vs 9 ms), while Kafka 4.4.0 has slightly lower p99 (36 ms vs 51 ms).',
    resourceCards: {
      coldStartTitle: 'Cold Start Ready',
      coldStartRatio: '815× faster than Kafka 4.4.0 (2,446 ms)',
      rssTitle: 'Post-Benchmark RSS',
      rssRatio: '2.63× lower than Kafka 4.4.0 (1,158 MB)',
      binaryTitle: 'Single Static Binary',
      binarySub: 'Broker + Raft + CLI + Web UI + S3 + Kerberos in ~23 MB',
      fdsTitle: 'Bounded Open FDs',
      fdsSub: '216 FDs vs Kafka 4.4.0 (285) under 12-partition load',
    },
    soak: {
      title: '5-Minute Continuous 60.5 GiB Soak Endurance',
      subtitle:
        '70,000 msg/s sustained writes (21M msgs / 20.5 GiB) + 2 consumer groups reading 41M msgs (40.0 GiB), triggering ~640 segment rolls and ~540 retention deletions.',
      totalData: '60.5 GiB Total Flow',
      rssRange: '353–378 MB Flat RSS (Peak 388 MB)',
      rolls: '~640 Segment Rolls · 0 Leaks',
      writeLatency: '2.1 ms Avg Write (p99 34–35 ms)',
      chartCaption: 'Sampled Resident Set Size (RSS MB) over 315 seconds — zero memory or FD creep',
    },
    crash: {
      title: 'Verified Crash Recovery (kafka-verifiable-*)',
      b1Title: 'B1 · strict-sync + acks=all + SIGKILL',
      b1Desc: '5,000 / 5,000 acknowledged messages recovered (0 loss).',
      b2Title: 'B2 · periodic (100ms) + in-flight SIGKILL',
      b2Desc: '9,941 / 9,941 intact + 1,000 resumed = 10,941 / 10,941 verified.',
      b3Title: 'B3 · Immediate SIGTERM Controlled Shutdown',
      b3Desc: '1 ms graceful flush & exit; 20,000 / 20,000 intact on restart.',
    },
    footnote:
      'All benchmark numbers come directly from our Linux 6.8 single-host test report. Multi-node 72h physical cluster soak and bare-metal io_uring benchmarks are transparently listed on our roadmap.',
    viewReport: 'Read Full Testing Report',
  },
  deployment: {
    eyebrow: 'Operational Simplicity',
    title: 'Deploy in Seconds. Not Spreadsheets.',
    subtitle:
      'No JVM heap sizing, no GC pause firefighting, no ZooKeeper, and no 200+ mandatory KRaft properties. One self-contained binary adapts automatically to Docker/Kubernetes cgroup limits.',
    compareKafkaTitle: 'Traditional Kafka KRaft Setup',
    compareKafkaItems: [
      'Requires JDK runtime, -Xmx/-Xms heap tuning & G1GC/ZGC pauses',
      'Manual Cluster UUID + kafka-storage.sh format on every host',
      '15+ mandatory listeners, quorum voters & process.roles keys',
      '2–3 second cold startup for every kafka-topics.sh CLI invocation',
      'Separate deployment needed for Web UI (AKHQ / Kafka UI) & JMX exporter',
    ],
    compareRkTitle: 'RustKafka Single-Binary Experience',
    compareRkItems: [
      'One ~23 MB native binary — zero JVM, zero runtime dependencies',
      'Zero-config standalone start in 3 ms; 3 intuitive commands for HA cluster',
      'Container-aware auto-tuning for Docker & K8s cgroup v1/v2 CPU/memory',
      '10 ms built-in CLI (doctor, topic, group, cluster, perf) + standard kcat support',
      'Embedded Web Console (:18080), /metrics Prometheus, /healthz & /readyz built in',
    ],
    modeTabs: {
      single: 'Standalone',
      ephemeral: 'Ephemeral / CI',
      cluster: '3-Node HA Cluster',
      toml: 'Minimal TOML',
      cli: 'Built-in CLI',
    },
    modeDescs: {
      single:
        'Zero config. Starts Kafka on :9092, Raft on :9093, and Web Console + Prometheus on 127.0.0.1:18080 with durable storage in ./data.',
      ephemeral:
        'Ideal for local dev and automated CI pipelines. Uses an isolated temp directory and cleans up automatically on exit.',
      cluster:
        'Start a 3-node, 3-AZ Raft Quorum with automatic Cluster ID sync and Epoch-Fenced ISR replication — or test locally with scripts/cluster-3node.sh.',
      toml:
        'Human-readable units (7d, 1GB), safe defaults, and built-in TLS/mTLS, SASL SCRAM/OIDC/Kerberos, ACLs, and admin HTTP token auth.',
      cli:
        'Sub-10 ms native diagnostics, topic/group ops, quorum inspection, and built-in load generator — no JVM shell scripts required.',
    },
    binariesTitle: 'Prebuilt Cross-Platform Release Binaries (v0.1.9)',
    binariesSub:
      'Automated GitHub Releases with SHA256SUMS for Linux glibc, fully static Linux musl (Alpine/scratch containers), macOS, and Windows.',
    downloadBtn: 'Download v0.1.9 Releases',
  },
  console: {
    eyebrow: 'Built-in Management Console',
    title: 'A Full Enterprise Web UI — Compiled Inside the Binary.',
    subtitle:
      'Skip deploying and maintaining separate Kafka UI containers. Every RustKafka node embeds a fast, light/dark Web Console on :18080 alongside native Prometheus /metrics and Kubernetes readiness probes.',
    interactiveHint: 'Interactive preview — click tabs in the console below to explore real views',
    sidebar: {
      cluster: 'CLUSTER',
      overview: 'Overview',
      brokers: 'Brokers & Raft',
      data: 'DATA & GROUPS',
      topics: 'Topics',
      groups: 'Consumer Groups',
      txns: 'Txns & Share',
      ops: 'OPERATIONS',
      metrics: 'Metrics & Config',
      healthy: 'HEALTHY',
    },
    views: {
      overview: {
        kpis: {
          brokers: 'Active Brokers',
          topics: 'Topics',
          partitions: 'Partitions',
          urp: 'Under-Replicated',
          messages: 'Total Messages',
          storage: 'Disk Used',
        },
        throughputTitle: 'Live Throughput & Request Rate',
        latencyTitle: 'Request Latency Distribution',
        hotTopicsTitle: 'Hot Topics',
        colTopic: 'Topic',
        colParts: 'Partitions',
        colMsgs: 'Messages',
        colSize: 'Size',
      },
      brokers: {
        title: 'Cluster Topology (Kafka + OpenRaft Control Plane)',
        colNode: 'Node',
        colRole: 'Role',
        colKafka: 'Kafka Endpoint',
        colRaft: 'Raft RPC',
        colRack: 'Rack',
        colStatus: 'Status',
        leaderBadge: 'Controller Leader',
        followerBadge: 'Voter Follower',
        quorumNote: 'OpenRaft Term 7 · High Watermark 14,820 · All 3 voters synced (0 ms lag)',
      },
      topics: {
        listTitle: 'Topics & Partition ISR',
        browserTitle: 'Live Message Browser (orders.events)',
        inspectorTitle: 'Payload & Headers Inspector',
        produceBtn: '+ Produce Test Message',
        colOffset: 'Offset',
        colKey: 'Key',
        colPreview: 'Value Preview',
        headersLabel: 'Record Headers',
        payloadLabel: 'Formatted JSON Value',
      },
      groups: {
        title: 'Classic & KIP-848 Consumer Groups',
        colGroup: 'Group ID',
        colProtocol: 'Protocol',
        colState: 'State',
        colMembers: 'Members',
        colLag: 'Total Lag',
      },
      txns: {
        eosTitle: 'EOS Transaction Coordinator',
        shareTitle: 'KIP-932 Share Groups (Queue Consumption)',
        colTxnId: 'Transactional ID',
        colPid: 'Producer ID',
        colState: 'State',
        colParts: 'Partitions',
        colGroup: 'Share Group',
        colMembers: 'Members',
        colEpoch: 'Group Epoch',
      },
      metrics: {
        endpointsTitle: 'Operational Probes & REST API',
        promTitle: 'Live Prometheus /metrics Preview',
        configTitle: 'Effective Runtime Config (Secrets Redacted)',
        readyzDesc: 'Checks Raft leader, unfenced status, healthy data dirs & 0 offline partitions',
        healthzDesc: 'Process liveness probe for Kubernetes / load balancers',
        metricsDesc: 'Native Prometheus scrape endpoint — zero JMX exporter',
        overviewDesc: 'Authenticated JSON overview API (Bearer / Basic auth)',
      },
    },
    highlights: {
      zeroExtraTitle: 'Zero Sidecars to Deploy',
      zeroExtraDesc:
        'Embedded directly via include_str! inside the binary — immediately ready on 127.0.0.1:18080.',
      browserTitle: 'Message Browser & Test Producer',
      browserDesc:
        'Filter by partition, offset, or keyword; inspect JSON payloads & custom headers; send test records directly from the UI.',
      probesTitle: 'Native Prometheus & K8s Probes',
      probesDesc:
        'First-class /metrics, /healthz, and storage-aware /readyz endpoints with zero JVM JMX overhead.',
      authTitle: 'Hardened Production Boundary',
      authDesc:
        'Loopback-bound by default, protected with Bearer/Basic admin_http_token, redacted config secrets, and disableable Web UI.',
    },
  },
  architecture: {
    eyebrow: 'System Architecture & Security',
    title: 'Engineered for Correctness from Disk to Wire.',
    subtitle:
      'A clean 14-crate workspace with dual-plane Raft + ISR replication, atomic crash recovery, KIP-405 tiered storage, and zero-trust cluster security.',
    diagram: {
      clients: 'Kafka Clients (Java · Go · Python · Rust · Node · Flink · Spark · kcat)',
      brokerPlane: 'rk-broker · 77/77 Kafka 4.4 APIs · ACL & Quota Enforcement · Purgatory Long-Poll',
      controlPlane: 'Control Plane · OpenRaft Quorum · CRC32C Fsynced WAL · KIP-455 3-Phase Reassignment',
      dataPlane: 'Data Plane · Epoch-Fenced ISR / ELR · acks=all + min.insync.replicas · Cross-Node EOS RPC',
      storagePlane: 'rk-storage · Native RecordBatch v2 · 5 Codecs · Non-Destructive Compaction · KIP-405 S3 SigV4',
      opsPlane: 'rk-admin-http (Web UI / Prometheus / Probes) & rk-cli (doctor / topic / group / perf)',
    },
    cards: {
      safeRustTitle: '100% Safe Rust & Atomic Recovery',
      safeRustDesc:
        'Workspace-wide #![forbid(unsafe_code)]. TopicId disk generation isolation, atomic log-start-offset & HW checkpoints, full restart rebuild of ProducerState & LSO, and corrupt sealed segment quarantine without silent truncation.',
      protocolTitle: 'Schema-Driven Kafka Compatibility',
      protocolDesc:
        'Generated from 200 official Kafka 4.4.0 JSON schemas via rk-protocol-gen (preserving Kafka 3.9 lower-bound compatibility). Covers all 77/77 default Kafka 4.4.0 broker APIs, KIP-848 Consumer, KIP-890 Transactions v2, Raft-durable KIP-932 Share Groups, KIP-1071 Streams Groups, and JBOD AlterReplicaLogDirs.',
      eosTitle: 'EOS Transactions & Strict Consensus',
      eosDesc:
        'Idempotent dedup, takeover fencing & automatic ongoing-txn timeout abort, multi-replica marker HW replication wait, LSO-bounded compaction & cold reads, Raft-first OffsetCommit with per-topic ACL, and KIP-455 3-phase safe reassignment.',
      tieredTitle: 'KIP-405 Tiered Storage (Native S3)',
      tieredDesc:
        'Built-in zero-heavy-SDK AWS SigV4 S3 and local-dir cold backends. Transparently offloads sealed segments and serves offset-0 cold reads across S3 + hot segments.',
      securityTitle: 'Zero-Trust Enterprise Security',
      securityDesc:
        'Pure-Rust rustls TLS 1.2/1.3 & mTLS; SASL PLAIN, SCRAM-SHA-256/512, OAUTHBEARER with live OIDC JWKS key rotation, and 100% Rust Kerberos/GSSAPI; full Kafka API ACLs plus encrypted inter-broker & Raft links.',
      cratesTitle: '14 Cohesive Modular Crates',
      cratesDesc:
        'Cleanly separated storage, protocol, replication, raft, coordinator, security, and HTTP admin layers — easy to audit, test (84% LLVM line coverage), and maintain.',
    },
  },
  ecosystem: {
    eyebrow: 'Drop-In Compatibility',
    title: 'Keep Your Clients. Point Them at RustKafka.',
    subtitle:
      'Verified across 6 independent Kafka wire implementations, Apache Kafka 3.9–4.4, major stream processors, and real enterprise identity & object storage stacks.',
    zeroChangeLabel: 'Zero client code changes — just point bootstrap.servers to RustKafka',
    matrixTitle: 'Cross-Version × Multi-Stack Matrix',
    matrixBadge: '49 / 49 PASS',
    matrixDesc:
      '7 broker targets (Apache Kafka 3.9.2–4.4.0 + RustKafka) × 8 external client suites (incl. official kafka-clients 4.4.0) across 6 independent wire stacks.',
    streamsTitle: 'Heavy Stream Processing Verified',
    infraTitle: 'Real External Infrastructure Verified',
    streamsItems: [
      { name: 'Apache Kafka Streams 3.9.1', detail: 'RocksDB stateful WordCount + EXACTLY_ONCE_V2 reduce', time: '6.58s · PASS' },
      { name: 'Kafka Connect 3.9.2 (Distributed)', detail: 'REST API Source & Sink connectors + internal topics', time: '13.0s · PASS' },
      { name: 'Apache Flink 1.20.1', detail: 'KafkaSource → Stateful Sum → 2PC EXACTLY_ONCE Sink', time: '7.28s · PASS' },
      { name: 'Apache Spark 3.5.4', detail: 'Structured Streaming checkpoint resume + aggregation', time: '16.64s · PASS' },
    ],
    infraItems: [
      { name: 'VersityGW S3 Server', detail: 'Strict AWS4-HMAC-SHA256 offload, eviction & restart cold read', status: 'PASS' },
      { name: 'MIT krb5kdc + JDK JGSS', detail: 'Real keytab, mutual AP-REQ/AP-REP, GSS_Wrap & ACL mapping', status: 'PASS' },
      { name: 'Keycloak 26.0.0 OIDC', detail: 'RS256 client_credentials + remote JWKS & audience checks', status: 'PASS' },
      { name: 'Kafka 4.4.0 KafkaShareConsumer', detail: 'KIP-932 v2 acquire/ACK + Share Offsets Admin APIs (90–92)', status: 'PASS' },
    ],
    maturityTitle: 'Transparent Engineering Status (v0.1.9)',
    maturityDesc:
      'We publish both our verification suite and our full production-readiness audit & retest records openly — no hidden caveats.',
    maturityDone:
      'Closed in v0.1.9: Building on v0.1.8’s full zero-trust production audit (28 P0 + all P1/P2 items), completed a full 14-crate open-source engineering refactoring (60 large files decomposed into 159 cohesive modules + 16 integration test files, max file LOC reduced by 85%, 21 unused dependencies removed, rustfmt/CONTRIBUTING standards & CI formatting gate added, and 20+ deep coordinator/storage/security/redaction bugs fixed), with 146/146 workspace tests passing cleanly even under macOS default ulimit -n 256.',
    maturityNext:
      'Remaining physical-environment sign-off: running the bundled 3-node RF=3 soak harness (--mode external --duration-secs 259200) across 3 physical Linux failure domains with real power-loss testing (OpenRaft does not mix into Apache KRaft quorums in-place; production migration uses the Blue-Green workflow).',
    readReview: 'Read Production Readiness Audit',
  },
  footer: {
    ctaTitle: 'Start Streaming in 3 Milliseconds.',
    ctaSub: 'Download a single static binary for Linux, macOS, or Windows, or build straight from source with Cargo.',
    ctaDownload: 'Download v0.1.9',
    ctaStar: 'View on GitHub',
    tagline: 'Kafka-compatible distributed event streaming in 100% Safe Rust. Zero JVM, single binary, built-in console.',
    docsHeading: 'Documentation',
    projectHeading: 'Project',
    linkArch: 'System Architecture',
    linkOps: 'Deployment & HA Guide',
    linkTesting: 'Testing & Benchmark Report',
    linkReview: 'Production Readiness Review',
    linkReleases: 'GitHub Releases (v0.1.9)',
    linkIssues: 'Issues & Discussions',
    linkLicense: 'Apache-2.0 License',
    copyright: 'RustKafka · Open-source under Apache License 2.0',
  },
};
