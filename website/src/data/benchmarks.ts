export interface ThroughputBenchmark {
  id: string;
  labelKey: 'w1' | 'w2' | 'w3' | 'w4' | 'w5' | 'w6';
  spec: string;
  rkDefault: number;
  rkAsync: number;
  kafka44: number;
  kafka42: number;
  rkDefaultNote: string;
  kafka44Note: string;
  deltaBadge: string;
}

export interface LatencyBenchmark {
  id: string;
  labelKey: 'w1' | 'w2' | 'w3' | 'w4';
  spec: string;
  rkAvg: number;
  rkAvgDisplay: string;
  rkP99: number;
  rkP99Display: string;
  k44Avg: number;
  k44AvgDisplay: string;
  k44P99: number;
  k44P99Display: string;
  k42Avg: number;
  k42P99: number;
  avgBadge: string;
  p99Badge: string;
  noteKey?: 'w2Note';
}

export interface SoakPoint {
  sec: number;
  label: string;
  rssMb: number;
  peakMb: number;
  fds: number;
  diskMb: number;
}

export const GITHUB_REPO = 'https://github.com/yuhuotech/rustkafka';
export const GITHUB_RELEASES = 'https://github.com/yuhuotech/rustkafka/releases/tag/v0.1.7';
export const DOCS_TESTING_REPORT = `${GITHUB_REPO}/blob/main/docs/testing-report.md`;
export const DOCS_READINESS_REVIEW = `${GITHUB_REPO}/blob/main/docs/production-readiness-review-2026-12-06.md`;
export const DOCS_ARCHITECTURE = `${GITHUB_REPO}/blob/main/docs/architecture.md`;
export const DOCS_CLUSTER_OPS = `${GITHUB_REPO}/blob/main/docs/cluster-ops-and-dx.md`;

export const THROUGHPUT_BENCHMARKS: ThroughputBenchmark[] = [
  {
    id: 'W1',
    labelKey: 'w1',
    spec: '1M × 1 KB · batch=64KB · linger=5ms',
    rkDefault: 220459,
    rkAsync: 226757,
    kafka44: 158428,
    kafka42: 162206,
    rkDefaultNote: '215.3 MB/s',
    kafka44Note: '154.7 MB/s',
    deltaBadge: '+39.2%',
  },
  {
    id: 'W2',
    labelKey: 'w2',
    spec: '200k × 256 B · linger=0ms',
    rkDefault: 209644,
    rkAsync: 218103,
    kafka44: 205550,
    kafka42: 165563,
    rkDefaultNote: '51.2 MB/s',
    kafka44Note: '50.2 MB/s',
    deltaBadge: '+2.0%',
  },
  {
    id: 'W3',
    labelKey: 'w3',
    spec: '1M × 1 KB · LZ4 compression',
    rkDefault: 173250,
    rkAsync: 152323,
    kafka44: 117192,
    kafka42: 141323,
    rkDefaultNote: '169.2 MB/s',
    kafka44Note: '114.5 MB/s',
    deltaBadge: '+47.8%',
  },
  {
    id: 'W4',
    labelKey: 'w4',
    spec: '4 × 500k × 1 KB (2M msgs)',
    rkDefault: 157196,
    rkAsync: 157953,
    kafka44: 136323,
    kafka42: 136101,
    rkDefaultNote: '153.5 MB/s',
    kafka44Note: '133.1 MB/s',
    deltaBadge: '+15.3%',
  },
  {
    id: 'W5',
    labelKey: 'w5',
    spec: '1M × 1 KB cold-read catch-up',
    rkDefault: 535045,
    rkAsync: 575705,
    kafka44: 129786,
    kafka42: 107585,
    rkDefaultNote: '682.9 MB/s fetch',
    kafka44Note: '291.7 MB/s fetch',
    deltaBadge: '4.12×',
  },
  {
    id: 'W6',
    labelKey: 'w6',
    spec: '4 groups × 500k × 1 KB (2M msgs)',
    rkDefault: 280308,
    rkAsync: 282765,
    kafka44: 199581,
    kafka42: 205318,
    rkDefaultNote: '273.7 MB/s',
    kafka44Note: '194.9 MB/s',
    deltaBadge: '+40.4%',
  },
];

export const LATENCY_BENCHMARKS: LatencyBenchmark[] = [
  {
    id: 'W1',
    labelKey: 'w1',
    spec: '1M × 1 KB · batch=64KB · linger=5ms',
    rkAvg: 3.2,
    rkAvgDisplay: '3.20 ms',
    rkP99: 38,
    rkP99Display: '38 ms',
    k44Avg: 36.57,
    k44AvgDisplay: '36.57 ms',
    k44P99: 237,
    k44P99Display: '237 ms',
    k42Avg: 34.11,
    k42P99: 176,
    avgBadge: '11.4× lower',
    p99Badge: '6.2× lower',
  },
  {
    id: 'W3',
    labelKey: 'w3',
    spec: '1M × 1 KB · LZ4 compression',
    rkAvg: 2.77,
    rkAvgDisplay: '2.77 ms',
    rkP99: 62,
    rkP99Display: '62 ms',
    k44Avg: 77.8,
    k44AvgDisplay: '77.80 ms',
    k44P99: 752,
    k44P99Display: '752 ms',
    k42Avg: 29.3,
    k42P99: 430,
    avgBadge: '28.1× lower',
    p99Badge: '12.1× lower',
  },
  {
    id: 'W4',
    labelKey: 'w4',
    spec: '4 concurrent producers (2M msgs)',
    rkAvg: 13.9,
    rkAvgDisplay: '12.6–15.2 ms',
    rkP99: 167,
    rkP99Display: '158–176 ms',
    k44Avg: 212,
    k44AvgDisplay: '189–235 ms',
    k44P99: 698,
    k44P99Display: '645–750 ms',
    k42Avg: 398,
    k42P99: 1265,
    avgBadge: '15.2× lower',
    p99Badge: '4.1× lower',
  },
  {
    id: 'W2',
    labelKey: 'w2',
    spec: '200k × 256 B · linger=0ms',
    rkAvg: 8.39,
    rkAvgDisplay: '8.39 ms (p50 5ms)',
    rkP99: 51,
    rkP99Display: '51 ms',
    k44Avg: 11.67,
    k44AvgDisplay: '11.67 ms (p50 9ms)',
    k44P99: 36,
    k44P99Display: '36 ms',
    k42Avg: 17.82,
    k42P99: 47,
    avgBadge: '-28% avg / -44% p50',
    p99Badge: 'Kafka 4.4 p99: 36ms',
    noteKey: 'w2Note',
  },
];

export const SOAK_TIMELINE: SoakPoint[] = [
  { sec: 0, label: '0s', rssMb: 10, peakMb: 10, fds: 24, diskMb: 1 },
  { sec: 15, label: '15s', rssMb: 353, peakMb: 353, fds: 130, diskMb: 854 },
  { sec: 60, label: '60s', rssMb: 369, peakMb: 371, fds: 316, diskMb: 2881 },
  { sec: 120, label: '120s', rssMb: 377, peakMb: 377, fds: 319, diskMb: 2843 },
  { sec: 180, label: '180s', rssMb: 373, peakMb: 388, fds: 334, diskMb: 3125 },
  { sec: 240, label: '240s', rssMb: 374, peakMb: 388, fds: 316, diskMb: 3056 },
  { sec: 300, label: '300s', rssMb: 374, peakMb: 388, fds: 313, diskMb: 2986 },
  { sec: 315, label: '315s', rssMb: 378, peakMb: 388, fds: 300, diskMb: 2885 },
];

export const CLIENT_STACKS = [
  { name: 'Java (3.9)', lib: 'kafka-clients 3.9.1', cases: 22, stack: 'Official Java Wire' },
  { name: 'Java (4.4)', lib: 'kafka-clients 4.4.0', cases: 5, stack: 'Official Kafka 4.4.0' },
  { name: 'Go', lib: 'twmb/franz-go v1.18.1', cases: 16, stack: 'Modern Pure Go' },
  { name: 'Go (Sarama)', lib: 'IBM/sarama v1.62.0', cases: 10, stack: 'Classic Pure Go' },
  { name: 'Python', lib: 'confluent-kafka 2.16.2', cases: 17, stack: 'librdkafka (C)' },
  { name: 'Python (NG)', lib: 'kafka-python-ng 2.2.3', cases: 8, stack: 'Pure Python' },
  { name: 'Rust', lib: 'rdkafka 0.37', cases: 14, stack: 'librdkafka (C)' },
  { name: 'Node.js', lib: 'KafkaJS 2.2.4', cases: 10, stack: 'Pure JavaScript' },
];

export const RELEASE_TARGETS = [
  { target: 'linux-amd64', label: 'Linux x86_64 (glibc)', archive: 'tar.gz' },
  { target: 'linux-arm64', label: 'Linux ARM64 (glibc)', archive: 'tar.gz' },
  { target: 'linux-amd64-musl', label: 'Linux x86_64 (static musl)', archive: 'tar.gz' },
  { target: 'linux-arm64-musl', label: 'Linux ARM64 (static musl)', archive: 'tar.gz' },
  { target: 'macos-arm64', label: 'macOS Apple Silicon', archive: 'tar.gz' },
  { target: 'macos-amd64', label: 'macOS Intel x86_64', archive: 'tar.gz' },
  { target: 'windows-amd64', label: 'Windows x86_64 (MSVC)', archive: 'zip' },
];
