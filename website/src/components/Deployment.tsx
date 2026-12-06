import { useState } from 'react';
import { Check, Copy, Download, MinusCircle, PlusCircle } from 'lucide-react';
import { GITHUB_RELEASES, RELEASE_TARGETS } from '../data/benchmarks';
import { useI18n } from '../i18n';

type DeployTab = 'single' | 'ephemeral' | 'cluster' | 'toml' | 'cli';

const DEPLOY_SNIPPETS: Record<DeployTab, string> = {
  single: `# Zero config: starts Kafka :9092, Raft :9093, Web UI 127.0.0.1:18080
./rustkafka start

# Or build from source (Rust >= 1.90, Edition 2024)
git clone https://github.com/yuhuotech/rustkafka.git
cd rustkafka && cargo build --release --locked --bin rustkafka`,

  ephemeral: `# Isolated temp directory — auto-cleaned on process exit
./rustkafka start --ephemeral --listen 127.0.0.1:29098

# Custom port for CI pipelines
./rustkafka start --ephemeral --http-addr 127.0.0.1:28080`,

  cluster: `# Multi-host 3-node, 3-AZ Raft Quorum + ISR cluster
# Host 1 (10.0.0.1)
rustkafka start --cluster --node-id 1 --advertise 10.0.0.1 --rack az-a --data-dir /var/lib/rustkafka

# Host 2 (10.0.0.2)
rustkafka start --cluster --node-id 2 --advertise 10.0.0.2 --rack az-b --join 10.0.0.1:9093

# Host 3 (10.0.0.3)
rustkafka start --cluster --node-id 3 --advertise 10.0.0.3 --rack az-c --join 10.0.0.1:9093

# Or launch a real 3-node cluster locally in one command:
./scripts/cluster-3node.sh up --fresh`,

  toml: `# rustkafka.toml — clean, human-readable production config
mode = "cluster"
node_id = 1
advertise_host = "10.0.0.1"
rack = "az-a"
http_addr = "127.0.0.1:18080"
data_dirs = ["/var/lib/rustkafka/data"]

[defaults]
replication_factor = 3
min_insync_replicas = 2
retention = "7d"

[security]
tls = true
require_client_cert = true
auth = "scram"
acl_enabled = true
admin_http_token = "replace-with-strong-token"
cluster_tls = true
cluster_auth_token = "replace-with-cluster-secret"`,

  cli: `# Sub-10ms native CLI — zero JVM startup wait
rustkafka doctor                                      # Preflight OS, disk & config check
rustkafka config                                      # Print effective auto-tuned config
rustkafka topic create orders --partitions 6 -r 3     # Manage topics via Kafka protocol
rustkafka group list                                  # Inspect consumer groups & lag
rustkafka cluster quorum                              # Real OpenRaft term & voter lag
rustkafka perf --topic orders --records 50000 --compression lz4`,
};

export function Deployment() {
  const { t } = useI18n();
  const [tab, setTab] = useState<DeployTab>('single');
  const [copied, setCopied] = useState(false);

  const copySnippet = () => {
    navigator.clipboard?.writeText(DEPLOY_SNIPPETS[tab]).catch(() => {});
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <section id="deployment" className="section section-alt">
      <div className="container">
        <div className="section-head">
          <div className="section-eyebrow">{t.deployment.eyebrow}</div>
          <h2 className="section-title">{t.deployment.title}</h2>
          <p className="section-subtitle">{t.deployment.subtitle}</p>
        </div>

        {/* Before vs After Comparison */}
        <div className="compare-grid">
          <div className="compare-card compare-old">
            <h3 className="compare-title">{t.deployment.compareKafkaTitle}</h3>
            <ul className="compare-list">
              {t.deployment.compareKafkaItems.map((item, i) => (
                <li key={i}>
                  <MinusCircle size={16} className="muted-icon shrink-0" />
                  <span>{item}</span>
                </li>
              ))}
            </ul>
          </div>

          <div className="compare-card compare-new">
            <h3 className="compare-title">{t.deployment.compareRkTitle}</h3>
            <ul className="compare-list">
              {t.deployment.compareRkItems.map((item, i) => (
                <li key={i}>
                  <PlusCircle size={16} className="accent-icon shrink-0" />
                  <span>{item}</span>
                </li>
              ))}
            </ul>
          </div>
        </div>

        {/* Interactive Mode Switcher */}
        <div className="deploy-code-box">
          <div className="deploy-tabs-bar">
            <div className="deploy-tabs" role="tablist">
              {(['single', 'ephemeral', 'cluster', 'toml', 'cli'] as DeployTab[]).map((key) => (
                <button
                  key={key}
                  type="button"
                  role="tab"
                  aria-selected={tab === key}
                  className={`deploy-tab ${tab === key ? 'active' : ''}`}
                  onClick={() => setTab(key)}
                >
                  {t.deployment.modeTabs[key]}
                </button>
              ))}
            </div>
            <button type="button" className="copy-btn" onClick={copySnippet}>
              {copied ? <Check size={14} /> : <Copy size={14} />}
              <span>{copied ? t.hero.copied : t.hero.copy}</span>
            </button>
          </div>

          <div className="deploy-desc">{t.deployment.modeDescs[tab]}</div>
          <pre className="code-pre mono">
            <code>{DEPLOY_SNIPPETS[tab]}</code>
          </pre>
        </div>

        {/* Cross-Platform Release Matrix */}
        <div className="binaries-panel">
          <div className="binaries-head">
            <div>
              <h3>{t.deployment.binariesTitle}</h3>
              <p>{t.deployment.binariesSub}</p>
            </div>
            <a
              href={GITHUB_RELEASES}
              target="_blank"
              rel="noreferrer"
              className="btn btn-primary"
            >
              <Download size={16} />
              <span>{t.deployment.downloadBtn}</span>
            </a>
          </div>

          <div className="targets-grid">
            {RELEASE_TARGETS.map((item) => (
              <a
                key={item.target}
                href={GITHUB_RELEASES}
                target="_blank"
                rel="noreferrer"
                className="target-chip"
              >
                <span className="target-name">{item.label}</span>
                <span className="target-file mono">.{item.archive}</span>
              </a>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}
