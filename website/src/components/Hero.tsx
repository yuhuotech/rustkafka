import { useState } from 'react';
import { ArrowRight, Check, Copy, Gauge, Github, ShieldCheck, Terminal, Zap } from 'lucide-react';
import { GITHUB_REPO } from '../data/benchmarks';
import { useI18n } from '../i18n';

type CmdKey = 'standalone' | 'ephemeral' | 'cluster';

const HERO_COMMANDS: Record<CmdKey, { cmd: string; out: string[] }> = {
  standalone: {
    cmd: './rustkafka start',
    out: [
      'INFO rustkafka: single binary ready in 3 ms (mode=standalone, flush=periodic/100ms)',
      'INFO rk_broker: Kafka wire listening on 0.0.0.0:9092 (60 APIs, RecordBatch v0/v1/v2)',
      'INFO rk_admin:  Web Console & Prometheus ready at http://127.0.0.1:18080/',
    ],
  },
  ephemeral: {
    cmd: './rustkafka start --ephemeral',
    out: [
      'INFO rustkafka: ephemeral temp dir created (zero-residue cleanup on exit)',
      'INFO rk_broker: ready in 3 ms on 127.0.0.1:9092 · Web Console http://127.0.0.1:18080/',
      'INFO rk_raft:   single-node controller quorum elected (term=1, leader=1)',
    ],
  },
  cluster: {
    cmd: './scripts/cluster-3node.sh up --fresh',
    out: [
      '✓ Node 1 (rack-a) :39092 · Raft :39192 · Console http://127.0.0.1:38081/',
      '✓ Node 2 (rack-b) :39093 · Raft :39193 · Console http://127.0.0.1:38082/',
      '✓ Node 3 (rack-c) :39094 · Raft :39194 · Console http://127.0.0.1:38083/ (3 voters healthy)',
    ],
  },
};

export function Hero() {
  const { t } = useI18n();
  const [activeCmd, setActiveCmd] = useState<CmdKey>('standalone');
  const [copied, setCopied] = useState(false);

  const handleCopy = () => {
    navigator.clipboard?.writeText(HERO_COMMANDS[activeCmd].cmd).catch(() => {});
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <section id="top" className="hero-section">
      <div className="hero-bg-grid" aria-hidden="true" />
      <div className="hero-glow" aria-hidden="true" />

      <div className="container hero-inner">
        <div className="hero-badge-row">
          <span className="eyebrow-pill">
            <span className="pulse-dot" />
            {t.hero.badge}
          </span>
        </div>

        <h1 className="hero-title">
          <span>{t.hero.headlineLine1}</span>
          <span className="hero-accent">{t.hero.headlineAccent}</span>
        </h1>

        <p className="hero-subtitle">{t.hero.subtitle}</p>

        <div className="hero-ctas">
          <a href="#deployment" className="btn btn-primary btn-lg">
            <span>{t.hero.ctaPrimary}</span>
            <ArrowRight size={17} />
          </a>
          <a href="#benchmarks" className="btn btn-secondary btn-lg">
            <Gauge size={17} />
            <span>{t.hero.ctaBenchmarks}</span>
          </a>
          <a
            href={GITHUB_REPO}
            target="_blank"
            rel="noreferrer"
            className="btn btn-ghost btn-lg"
          >
            <Github size={17} />
            <span>{t.hero.ctaGithub}</span>
          </a>
        </div>

        {/* Interactive Terminal Strip */}
        <div className="hero-terminal">
          <div className="terminal-topbar">
            <div className="terminal-dots" aria-hidden="true">
              <span />
              <span />
              <span />
            </div>
            <div className="terminal-tabs" role="tablist">
              {(['standalone', 'ephemeral', 'cluster'] as CmdKey[]).map((key) => (
                <button
                  key={key}
                  type="button"
                  role="tab"
                  aria-selected={activeCmd === key}
                  className={`term-tab ${activeCmd === key ? 'active' : ''}`}
                  onClick={() => setActiveCmd(key)}
                >
                  {t.hero.cmdTabs[key]}
                </button>
              ))}
            </div>
            <button type="button" className="copy-btn" onClick={handleCopy}>
              {copied ? <Check size={14} /> : <Copy size={14} />}
              <span>{copied ? t.hero.copied : t.hero.copy}</span>
            </button>
          </div>
          <div className="terminal-body mono">
            <div className="term-cmd-line">
              <span className="term-prompt">$</span>
              <span>{HERO_COMMANDS[activeCmd].cmd}</span>
            </div>
            <div className="term-out">
              {HERO_COMMANDS[activeCmd].out.map((line, i) => (
                <div key={i} className="term-out-line">
                  {line}
                </div>
              ))}
            </div>
          </div>
        </div>

        {/* 4 Key Proof Stats */}
        <div className="hero-stats-grid">
          <div className="stat-card">
            <div className="stat-icon">
              <Zap size={18} />
            </div>
            <div className="stat-value mono">{t.hero.stats.coldStartVal}</div>
            <div className="stat-label">{t.hero.stats.coldStartLabel}</div>
            <div className="stat-sub">{t.hero.stats.coldStartSub}</div>
          </div>

          <div className="stat-card">
            <div className="stat-icon">
              <Gauge size={18} />
            </div>
            <div className="stat-value mono">{t.hero.stats.coldReadVal}</div>
            <div className="stat-label">{t.hero.stats.coldReadLabel}</div>
            <div className="stat-sub">{t.hero.stats.coldReadSub}</div>
          </div>

          <div className="stat-card">
            <div className="stat-icon">
              <Terminal size={18} />
            </div>
            <div className="stat-value mono">{t.hero.stats.memoryVal}</div>
            <div className="stat-label">{t.hero.stats.memoryLabel}</div>
            <div className="stat-sub">{t.hero.stats.memorySub}</div>
          </div>

          <div className="stat-card">
            <div className="stat-icon">
              <ShieldCheck size={18} />
            </div>
            <div className="stat-value mono">{t.hero.stats.safeRustVal}</div>
            <div className="stat-label">{t.hero.stats.safeRustLabel}</div>
            <div className="stat-sub">{t.hero.stats.safeRustSub}</div>
          </div>
        </div>
      </div>
    </section>
  );
}
