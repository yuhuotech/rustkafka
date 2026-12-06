import { useState } from 'react';
import { Activity, ArrowUpRight, CheckCircle2, Cpu, HardDrive, Shield, Zap } from 'lucide-react';
import {
  DOCS_TESTING_REPORT,
  LATENCY_BENCHMARKS,
  SOAK_TIMELINE,
  THROUGHPUT_BENCHMARKS,
} from '../data/benchmarks';
import { useI18n } from '../i18n';

type BenchTab = 'throughput' | 'latency' | 'resources';

function formatNum(n: number) {
  return n.toLocaleString('en-US');
}

function SoakChart() {
  const width = 640;
  const height = 190;
  const padL = 46;
  const padR = 20;
  const padT = 18;
  const padB = 30;
  const maxY = 500;
  const maxX = 315;

  const toX = (sec: number) => padL + (sec / maxX) * (width - padL - padR);
  const toY = (mb: number) => padT + (1 - mb / maxY) * (height - padT - padB);

  const rssPath = SOAK_TIMELINE.map((p, idx) => `${idx === 0 ? 'M' : 'L'} ${toX(p.sec).toFixed(1)} ${toY(p.rssMb).toFixed(1)}`).join(' ');
  const peakPath = SOAK_TIMELINE.map((p, idx) => `${idx === 0 ? 'M' : 'L'} ${toX(p.sec).toFixed(1)} ${toY(p.peakMb).toFixed(1)}`).join(' ');
  const areaPath = `${rssPath} L ${toX(315).toFixed(1)} ${toY(0).toFixed(1)} L ${toX(0).toFixed(1)} ${toY(0).toFixed(1)} Z`;

  return (
    <svg viewBox={`0 0 ${width} ${height}`} className="soak-svg" role="img" aria-label="315s RSS stability chart">
      <defs>
        <linearGradient id="soakAreaGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor="var(--accent)" stopOpacity="0.28" />
          <stop offset="100%" stopColor="var(--accent)" stopOpacity="0.01" />
        </linearGradient>
      </defs>

      {[0, 125, 250, 375, 500].map((tick) => (
        <g key={tick}>
          <line
            x1={padL}
            y1={toY(tick)}
            x2={width - padR}
            y2={toY(tick)}
            stroke="var(--border)"
            strokeDasharray={tick === 0 ? undefined : '4 4'}
          />
          <text x={padL - 8} y={toY(tick) + 4} textAnchor="end" className="svg-axis-text">
            {tick}
          </text>
        </g>
      ))}

      <path d={areaPath} fill="url(#soakAreaGrad)" />
      <path d={peakPath} fill="none" stroke="var(--amber)" strokeWidth="1.5" strokeDasharray="5 4" />
      <path d={rssPath} fill="none" stroke="var(--accent)" strokeWidth="2.6" strokeLinejoin="round" />

      {SOAK_TIMELINE.map((p) => (
        <g key={p.sec}>
          <circle cx={toX(p.sec)} cy={toY(p.rssMb)} r="3.6" fill="var(--accent)" stroke="var(--surface)" strokeWidth="1.5" />
          <text x={toX(p.sec)} y={height - 8} textAnchor="middle" className="svg-axis-text">
            {p.label}
          </text>
        </g>
      ))}

      {/* Legend */}
      <g transform={`translate(${width - 235}, ${padT + 2})`}>
        <rect x="0" y="0" width="12" height="3" fill="var(--accent)" rx="1" />
        <text x="18" y="4" className="svg-legend-text">RSS (353–378 MB)</text>
        <line x1="128" y1="1.5" x2="144" y2="1.5" stroke="var(--amber)" strokeWidth="1.8" strokeDasharray="4 3" />
        <text x="150" y="4" className="svg-legend-text">Peak (388 MB)</text>
      </g>
    </svg>
  );
}

export function Benchmarks() {
  const { t } = useI18n();
  const [tab, setTab] = useState<BenchTab>('throughput');

  return (
    <section id="benchmarks" className="section">
      <div className="container">
        <div className="section-head">
          <div className="section-eyebrow">{t.benchmarks.eyebrow}</div>
          <h2 className="section-title">{t.benchmarks.title}</h2>
          <p className="section-subtitle">{t.benchmarks.subtitle}</p>
          <div className="env-pill mono">{t.benchmarks.envBadge}</div>
        </div>

        <div className="bench-controls">
          <div className="segmented-tabs" role="tablist">
            {(['throughput', 'latency', 'resources'] as BenchTab[]).map((item) => (
              <button
                key={item}
                type="button"
                role="tab"
                aria-selected={tab === item}
                className={`seg-tab ${tab === item ? 'active' : ''}`}
                onClick={() => setTab(item)}
              >
                {t.benchmarks.tabs[item]}
              </button>
            ))}
          </div>

          {tab !== 'resources' && (
            <div className="bench-legend">
              <span className="legend-item">
                <span className="legend-swatch swatch-rk" />
                {t.benchmarks.legendRk}
              </span>
              <span className="legend-item">
                <span className="legend-swatch swatch-k44" />
                {t.benchmarks.legendK44}
              </span>
              <span className="legend-item">
                <span className="legend-swatch swatch-k42" />
                {t.benchmarks.legendK42}
              </span>
            </div>
          )}
        </div>

        {tab === 'throughput' && (
          <div className="bench-grid-2">
            {THROUGHPUT_BENCHMARKS.map((item) => {
              const rowMax = Math.max(item.rkDefault, item.kafka44, item.kafka42) * 1.05;
              const rkPct = Math.max(8, (item.rkDefault / rowMax) * 100);
              const k44Pct = Math.max(6, (item.kafka44 / rowMax) * 100);
              const k42Pct = Math.max(6, (item.kafka42 / rowMax) * 100);

              return (
                <article key={item.id} className="bench-card">
                  <div className="bench-card-head">
                    <div>
                      <h3 className="bench-card-title">{t.benchmarks.workloads[item.labelKey]}</h3>
                      <div className="bench-card-spec mono">{item.spec}</div>
                    </div>
                    <span className="delta-badge mono">{item.deltaBadge}</span>
                  </div>

                  <div className="bar-group">
                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name rk-text">RustKafka</span>
                        <span className="bar-val mono">
                          <strong>{formatNum(item.rkDefault)}</strong> msg/s
                          <span className="bar-sub"> · {item.rkDefaultNote}</span>
                        </span>
                      </div>
                      <div className="bar-track">
                        <div className="bar-fill fill-rk" style={{ width: `${rkPct}%` }} />
                      </div>
                    </div>

                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name">Kafka 4.4.0</span>
                        <span className="bar-val mono">
                          {formatNum(item.kafka44)} msg/s
                          <span className="bar-sub"> · {item.kafka44Note}</span>
                        </span>
                      </div>
                      <div className="bar-track">
                        <div className="bar-fill fill-k44" style={{ width: `${k44Pct}%` }} />
                      </div>
                    </div>

                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name muted">Kafka 4.2.2</span>
                        <span className="bar-val mono muted">{formatNum(item.kafka42)} msg/s</span>
                      </div>
                      <div className="bar-track">
                        <div className="bar-fill fill-k42" style={{ width: `${k42Pct}%` }} />
                      </div>
                    </div>
                  </div>
                </article>
              );
            })}
          </div>
        )}

        {tab === 'latency' && (
          <div className="bench-grid-2">
            {LATENCY_BENCHMARKS.map((item) => {
              const avgMax = Math.max(item.rkAvg, item.k44Avg, item.k42Avg);
              const p99Max = Math.max(item.rkP99, item.k44P99, item.k42P99);

              return (
                <article key={item.id} className="bench-card">
                  <div className="bench-card-head">
                    <div>
                      <h3 className="bench-card-title">{t.benchmarks.workloads[item.labelKey]}</h3>
                      <div className="bench-card-spec mono">{item.spec}</div>
                    </div>
                    <span className="delta-badge mono">{item.avgBadge}</span>
                  </div>

                  <div className="lat-section">
                    <div className="lat-subhead">
                      <span>{t.benchmarks.avgLatencyLabel}</span>
                      <span className="mono muted">lower is better</span>
                    </div>
                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name rk-text">RustKafka</span>
                        <span className="bar-val mono">
                          <strong>{item.rkAvgDisplay}</strong>
                        </span>
                      </div>
                      <div className="bar-track">
                        <div
                          className="bar-fill fill-rk"
                          style={{ width: `${Math.max(4, (item.rkAvg / avgMax) * 100)}%` }}
                        />
                      </div>
                    </div>
                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name">Kafka 4.4.0</span>
                        <span className="bar-val mono">{item.k44AvgDisplay}</span>
                      </div>
                      <div className="bar-track">
                        <div
                          className="bar-fill fill-k44"
                          style={{ width: `${Math.max(6, (item.k44Avg / avgMax) * 100)}%` }}
                        />
                      </div>
                    </div>
                  </div>

                  <div className="lat-section">
                    <div className="lat-subhead">
                      <span>{t.benchmarks.p99LatencyLabel}</span>
                      <span className="mono">{item.p99Badge}</span>
                    </div>
                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name rk-text">RustKafka</span>
                        <span className="bar-val mono">
                          <strong>{item.rkP99Display}</strong>
                        </span>
                      </div>
                      <div className="bar-track">
                        <div
                          className="bar-fill fill-rk"
                          style={{ width: `${Math.max(4, (item.rkP99 / p99Max) * 100)}%` }}
                        />
                      </div>
                    </div>
                    <div className="bar-row">
                      <div className="bar-row-meta">
                        <span className="bar-name">Kafka 4.4.0</span>
                        <span className="bar-val mono">{item.k44P99Display}</span>
                      </div>
                      <div className="bar-track">
                        <div
                          className="bar-fill fill-k44"
                          style={{ width: `${Math.max(6, (item.k44P99 / p99Max) * 100)}%` }}
                        />
                      </div>
                    </div>
                  </div>

                  {item.noteKey && <p className="bench-inline-note">{t.benchmarks.w2Note}</p>}
                </article>
              );
            })}
          </div>
        )}

        {tab === 'resources' && (
          <div className="resources-stack">
            <div className="res-cards-grid">
              <div className="res-card">
                <div className="res-card-top">
                  <Zap size={17} className="accent-icon" />
                  <span>{t.benchmarks.resourceCards.coldStartTitle}</span>
                </div>
                <div className="res-big mono">3 ms</div>
                <div className="res-sub">{t.benchmarks.resourceCards.coldStartRatio}</div>
              </div>

              <div className="res-card">
                <div className="res-card-top">
                  <Cpu size={17} className="accent-icon" />
                  <span>{t.benchmarks.resourceCards.rssTitle}</span>
                </div>
                <div className="res-big mono">440 MB</div>
                <div className="res-sub">{t.benchmarks.resourceCards.rssRatio}</div>
              </div>

              <div className="res-card">
                <div className="res-card-top">
                  <HardDrive size={17} className="accent-icon" />
                  <span>{t.benchmarks.resourceCards.binaryTitle}</span>
                </div>
                <div className="res-big mono">~23 MB</div>
                <div className="res-sub">{t.benchmarks.resourceCards.binarySub}</div>
              </div>

              <div className="res-card">
                <div className="res-card-top">
                  <Activity size={17} className="accent-icon" />
                  <span>{t.benchmarks.resourceCards.fdsTitle}</span>
                </div>
                <div className="res-big mono">216 FDs</div>
                <div className="res-sub">{t.benchmarks.resourceCards.fdsSub}</div>
              </div>
            </div>

            <div className="soak-crash-grid">
              <div className="soak-panel">
                <div className="soak-head">
                  <h3>{t.benchmarks.soak.title}</h3>
                  <p>{t.benchmarks.soak.subtitle}</p>
                </div>
                <div className="soak-pills">
                  <span className="soak-pill mono">{t.benchmarks.soak.totalData}</span>
                  <span className="soak-pill mono">{t.benchmarks.soak.rssRange}</span>
                  <span className="soak-pill mono">{t.benchmarks.soak.rolls}</span>
                  <span className="soak-pill mono">{t.benchmarks.soak.writeLatency}</span>
                </div>
                <SoakChart />
                <div className="soak-caption">{t.benchmarks.soak.chartCaption}</div>
              </div>

              <div className="crash-panel">
                <div className="crash-head">
                  <Shield size={18} className="ok-icon" />
                  <h3>{t.benchmarks.crash.title}</h3>
                </div>
                <div className="crash-list">
                  <div className="crash-item">
                    <CheckCircle2 size={17} className="ok-icon shrink-0" />
                    <div>
                      <div className="crash-item-title">{t.benchmarks.crash.b1Title}</div>
                      <div className="crash-item-desc">{t.benchmarks.crash.b1Desc}</div>
                    </div>
                  </div>
                  <div className="crash-item">
                    <CheckCircle2 size={17} className="ok-icon shrink-0" />
                    <div>
                      <div className="crash-item-title">{t.benchmarks.crash.b2Title}</div>
                      <div className="crash-item-desc">{t.benchmarks.crash.b2Desc}</div>
                    </div>
                  </div>
                  <div className="crash-item">
                    <CheckCircle2 size={17} className="ok-icon shrink-0" />
                    <div>
                      <div className="crash-item-title">{t.benchmarks.crash.b3Title}</div>
                      <div className="crash-item-desc">{t.benchmarks.crash.b3Desc}</div>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
        )}

        <div className="bench-footer">
          <p>{t.benchmarks.footnote}</p>
          <a href={DOCS_TESTING_REPORT} target="_blank" rel="noreferrer" className="text-link">
            <span>{t.benchmarks.viewReport}</span>
            <ArrowUpRight size={15} />
          </a>
        </div>
      </div>
    </section>
  );
}
