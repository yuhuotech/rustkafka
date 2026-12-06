import { useState } from 'react';
import {
  Activity,
  ArrowLeftRight,
  Database,
  LayoutDashboard,
  ListTree,
  Lock,
  Search,
  Server,
  Sparkles,
  Users,
} from 'lucide-react';
import { useI18n } from '../i18n';

type ConsoleView = 'overview' | 'brokers' | 'topics' | 'groups' | 'txns' | 'metrics';

const SAMPLE_MESSAGES = [
  {
    offset: 14820,
    partition: 0,
    key: 'ord-99241',
    preview: '{"event":"payment_settled","amount":199.5,"currency":"USD"}',
    headers: [
      { key: 'trace-id', value: '00-8a4c9f10b2e1-7c21' },
      { key: 'source', value: 'checkout-svc' },
    ],
    payload: `{
  "event": "payment_settled",
  "order_id": "ord-99241",
  "amount": 199.5,
  "currency": "USD",
  "eos_txn": "txn-payments-01"
}`,
  },
  {
    offset: 14821,
    partition: 0,
    key: 'ord-99242',
    preview: '{"event":"inventory_reserved","sku":"RK-NVME-4T","qty":2}',
    headers: [
      { key: 'trace-id', value: '00-4b2e1a9d0018-9d04' },
      { key: 'compression', value: 'lz4' },
    ],
    payload: `{
  "event": "inventory_reserved",
  "order_id": "ord-99242",
  "sku": "RK-NVME-4T",
  "qty": 2,
  "warehouse": "az-a"
}`,
  },
  {
    offset: 14822,
    partition: 1,
    key: 'ord-99243',
    preview: '{"event":"shipment_dispatched","carrier":"express"}',
    headers: [
      { key: 'trace-id', value: '00-7f01a8bc11e9-3a12' },
      { key: 'schema-ver', value: 'v2' },
    ],
    payload: `{
  "event": "shipment_dispatched",
  "order_id": "ord-99243",
  "carrier": "express",
  "priority": "high"
}`,
  },
];

export function ConsoleShowcase() {
  const { t } = useI18n();
  const [view, setView] = useState<ConsoleView>('overview');
  const [selectedMsgIdx, setSelectedMsgIdx] = useState(0);

  const v = t.console.views;
  const activeMsg = SAMPLE_MESSAGES[selectedMsgIdx];

  return (
    <section id="console" className="section">
      <div className="container">
        <div className="section-head">
          <div className="section-eyebrow">{t.console.eyebrow}</div>
          <h2 className="section-title">{t.console.title}</h2>
          <p className="section-subtitle">{t.console.subtitle}</p>
          <div className="interactive-hint">
            <Sparkles size={14} />
            <span>{t.console.interactiveHint}</span>
          </div>
        </div>

        {/* Browser Frame mimicking real crates/rk-admin-http/src/index.html */}
        <div className="console-frame">
          <div className="console-chrome">
            <div className="terminal-dots" aria-hidden="true">
              <span />
              <span />
              <span />
            </div>
            <div className="console-url mono">http://127.0.0.1:18080/ — RustKafka Console</div>
            <div className="console-port-pill mono">embedded · 0 sidecars</div>
          </div>

          <div className="console-shell">
            {/* Sidebar */}
            <aside className="console-sidebar">
              <div className="console-brand">
                <img src="/logo-dark.svg" alt="" width={20} height={22} />
                <span className="console-brand-name">RustKafka</span>
                <span className="console-ver mono">v0.1.5</span>
              </div>

              <div className="console-nav-group">{t.console.sidebar.cluster}</div>
              <button
                type="button"
                className={`console-nav-item ${view === 'overview' ? 'active' : ''}`}
                onClick={() => setView('overview')}
              >
                <LayoutDashboard size={14} />
                <span>{t.console.sidebar.overview}</span>
              </button>
              <button
                type="button"
                className={`console-nav-item ${view === 'brokers' ? 'active' : ''}`}
                onClick={() => setView('brokers')}
              >
                <Server size={14} />
                <span>{t.console.sidebar.brokers}</span>
                <span className="console-count mono">3</span>
              </button>

              <div className="console-nav-group">{t.console.sidebar.data}</div>
              <button
                type="button"
                className={`console-nav-item ${view === 'topics' ? 'active' : ''}`}
                onClick={() => setView('topics')}
              >
                <ListTree size={14} />
                <span>{t.console.sidebar.topics}</span>
                <span className="console-count mono">14</span>
              </button>
              <button
                type="button"
                className={`console-nav-item ${view === 'groups' ? 'active' : ''}`}
                onClick={() => setView('groups')}
              >
                <Users size={14} />
                <span>{t.console.sidebar.groups}</span>
                <span className="console-count mono">6</span>
              </button>
              <button
                type="button"
                className={`console-nav-item ${view === 'txns' ? 'active' : ''}`}
                onClick={() => setView('txns')}
              >
                <ArrowLeftRight size={14} />
                <span>{t.console.sidebar.txns}</span>
                <span className="console-count mono">3</span>
              </button>

              <div className="console-nav-group">{t.console.sidebar.ops}</div>
              <button
                type="button"
                className={`console-nav-item ${view === 'metrics' ? 'active' : ''}`}
                onClick={() => setView('metrics')}
              >
                <Activity size={14} />
                <span>{t.console.sidebar.metrics}</span>
              </button>

              <div className="console-sidebar-foot">
                <div className="console-health">
                  <span className="ok-dot" />
                  <span>{t.console.sidebar.healthy}</span>
                </div>
                <div className="mono console-foot-meta">Node 1 · Cluster (3/3)</div>
              </div>
            </aside>

            {/* Main Panel */}
            <div className="console-main">
              {view === 'overview' && (
                <div className="console-view-stack">
                  <div className="console-kpi-grid">
                    <div className="ckpi">
                      <span className="ckpi-lbl">{v.overview.kpis.brokers}</span>
                      <strong className="ckpi-val mono">3 / 3</strong>
                    </div>
                    <div className="ckpi">
                      <span className="ckpi-lbl">{v.overview.kpis.topics}</span>
                      <strong className="ckpi-val mono">14</strong>
                    </div>
                    <div className="ckpi">
                      <span className="ckpi-lbl">{v.overview.kpis.partitions}</span>
                      <strong className="ckpi-val mono">48</strong>
                    </div>
                    <div className="ckpi">
                      <span className="ckpi-lbl">{v.overview.kpis.urp}</span>
                      <strong className="ckpi-val mono ok-text">0</strong>
                    </div>
                    <div className="ckpi">
                      <span className="ckpi-lbl">{v.overview.kpis.messages}</span>
                      <strong className="ckpi-val mono">21.0M</strong>
                    </div>
                    <div className="ckpi">
                      <span className="ckpi-lbl">{v.overview.kpis.storage}</span>
                      <strong className="ckpi-val mono">2.88 GiB</strong>
                    </div>
                  </div>

                  <div className="console-grid-2">
                    <div className="cpanel">
                      <div className="cpanel-head">
                        <span>{v.overview.throughputTitle}</span>
                        <span className="mono ok-text">220.4k msg/s</span>
                      </div>
                      <div className="cpanel-body">
                        <svg viewBox="0 0 320 88" className="spark-svg" aria-hidden="true">
                          <defs>
                            <linearGradient id="cSpark" x1="0" y1="0" x2="0" y2="1">
                              <stop offset="0%" stopColor="#3b82f6" stopOpacity="0.32" />
                              <stop offset="100%" stopColor="#3b82f6" stopOpacity="0" />
                            </linearGradient>
                          </defs>
                          <path
                            d="M 0 64 L 32 52 L 64 46 L 96 49 L 128 36 L 160 30 L 192 33 L 224 22 L 256 26 L 288 18 L 320 20 L 320 88 L 0 88 Z"
                            fill="url(#cSpark)"
                          />
                          <path
                            d="M 0 64 L 32 52 L 64 46 L 96 49 L 128 36 L 160 30 L 192 33 L 224 22 L 256 26 L 288 18 L 320 20"
                            fill="none"
                            stroke="#3b82f6"
                            strokeWidth="2.2"
                          />
                          <path
                            d="M 0 74 L 32 70 L 64 68 L 96 66 L 128 60 L 160 58 L 192 61 L 224 55 L 256 57 L 288 52 L 320 53"
                            fill="none"
                            stroke="#10b981"
                            strokeWidth="1.8"
                          />
                        </svg>
                      </div>
                    </div>

                    <div className="cpanel">
                      <div className="cpanel-head">
                        <span>{v.overview.latencyTitle}</span>
                        <span className="mono muted">p50 1ms · p99 34ms</span>
                      </div>
                      <div className="cpanel-body lat-mini-list">
                        {[
                          { b: '< 1 ms', p: 58 },
                          { b: '1–5 ms', p: 32 },
                          { b: '5–20 ms', p: 8 },
                          { b: '20–50 ms', p: 2 },
                        ].map((row) => (
                          <div key={row.b} className="lat-mini-row mono">
                            <span>{row.b}</span>
                            <div className="lat-mini-track">
                              <div className="lat-mini-fill" style={{ width: `${row.p}%` }} />
                            </div>
                            <span>{row.p}%</span>
                          </div>
                        ))}
                      </div>
                    </div>
                  </div>

                  <div className="cpanel">
                    <div className="cpanel-head">
                      <span>{v.overview.hotTopicsTitle}</span>
                    </div>
                    <div className="ctable-wrap">
                      <table className="ctable">
                        <thead>
                          <tr>
                            <th>{v.overview.colTopic}</th>
                            <th>{v.overview.colParts}</th>
                            <th>{v.overview.colMsgs}</th>
                            <th>{v.overview.colSize}</th>
                          </tr>
                        </thead>
                        <tbody className="mono">
                          <tr>
                            <td>orders.events</td>
                            <td>12</td>
                            <td>12,480,210</td>
                            <td>1.64 GiB</td>
                          </tr>
                          <tr>
                            <td>payments.ledger</td>
                            <td>6</td>
                            <td>5,912,400</td>
                            <td>824 MiB</td>
                          </tr>
                          <tr>
                            <td>telemetry.clicks</td>
                            <td>12</td>
                            <td>2,610,000</td>
                            <td>418 MiB</td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                  </div>
                </div>
              )}

              {view === 'brokers' && (
                <div className="console-view-stack">
                  <div className="cpanel">
                    <div className="cpanel-head">
                      <span>{v.brokers.title}</span>
                      <span className="cpill cpill-ok mono">Quorum 3/3</span>
                    </div>
                    <div className="ctable-wrap">
                      <table className="ctable">
                        <thead>
                          <tr>
                            <th>{v.brokers.colNode}</th>
                            <th>{v.brokers.colRole}</th>
                            <th>{v.brokers.colKafka}</th>
                            <th>{v.brokers.colRaft}</th>
                            <th>{v.brokers.colRack}</th>
                            <th>{v.brokers.colStatus}</th>
                          </tr>
                        </thead>
                        <tbody className="mono">
                          <tr>
                            <td>node-1</td>
                            <td>
                              <span className="cpill cpill-accent">{v.brokers.leaderBadge}</span>
                            </td>
                            <td>10.0.0.1:9092</td>
                            <td>10.0.0.1:9093</td>
                            <td>az-a</td>
                            <td>
                              <span className="cpill cpill-ok">ONLINE</span>
                            </td>
                          </tr>
                          <tr>
                            <td>node-2</td>
                            <td>
                              <span className="cpill cpill-neutral">{v.brokers.followerBadge}</span>
                            </td>
                            <td>10.0.0.2:9092</td>
                            <td>10.0.0.2:9093</td>
                            <td>az-b</td>
                            <td>
                              <span className="cpill cpill-ok">ONLINE</span>
                            </td>
                          </tr>
                          <tr>
                            <td>node-3</td>
                            <td>
                              <span className="cpill cpill-neutral">{v.brokers.followerBadge}</span>
                            </td>
                            <td>10.0.0.3:9092</td>
                            <td>10.0.0.3:9093</td>
                            <td>az-c</td>
                            <td>
                              <span className="cpill cpill-ok">ONLINE</span>
                            </td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                    <div className="cpanel-foot mono">{v.brokers.quorumNote}</div>
                  </div>
                </div>
              )}

              {view === 'topics' && (
                <div className="console-view-stack">
                  <div className="cpanel">
                    <div className="cpanel-head">
                      <span>{v.topics.browserTitle}</span>
                      <span className="cpill cpill-accent">{v.topics.produceBtn}</span>
                    </div>
                    <div className="console-msg-split">
                      <div className="ctable-wrap">
                        <table className="ctable">
                          <thead>
                            <tr>
                              <th>{v.topics.colOffset}</th>
                              <th>{v.topics.colKey}</th>
                              <th>{v.topics.colPreview}</th>
                            </tr>
                          </thead>
                          <tbody className="mono">
                            {SAMPLE_MESSAGES.map((m, idx) => (
                              <tr
                                key={m.offset}
                                className={`clickable-row ${selectedMsgIdx === idx ? 'selected' : ''}`}
                                onClick={() => setSelectedMsgIdx(idx)}
                              >
                                <td>
                                  P{m.partition}#{m.offset}
                                </td>
                                <td>{m.key}</td>
                                <td className="msg-preview-cell">{m.preview}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>

                      <div className="inspector-box">
                        <div className="inspector-title">
                          <Search size={13} />
                          <span>{v.topics.inspectorTitle}</span>
                        </div>
                        <div className="inspector-sub">{v.topics.headersLabel}</div>
                        <div className="headers-chips mono">
                          {activeMsg.headers.map((h) => (
                            <span key={h.key} className="header-chip">
                              {h.key}: {h.value}
                            </span>
                          ))}
                        </div>
                        <div className="inspector-sub">{v.topics.payloadLabel}</div>
                        <pre className="inspector-pre mono">{activeMsg.payload}</pre>
                      </div>
                    </div>
                  </div>
                </div>
              )}

              {view === 'groups' && (
                <div className="console-view-stack">
                  <div className="cpanel">
                    <div className="cpanel-head">
                      <span>{v.groups.title}</span>
                      <span className="cpill cpill-ok mono">6 Stable</span>
                    </div>
                    <div className="ctable-wrap">
                      <table className="ctable">
                        <thead>
                          <tr>
                            <th>{v.groups.colGroup}</th>
                            <th>{v.groups.colProtocol}</th>
                            <th>{v.groups.colState}</th>
                            <th>{v.groups.colMembers}</th>
                            <th>{v.groups.colLag}</th>
                          </tr>
                        </thead>
                        <tbody className="mono">
                          <tr>
                            <td>orders-billing-v2</td>
                            <td>
                              <span className="cpill cpill-accent">KIP-848</span>
                            </td>
                            <td>
                              <span className="cpill cpill-ok">Stable</span>
                            </td>
                            <td>4</td>
                            <td className="ok-text">0</td>
                          </tr>
                          <tr>
                            <td>flink-risk-scoring</td>
                            <td>
                              <span className="cpill cpill-neutral">Classic</span>
                            </td>
                            <td>
                              <span className="cpill cpill-ok">Stable</span>
                            </td>
                            <td>6</td>
                            <td>12</td>
                          </tr>
                          <tr>
                            <td>connect-s3-sink</td>
                            <td>
                              <span className="cpill cpill-neutral">Connect</span>
                            </td>
                            <td>
                              <span className="cpill cpill-ok">Stable</span>
                            </td>
                            <td>3</td>
                            <td className="ok-text">0</td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                  </div>
                </div>
              )}

              {view === 'txns' && (
                <div className="console-view-stack">
                  <div className="cpanel">
                    <div className="cpanel-head">
                      <span>{v.txns.eosTitle}</span>
                    </div>
                    <div className="ctable-wrap">
                      <table className="ctable">
                        <thead>
                          <tr>
                            <th>{v.txns.colTxnId}</th>
                            <th>{v.txns.colPid}</th>
                            <th>{v.txns.colState}</th>
                            <th>{v.txns.colParts}</th>
                          </tr>
                        </thead>
                        <tbody className="mono">
                          <tr>
                            <td>txn-payments-01</td>
                            <td>10042 (ep 3)</td>
                            <td>
                              <span className="cpill cpill-ok">CompleteCommit</span>
                            </td>
                            <td>6</td>
                          </tr>
                          <tr>
                            <td>flink-2pc-sink-0</td>
                            <td>10089 (ep 1)</td>
                            <td>
                              <span className="cpill cpill-accent">Ongoing</span>
                            </td>
                            <td>3</td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                  </div>

                  <div className="cpanel">
                    <div className="cpanel-head">
                      <span>{v.txns.shareTitle}</span>
                    </div>
                    <div className="ctable-wrap">
                      <table className="ctable">
                        <thead>
                          <tr>
                            <th>{v.txns.colGroup}</th>
                            <th>{v.txns.colState}</th>
                            <th>{v.txns.colMembers}</th>
                            <th>{v.txns.colEpoch}</th>
                          </tr>
                        </thead>
                        <tbody className="mono">
                          <tr>
                            <td>share-jobs-workers</td>
                            <td>
                              <span className="cpill cpill-ok">Stable</span>
                            </td>
                            <td>8</td>
                            <td>4</td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                  </div>
                </div>
              )}

              {view === 'metrics' && (
                <div className="console-view-stack">
                  <div className="console-grid-2">
                    <div className="cpanel">
                      <div className="cpanel-head">
                        <span>{v.metrics.endpointsTitle}</span>
                      </div>
                      <div className="cpanel-body endpoint-list">
                        <div className="ep-row">
                          <code className="ep-path">/readyz</code>
                          <span>{v.metrics.readyzDesc}</span>
                        </div>
                        <div className="ep-row">
                          <code className="ep-path">/healthz</code>
                          <span>{v.metrics.healthzDesc}</span>
                        </div>
                        <div className="ep-row">
                          <code className="ep-path">/metrics</code>
                          <span>{v.metrics.metricsDesc}</span>
                        </div>
                        <div className="ep-row">
                          <code className="ep-path">/api/v1/overview</code>
                          <span>{v.metrics.overviewDesc}</span>
                        </div>
                      </div>
                    </div>

                    <div className="cpanel">
                      <div className="cpanel-head">
                        <span>{v.metrics.promTitle}</span>
                      </div>
                      <div className="cpanel-body">
                        <pre className="inspector-pre mono">{`rustkafka_messages_in_total 21004820
rustkafka_bytes_in_total 22015016960
rustkafka_under_replicated_partitions 0
rustkafka_offline_partitions 0
rustkafka_raft_term 7
rustkafka_hot_tail_bytes 142606336`}</pre>
                      </div>
                    </div>
                  </div>
                </div>
              )}
            </div>
          </div>
        </div>

        {/* 4 Console Highlight Cards */}
        <div className="highlight-grid-4">
          <div className="hl-card">
            <LayoutDashboard size={18} className="accent-icon" />
            <h3>{t.console.highlights.zeroExtraTitle}</h3>
            <p>{t.console.highlights.zeroExtraDesc}</p>
          </div>
          <div className="hl-card">
            <Database size={18} className="accent-icon" />
            <h3>{t.console.highlights.browserTitle}</h3>
            <p>{t.console.highlights.browserDesc}</p>
          </div>
          <div className="hl-card">
            <Activity size={18} className="accent-icon" />
            <h3>{t.console.highlights.probesTitle}</h3>
            <p>{t.console.highlights.probesDesc}</p>
          </div>
          <div className="hl-card">
            <Lock size={18} className="accent-icon" />
            <h3>{t.console.highlights.authTitle}</h3>
            <p>{t.console.highlights.authDesc}</p>
          </div>
        </div>
      </div>
    </section>
  );
}
