import { Boxes, Cloud, Cpu, FileCode2, Lock, ShieldCheck } from 'lucide-react';
import { useI18n } from '../i18n';

export function Architecture() {
  const { t } = useI18n();

  const cards = [
    {
      icon: ShieldCheck,
      title: t.architecture.cards.safeRustTitle,
      desc: t.architecture.cards.safeRustDesc,
      tag: '#![forbid(unsafe_code)]',
    },
    {
      icon: FileCode2,
      title: t.architecture.cards.protocolTitle,
      desc: t.architecture.cards.protocolDesc,
      tag: '200 Schemas · 77 APIs',
    },
    {
      icon: Cpu,
      title: t.architecture.cards.eosTitle,
      desc: t.architecture.cards.eosDesc,
      tag: 'EOS + KIP-455 + Raft',
    },
    {
      icon: Cloud,
      title: t.architecture.cards.tieredTitle,
      desc: t.architecture.cards.tieredDesc,
      tag: 'KIP-405 · AWS SigV4',
    },
    {
      icon: Lock,
      title: t.architecture.cards.securityTitle,
      desc: t.architecture.cards.securityDesc,
      tag: 'mTLS · SCRAM · OIDC · Krb5',
    },
    {
      icon: Boxes,
      title: t.architecture.cards.cratesTitle,
      desc: t.architecture.cards.cratesDesc,
      tag: '14 Crates · 84% Cov',
    },
  ];

  return (
    <section id="architecture" className="section section-alt">
      <div className="container">
        <div className="section-head">
          <div className="section-eyebrow">{t.architecture.eyebrow}</div>
          <h2 className="section-title">{t.architecture.title}</h2>
          <p className="section-subtitle">{t.architecture.subtitle}</p>
        </div>

        {/* Clean Dual-Plane Blueprint Diagram */}
        <div className="arch-diagram" id="security">
          <div className="arch-tier arch-clients">
            <span className="arch-tier-tag mono">WIRE</span>
            <span>{t.architecture.diagram.clients}</span>
          </div>
          <div className="arch-connector" aria-hidden="true">↓ TCP / rustls TLS 1.3 / mTLS · SASL (PLAIN · SCRAM · OIDC · Kerberos) ↓</div>

          <div className="arch-tier arch-broker">
            <span className="arch-tier-tag mono">BROKER</span>
            <span>{t.architecture.diagram.brokerPlane}</span>
          </div>

          <div className="arch-split">
            <div className="arch-tier arch-control">
              <span className="arch-tier-tag mono">CONTROL</span>
              <span>{t.architecture.diagram.controlPlane}</span>
            </div>
            <div className="arch-tier arch-data">
              <span className="arch-tier-tag mono">DATA</span>
              <span>{t.architecture.diagram.dataPlane}</span>
            </div>
          </div>

          <div className="arch-tier arch-storage">
            <span className="arch-tier-tag mono">STORAGE</span>
            <span>{t.architecture.diagram.storagePlane}</span>
          </div>

          <div className="arch-tier arch-ops">
            <span className="arch-tier-tag mono">OPS</span>
            <span>{t.architecture.diagram.opsPlane}</span>
          </div>
        </div>

        {/* 6 Core Engineering Cards */}
        <div className="arch-cards-grid">
          {cards.map((card) => {
            const Icon = card.icon;
            return (
              <article key={card.title} className="arch-card">
                <div className="arch-card-top">
                  <div className="arch-icon-box">
                    <Icon size={18} />
                  </div>
                  <span className="arch-tag mono">{card.tag}</span>
                </div>
                <h3>{card.title}</h3>
                <p>{card.desc}</p>
              </article>
            );
          })}
        </div>
      </div>
    </section>
  );
}
