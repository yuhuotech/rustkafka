import { Download, Github } from 'lucide-react';
import {
  DOCS_ARCHITECTURE,
  DOCS_CLUSTER_OPS,
  DOCS_READINESS_REVIEW,
  DOCS_TESTING_REPORT,
  GITHUB_RELEASES,
  GITHUB_REPO,
} from '../data/benchmarks';
import { LOCALES, useI18n } from '../i18n';

interface FooterProps {
  theme: 'dark' | 'light';
}

export function Footer({ theme }: FooterProps) {
  const { locale, setLocale, t } = useI18n();

  return (
    <footer className="footer">
      <div className="container">
        {/* Final CTA Banner */}
        <div className="cta-banner">
          <div className="cta-banner-glow" aria-hidden="true" />
          <div className="cta-banner-content">
            <h2>{t.footer.ctaTitle}</h2>
            <p>{t.footer.ctaSub}</p>
            <div className="cta-actions">
              <a href={GITHUB_RELEASES} target="_blank" rel="noreferrer" className="btn btn-primary btn-lg">
                <Download size={17} />
                <span>{t.footer.ctaDownload}</span>
              </a>
              <a href={GITHUB_REPO} target="_blank" rel="noreferrer" className="btn btn-secondary btn-lg">
                <Github size={17} />
                <span>{t.footer.ctaStar}</span>
              </a>
            </div>
          </div>
        </div>

        {/* Footer Links Grid */}
        <div className="footer-grid">
          <div className="footer-brand">
            <a href="#top" className="brand-link">
              <img
                src={theme === 'dark' ? '/logo-dark.svg' : '/logo.svg'}
                alt="RustKafka logo"
                width={26}
                height={28}
              />
              <span className="brand-name">RustKafka</span>
              <span className="version-pill mono">v0.1.9</span>
            </a>
            <p className="footer-tagline">{t.footer.tagline}</p>
            <div className="footer-langs">
              {LOCALES.map((opt) => (
                <button
                  key={opt.code}
                  type="button"
                  className={`pill-btn ${opt.code === locale ? 'active' : ''}`}
                  onClick={() => setLocale(opt.code)}
                >
                  {opt.nativeLabel}
                </button>
              ))}
            </div>
          </div>

          <div className="footer-col">
            <h4>{t.footer.docsHeading}</h4>
            <a href={DOCS_ARCHITECTURE} target="_blank" rel="noreferrer">
              {t.footer.linkArch}
            </a>
            <a href={DOCS_CLUSTER_OPS} target="_blank" rel="noreferrer">
              {t.footer.linkOps}
            </a>
            <a href={DOCS_TESTING_REPORT} target="_blank" rel="noreferrer">
              {t.footer.linkTesting}
            </a>
            <a href={DOCS_READINESS_REVIEW} target="_blank" rel="noreferrer">
              {t.footer.linkReview}
            </a>
          </div>

          <div className="footer-col">
            <h4>{t.footer.projectHeading}</h4>
            <a href={GITHUB_RELEASES} target="_blank" rel="noreferrer">
              {t.footer.linkReleases}
            </a>
            <a href={`${GITHUB_REPO}/issues`} target="_blank" rel="noreferrer">
              {t.footer.linkIssues}
            </a>
            <a href={`${GITHUB_REPO}/blob/main/LICENSE`} target="_blank" rel="noreferrer">
              {t.footer.linkLicense}
            </a>
          </div>
        </div>

        <div className="footer-bottom">
          <span>{t.footer.copyright}</span>
          <span className="mono">github.com/yuhuotech/rustkafka</span>
        </div>
      </div>
    </footer>
  );
}
