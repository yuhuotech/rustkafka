import { useEffect, useRef, useState } from 'react';
import { ChevronDown, Github, Globe, Menu, Moon, Sun, X } from 'lucide-react';
import { GITHUB_REPO } from '../data/benchmarks';
import { LOCALES, useI18n } from '../i18n';

interface NavbarProps {
  theme: 'dark' | 'light';
  onToggleTheme: () => void;
}

export function Navbar({ theme, onToggleTheme }: NavbarProps) {
  const { locale, setLocale, t } = useI18n();
  const [langOpen, setLangOpen] = useState(false);
  const [mobileOpen, setMobileOpen] = useState(false);
  const dropdownRef = useRef<HTMLDivElement>(null);

  const currentLocale = LOCALES.find((l) => l.code === locale) ?? LOCALES[0];

  useEffect(() => {
    function handleOutside(e: MouseEvent) {
      if (dropdownRef.current && !dropdownRef.current.contains(e.target as Node)) {
        setLangOpen(false);
      }
    }
    document.addEventListener('mousedown', handleOutside);
    return () => document.removeEventListener('mousedown', handleOutside);
  }, []);

  const navLinks = [
    { href: '#benchmarks', label: t.nav.benchmarks },
    { href: '#deployment', label: t.nav.deployment },
    { href: '#console', label: t.nav.console },
    { href: '#architecture', label: t.nav.architecture },
    { href: '#ecosystem', label: t.nav.ecosystem },
  ];

  return (
    <header className="navbar">
      <div className="container navbar-inner">
        <a href="#top" className="brand-link" aria-label="RustKafka Home">
          <img
            src={theme === 'dark' ? '/logo-dark.svg' : '/logo.svg'}
            alt="RustKafka logo"
            className="brand-logo"
            width={28}
            height={30}
          />
          <span className="brand-name">RustKafka</span>
          <span className="version-pill mono">v0.1.7</span>
        </a>

        <nav className="nav-links" aria-label="Main navigation">
          {navLinks.map((link) => (
            <a key={link.href} href={link.href} className="nav-link">
              {link.label}
            </a>
          ))}
        </nav>

        <div className="nav-actions">
          <div className="lang-dropdown" ref={dropdownRef}>
            <button
              type="button"
              className="icon-btn lang-trigger"
              onClick={() => setLangOpen((o) => !o)}
              aria-expanded={langOpen}
              aria-haspopup="listbox"
              aria-label="Select language"
            >
              <Globe size={15} />
              <span>{currentLocale.shortLabel}</span>
              <ChevronDown size={13} className={langOpen ? 'rot-180' : ''} />
            </button>
            {langOpen && (
              <div className="lang-menu" role="listbox" aria-label="Language options">
                {LOCALES.map((opt) => (
                  <button
                    key={opt.code}
                    type="button"
                    role="option"
                    aria-selected={opt.code === locale}
                    className={`lang-option ${opt.code === locale ? 'active' : ''}`}
                    onClick={() => {
                      setLocale(opt.code);
                      setLangOpen(false);
                    }}
                  >
                    <span>{opt.nativeLabel}</span>
                    <span className="mono lang-code">{opt.code}</span>
                  </button>
                ))}
              </div>
            )}
          </div>

          <button
            type="button"
            className="icon-btn"
            onClick={onToggleTheme}
            title={theme === 'dark' ? t.nav.themeLight : t.nav.themeDark}
            aria-label={theme === 'dark' ? t.nav.themeLight : t.nav.themeDark}
          >
            {theme === 'dark' ? <Sun size={16} /> : <Moon size={16} />}
          </button>

          <a
            href={GITHUB_REPO}
            target="_blank"
            rel="noreferrer"
            className="icon-btn github-btn"
            aria-label="GitHub Repository"
          >
            <Github size={16} />
          </a>

          <a href="#deployment" className="btn btn-primary btn-sm nav-cta">
            {t.nav.getStarted}
          </a>

          <button
            type="button"
            className="icon-btn mobile-toggle"
            onClick={() => setMobileOpen((v) => !v)}
            aria-label="Toggle navigation menu"
            aria-expanded={mobileOpen}
          >
            {mobileOpen ? <X size={18} /> : <Menu size={18} />}
          </button>
        </div>
      </div>

      {mobileOpen && (
        <div className="mobile-drawer">
          <div className="container mobile-drawer-inner">
            {navLinks.map((link) => (
              <a
                key={link.href}
                href={link.href}
                className="mobile-link"
                onClick={() => setMobileOpen(false)}
              >
                {link.label}
              </a>
            ))}
            <div className="mobile-lang-row">
              {LOCALES.map((opt) => (
                <button
                  key={opt.code}
                  type="button"
                  className={`pill-btn ${opt.code === locale ? 'active' : ''}`}
                  onClick={() => {
                    setLocale(opt.code);
                    setMobileOpen(false);
                  }}
                >
                  {opt.nativeLabel}
                </button>
              ))}
            </div>
          </div>
        </div>
      )}
    </header>
  );
}
