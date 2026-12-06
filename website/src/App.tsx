import { useEffect, useState } from 'react';
import { Architecture } from './components/Architecture';
import { Benchmarks } from './components/Benchmarks';
import { ConsoleShowcase } from './components/ConsoleShowcase';
import { Deployment } from './components/Deployment';
import { Ecosystem } from './components/Ecosystem';
import { Footer } from './components/Footer';
import { Hero } from './components/Hero';
import { Navbar } from './components/Navbar';
import { I18nProvider } from './i18n';

const THEME_KEY = 'rustkafka_theme';

function getInitialTheme(): 'dark' | 'light' {
  if (typeof window === 'undefined') return 'dark';
  const saved = window.localStorage.getItem(THEME_KEY);
  return saved === 'light' ? 'light' : 'dark';
}

export function App() {
  const [theme, setTheme] = useState<'dark' | 'light'>(getInitialTheme);

  useEffect(() => {
    document.documentElement.setAttribute('data-theme', theme);
    try {
      window.localStorage.setItem(THEME_KEY, theme);
    } catch {
      // Ignore storage errors
    }
  }, [theme]);

  const toggleTheme = () => setTheme((prev) => (prev === 'dark' ? 'light' : 'dark'));

  return (
    <I18nProvider>
      <div className="site-root">
        <Navbar theme={theme} onToggleTheme={toggleTheme} />
        <main>
          <Hero />
          <Benchmarks />
          <Deployment />
          <ConsoleShowcase />
          <Architecture />
          <Ecosystem />
        </main>
        <Footer theme={theme} />
      </div>
    </I18nProvider>
  );
}

export default App;
