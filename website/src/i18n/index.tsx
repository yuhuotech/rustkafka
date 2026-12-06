import { createContext, useContext, useEffect, useState, type ReactNode } from 'react';
import { en } from './en';
import { ja } from './ja';
import { ko } from './ko';
import { LOCALES, type Dictionary, type Locale } from './types';
import { zhCN } from './zh-CN';
import { zhTW } from './zh-TW';

const DICTIONARIES: Record<Locale, Dictionary> = {
  en,
  'zh-CN': zhCN,
  'zh-TW': zhTW,
  ja,
  ko,
};

const STORAGE_KEY = 'rustkafka_lang';

function isValidLocale(value: string | null): value is Locale {
  return value !== null && Object.prototype.hasOwnProperty.call(DICTIONARIES, value);
}

function getInitialLocale(): Locale {
  if (typeof window === 'undefined') return 'en';
  const queryLang = new URLSearchParams(window.location.search).get('lang');
  if (isValidLocale(queryLang)) return queryLang;
  const saved = window.localStorage.getItem(STORAGE_KEY);
  if (isValidLocale(saved)) return saved;
  // Strictly default to English on first visit as required.
  return 'en';
}

interface I18nContextValue {
  locale: Locale;
  setLocale: (next: Locale) => void;
  t: Dictionary;
}

const I18nContext = createContext<I18nContextValue>({
  locale: 'en',
  setLocale: () => {},
  t: en,
});

export function I18nProvider({ children }: { children: ReactNode }) {
  const [locale, setLocaleState] = useState<Locale>(getInitialLocale);

  const setLocale = (next: Locale) => {
    setLocaleState(next);
    try {
      window.localStorage.setItem(STORAGE_KEY, next);
      const url = new URL(window.location.href);
      if (next === 'en') {
        url.searchParams.delete('lang');
      } else {
        url.searchParams.set('lang', next);
      }
      window.history.replaceState({}, '', url.toString());
    } catch {
      // Ignore storage/history restrictions in sandboxed environments
    }
  };

  const t = DICTIONARIES[locale];

  useEffect(() => {
    document.documentElement.lang = locale;
    document.title = t.meta.title;
    const descEl = document.querySelector('meta[name="description"]');
    if (descEl) {
      descEl.setAttribute('content', t.meta.description);
    }
  }, [locale, t]);

  return (
    <I18nContext.Provider value={{ locale, setLocale, t }}>
      {children}
    </I18nContext.Provider>
  );
}

export function useI18n() {
  return useContext(I18nContext);
}

export { LOCALES };
export type { Dictionary, Locale };
