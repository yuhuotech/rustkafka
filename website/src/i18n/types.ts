export type Locale = 'en' | 'zh-CN' | 'zh-TW' | 'ja' | 'ko';

export interface LocaleOption {
  code: Locale;
  shortLabel: string;
  nativeLabel: string;
}

export const LOCALES: LocaleOption[] = [
  { code: 'en', shortLabel: 'EN', nativeLabel: 'English' },
  { code: 'zh-CN', shortLabel: '简中', nativeLabel: '简体中文' },
  { code: 'zh-TW', shortLabel: '繁中', nativeLabel: '繁體中文' },
  { code: 'ja', shortLabel: '日本語', nativeLabel: '日本語' },
  { code: 'ko', shortLabel: '한국어', nativeLabel: '한국어' },
];

export interface Dictionary {
  meta: {
    title: string;
    description: string;
  };
  nav: {
    benchmarks: string;
    deployment: string;
    console: string;
    architecture: string;
    ecosystem: string;
    security: string;
    getStarted: string;
    themeDark: string;
    themeLight: string;
  };
  hero: {
    badge: string;
    headlineLine1: string;
    headlineAccent: string;
    subtitle: string;
    ctaPrimary: string;
    ctaBenchmarks: string;
    ctaGithub: string;
    cmdTabs: {
      standalone: string;
      ephemeral: string;
      cluster: string;
    };
    copied: string;
    copy: string;
    stats: {
      coldStartVal: string;
      coldStartLabel: string;
      coldStartSub: string;
      coldReadVal: string;
      coldReadLabel: string;
      coldReadSub: string;
      memoryVal: string;
      memoryLabel: string;
      memorySub: string;
      safeRustVal: string;
      safeRustLabel: string;
      safeRustSub: string;
    };
  };
  benchmarks: {
    eyebrow: string;
    title: string;
    subtitle: string;
    envBadge: string;
    tabs: {
      throughput: string;
      latency: string;
      resources: string;
    };
    legendRk: string;
    legendK44: string;
    legendK42: string;
    workloads: {
      w1: string;
      w2: string;
      w3: string;
      w4: string;
      w5: string;
      w6: string;
    };
    avgLatencyLabel: string;
    p99LatencyLabel: string;
    w2Note: string;
    resourceCards: {
      coldStartTitle: string;
      coldStartRatio: string;
      rssTitle: string;
      rssRatio: string;
      binaryTitle: string;
      binarySub: string;
      fdsTitle: string;
      fdsSub: string;
    };
    soak: {
      title: string;
      subtitle: string;
      totalData: string;
      rssRange: string;
      rolls: string;
      writeLatency: string;
      chartCaption: string;
    };
    crash: {
      title: string;
      b1Title: string;
      b1Desc: string;
      b2Title: string;
      b2Desc: string;
      b3Title: string;
      b3Desc: string;
    };
    footnote: string;
    viewReport: string;
  };
  deployment: {
    eyebrow: string;
    title: string;
    subtitle: string;
    compareKafkaTitle: string;
    compareKafkaItems: string[];
    compareRkTitle: string;
    compareRkItems: string[];
    modeTabs: {
      single: string;
      ephemeral: string;
      cluster: string;
      toml: string;
      cli: string;
    };
    modeDescs: {
      single: string;
      ephemeral: string;
      cluster: string;
      toml: string;
      cli: string;
    };
    binariesTitle: string;
    binariesSub: string;
    downloadBtn: string;
  };
  console: {
    eyebrow: string;
    title: string;
    subtitle: string;
    interactiveHint: string;
    sidebar: {
      cluster: string;
      overview: string;
      brokers: string;
      data: string;
      topics: string;
      groups: string;
      txns: string;
      ops: string;
      metrics: string;
      healthy: string;
    };
    views: {
      overview: {
        kpis: {
          brokers: string;
          topics: string;
          partitions: string;
          urp: string;
          messages: string;
          storage: string;
        };
        throughputTitle: string;
        latencyTitle: string;
        hotTopicsTitle: string;
        colTopic: string;
        colParts: string;
        colMsgs: string;
        colSize: string;
      };
      brokers: {
        title: string;
        colNode: string;
        colRole: string;
        colKafka: string;
        colRaft: string;
        colRack: string;
        colStatus: string;
        leaderBadge: string;
        followerBadge: string;
        quorumNote: string;
      };
      topics: {
        listTitle: string;
        browserTitle: string;
        inspectorTitle: string;
        produceBtn: string;
        colOffset: string;
        colKey: string;
        colPreview: string;
        headersLabel: string;
        payloadLabel: string;
      };
      groups: {
        title: string;
        colGroup: string;
        colProtocol: string;
        colState: string;
        colMembers: string;
        colLag: string;
      };
      txns: {
        eosTitle: string;
        shareTitle: string;
        colTxnId: string;
        colPid: string;
        colState: string;
        colParts: string;
        colGroup: string;
        colMembers: string;
        colEpoch: string;
      };
      metrics: {
        endpointsTitle: string;
        promTitle: string;
        configTitle: string;
        readyzDesc: string;
        healthzDesc: string;
        metricsDesc: string;
        overviewDesc: string;
      };
    };
    highlights: {
      zeroExtraTitle: string;
      zeroExtraDesc: string;
      browserTitle: string;
      browserDesc: string;
      probesTitle: string;
      probesDesc: string;
      authTitle: string;
      authDesc: string;
    };
  };
  architecture: {
    eyebrow: string;
    title: string;
    subtitle: string;
    diagram: {
      clients: string;
      brokerPlane: string;
      controlPlane: string;
      dataPlane: string;
      storagePlane: string;
      opsPlane: string;
    };
    cards: {
      safeRustTitle: string;
      safeRustDesc: string;
      protocolTitle: string;
      protocolDesc: string;
      eosTitle: string;
      eosDesc: string;
      tieredTitle: string;
      tieredDesc: string;
      securityTitle: string;
      securityDesc: string;
      cratesTitle: string;
      cratesDesc: string;
    };
  };
  ecosystem: {
    eyebrow: string;
    title: string;
    subtitle: string;
    zeroChangeLabel: string;
    matrixTitle: string;
    matrixBadge: string;
    matrixDesc: string;
    streamsTitle: string;
    infraTitle: string;
    streamsItems: { name: string; detail: string; time: string }[];
    infraItems: { name: string; detail: string; status: string }[];
    maturityTitle: string;
    maturityDesc: string;
    maturityDone: string;
    maturityNext: string;
    readReview: string;
  };
  footer: {
    ctaTitle: string;
    ctaSub: string;
    ctaDownload: string;
    ctaStar: string;
    tagline: string;
    docsHeading: string;
    projectHeading: string;
    linkArch: string;
    linkOps: string;
    linkTesting: string;
    linkReview: string;
    linkReleases: string;
    linkIssues: string;
    linkLicense: string;
    copyright: string;
  };
}
