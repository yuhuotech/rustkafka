import { useState } from 'react';
import { ArrowUpRight, Check, CheckCircle2, Copy, Layers, ShieldAlert } from 'lucide-react';
import { CLIENT_STACKS, DOCS_READINESS_REVIEW } from '../data/benchmarks';
import { useI18n } from '../i18n';

type ClientLang = 'java' | 'go' | 'python' | 'rust' | 'node';

const CLIENT_SNIPPETS: Record<ClientLang, { label: string; code: string }> = {
  java: {
    label: 'Java (kafka-clients)',
    code: `Properties props = new Properties();
props.put("bootstrap.servers", "127.0.0.1:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

try (var producer = new KafkaProducer<String, String>(props)) {
    producer.send(new ProducerRecord<>("orders", "ord-1", "hello rustkafka")).get();
}`,
  },
  go: {
    label: 'Go (franz-go)',
    code: `cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"))
if err != nil {
    panic(err)
}
defer cl.Close()

rec := &kgo.Record{Topic: "orders", Key: []byte("ord-1"), Value: []byte("hello rustkafka")}
if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
    panic(err)
}`,
  },
  python: {
    label: 'Python (confluent-kafka)',
    code: `from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "127.0.0.1:9092"})
p.produce("orders", key=b"ord-1", value=b"hello rustkafka")
p.flush()`,
  },
  rust: {
    label: 'Rust (rdkafka)',
    code: `let producer: FutureProducer = ClientConfig::new()
    .set("bootstrap.servers", "127.0.0.1:9092")
    .create()?;

producer.send(
    FutureRecord::to("orders").key("ord-1").payload("hello rustkafka"),
    Duration::from_secs(5),
).await?;`,
  },
  node: {
    label: 'Node.js (KafkaJS)',
    code: `import { Kafka } from "kafkajs";

const kafka = new Kafka({ clientId: "demo", brokers: ["127.0.0.1:9092"] });
const producer = kafka.producer();
await producer.connect();
await producer.send({
  topic: "orders",
  messages: [{ key: "ord-1", value: "hello rustkafka" }],
});`,
  },
};

export function Ecosystem() {
  const { t } = useI18n();
  const [lang, setLang] = useState<ClientLang>('java');
  const [copied, setCopied] = useState(false);

  const handleCopy = () => {
    navigator.clipboard?.writeText(CLIENT_SNIPPETS[lang].code).catch(() => {});
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <section id="ecosystem" className="section">
      <div className="container">
        <div className="section-head">
          <div className="section-eyebrow">{t.ecosystem.eyebrow}</div>
          <h2 className="section-title">{t.ecosystem.title}</h2>
          <p className="section-subtitle">{t.ecosystem.subtitle}</p>
        </div>

        {/* Client Code Switcher */}
        <div className="deploy-code-box">
          <div className="deploy-tabs-bar">
            <div className="deploy-tabs" role="tablist">
              {(Object.keys(CLIENT_SNIPPETS) as ClientLang[]).map((key) => (
                <button
                  key={key}
                  type="button"
                  role="tab"
                  aria-selected={lang === key}
                  className={`deploy-tab ${lang === key ? 'active' : ''}`}
                  onClick={() => setLang(key)}
                >
                  {CLIENT_SNIPPETS[key].label}
                </button>
              ))}
            </div>
            <button type="button" className="copy-btn" onClick={handleCopy}>
              {copied ? <Check size={14} /> : <Copy size={14} />}
              <span>{copied ? t.hero.copied : t.hero.copy}</span>
            </button>
          </div>
          <div className="deploy-desc">{t.ecosystem.zeroChangeLabel}</div>
          <pre className="code-pre mono">
            <code>{CLIENT_SNIPPETS[lang].code}</code>
          </pre>
        </div>

        {/* Verified Matrix Summary */}
        <div className="matrix-panel">
          <div className="matrix-head">
            <div>
              <h3>{t.ecosystem.matrixTitle}</h3>
              <p>{t.ecosystem.matrixDesc}</p>
            </div>
            <span className="pass-pill mono">{t.ecosystem.matrixBadge}</span>
          </div>
          <div className="stacks-grid">
            {CLIENT_STACKS.map((s) => (
              <div key={s.lib} className="stack-card">
                <div className="stack-top">
                  <strong>{s.name}</strong>
                  <span className="cpill cpill-ok mono">{s.cases} PASS</span>
                </div>
                <div className="stack-lib mono">{s.lib}</div>
                <div className="stack-proto">{s.stack}</div>
              </div>
            ))}
          </div>
        </div>

        {/* Heavy Streaming + External Infra */}
        <div className="eco-grid-2">
          <div className="eco-panel">
            <div className="eco-panel-head">
              <Layers size={17} className="accent-icon" />
              <h3>{t.ecosystem.streamsTitle}</h3>
            </div>
            <div className="eco-list">
              {t.ecosystem.streamsItems.map((item) => (
                <div key={item.name} className="eco-row">
                  <div>
                    <div className="eco-name">{item.name}</div>
                    <div className="eco-detail">{item.detail}</div>
                  </div>
                  <span className="cpill cpill-ok mono">{item.time}</span>
                </div>
              ))}
            </div>
          </div>

          <div className="eco-panel">
            <div className="eco-panel-head">
              <CheckCircle2 size={17} className="ok-icon" />
              <h3>{t.ecosystem.infraTitle}</h3>
            </div>
            <div className="eco-list">
              {t.ecosystem.infraItems.map((item) => (
                <div key={item.name} className="eco-row">
                  <div>
                    <div className="eco-name">{item.name}</div>
                    <div className="eco-detail">{item.detail}</div>
                  </div>
                  <span className="cpill cpill-ok mono">{item.status}</span>
                </div>
              ))}
            </div>
          </div>
        </div>

        {/* Transparent Engineering Maturity Banner */}
        <div className="maturity-banner">
          <div className="maturity-head">
            <ShieldAlert size={18} className="accent-icon shrink-0" />
            <div>
              <h3>{t.ecosystem.maturityTitle}</h3>
              <p>{t.ecosystem.maturityDesc}</p>
            </div>
            <a
              href={DOCS_READINESS_REVIEW}
              target="_blank"
              rel="noreferrer"
              className="text-link maturity-link"
            >
              <span>{t.ecosystem.readReview}</span>
              <ArrowUpRight size={15} />
            </a>
          </div>
          <div className="maturity-cols">
            <div className="maturity-box done">
              <CheckCircle2 size={16} className="ok-icon shrink-0" />
              <span>{t.ecosystem.maturityDone}</span>
            </div>
            <div className="maturity-box next">
              <Layers size={16} className="accent-icon shrink-0" />
              <span>{t.ecosystem.maturityNext}</span>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
