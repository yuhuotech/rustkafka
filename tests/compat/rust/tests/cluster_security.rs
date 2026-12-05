use std::collections::HashSet;
use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use uuid::Uuid;

fn uniq(prefix: &str) -> String {
    format!("rs-{prefix}-{}", &Uuid::new_v4().to_string()[..6])
}

fn poll_n(cons: &BaseConsumer, expected: usize, timeout: Duration) -> Vec<rdkafka::message::OwnedMessage> {
    let mut out = Vec::with_capacity(expected);
    let dl = std::time::Instant::now() + timeout;
    while out.len() < expected && std::time::Instant::now() < dl {
        if let Some(res) = cons.poll(Duration::from_millis(200)) {
            out.push(res.expect("poll").detach());
        }
    }
    out
}

#[tokio::test]
async fn test_sec_tls_mtls_and_scram_acl() {
    if let Ok(bs) = std::env::var("SEC_TLS_BOOTSTRAP") {
        let ca = std::env::var("SEC_CA_CERT").expect("SEC_CA_CERT");
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &bs)
            .set("security.protocol", "ssl")
            .set("ssl.ca.location", &ca)
            .set("ssl.endpoint.identification.algorithm", "none");
        if let (Ok(cert), Ok(key)) = (std::env::var("SEC_CLIENT_CERT"), std::env::var("SEC_CLIENT_KEY")) {
            cfg.set("ssl.certificate.location", &cert)
                .set("ssl.key.location", &key);
        }

        let admin: AdminClient<DefaultClientContext> = cfg.create().expect("tls admin");
        let topic = uniq("mtls");
        let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
        admin
            .create_topics(&[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))], &opts)
            .await
            .unwrap()[0]
            .as_ref()
            .unwrap();
        let prod: FutureProducer = cfg.create().expect("tls prod");
        prod.send(FutureRecord::to(&topic).partition(0).key("k").payload("rs-mtls-ok"), Duration::from_secs(10))
            .await
            .expect("tls send");

        let mut ccfg = cfg.clone();
        ccfg.set("group.id", uniq("mtls-g")).set("enable.auto.commit", "false");
        let cons: BaseConsumer = ccfg.create().expect("tls cons");
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 0, Offset::Beginning).unwrap();
        cons.assign(&tpl).unwrap();
        let got = poll_n(&cons, 1, Duration::from_secs(10));
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].payload(), Some(b"rs-mtls-ok".as_slice()));
    }

    if let Ok(bs) = std::env::var("SEC_SASL_BOOTSTRAP") {
        // Real SCRAM-SHA-256 (bob): sec-denied rejected, sec-allowed succeeds
        let bob: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &bs)
            .set("security.protocol", "sasl_plaintext")
            .set("sasl.mechanism", "SCRAM-SHA-256")
            .set("sasl.username", "bob")
            .set("sasl.password", "bobpass256")
            .create()
            .expect("bob prod");
        let denied = bob
            .send(FutureRecord::to("sec-denied").partition(0).key("k").payload("nope"), Duration::from_secs(10))
            .await;
        assert!(denied.is_err(), "expected TopicAuthorizationFailed on sec-denied");
        bob.send(FutureRecord::to("sec-allowed").partition(0).key("k").payload("rs-scram256-ok"), Duration::from_secs(10))
            .await
            .expect("bob allowed send");

        // Real SCRAM-SHA-512 (carol): sec-allowed succeeds
        let carol: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &bs)
            .set("security.protocol", "sasl_plaintext")
            .set("sasl.mechanism", "SCRAM-SHA-512")
            .set("sasl.username", "carol")
            .set("sasl.password", "carolpass512")
            .create()
            .expect("carol prod");
        carol
            .send(FutureRecord::to("sec-allowed").partition(0).key("k").payload("rs-scram512-ok"), Duration::from_secs(10))
            .await
            .expect("carol allowed send");
    }
}

#[tokio::test]
async fn test_cluster_3node_full() {
    let Ok(bs) = std::env::var("CLUSTER_BOOTSTRAP") else {
        return;
    };
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &bs)
        .create()
        .unwrap();
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));

    let md = admin.inner().fetch_metadata(None, Duration::from_secs(10)).unwrap();
    assert_eq!(md.brokers().len(), 3, "expected 3 brokers in cluster");

    let topic = uniq("c3");
    let nt = NewTopic::new(&topic, 6, TopicReplication::Fixed(3)).set("min.insync.replicas", "2");
    admin.create_topics(&[nt], &opts).await.unwrap()[0].as_ref().unwrap();

    // Wait for ISR=3 across 3 leaders
    let mut leaders = HashSet::new();
    for _ in 0..30 {
        let tmd = admin.inner().fetch_metadata(Some(&topic), Duration::from_secs(5)).unwrap();
        if let Some(t) = tmd.topics().first() {
            leaders = t.partitions().iter().map(|p| p.leader()).collect();
            let all_isr3 = t.partitions().iter().all(|p| p.isr().len() == 3);
            if leaders.len() == 3 && all_isr3 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(leaders.len(), 3, "leaders must spread across all 3 brokers");

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bs)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .create()
        .unwrap();
    for i in 0..36 {
        let val = format!("rv-{i}");
        prod.send(
            FutureRecord::to(&topic).partition(i % 6).key("k").payload(&val),
            Duration::from_secs(10),
        )
        .await
        .expect("rf3 send");
    }

    // KIP-848 consumer group across 3-node cluster
    let cons: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bs)
        .set("group.id", uniq("c3-g848"))
        .set("group.protocol", "consumer")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    cons.subscribe(&[&topic]).unwrap();
    let got = poll_n(&cons, 36, Duration::from_secs(20));
    assert_eq!(got.len(), 36);
    cons.commit_consumer_state(CommitMode::Sync).unwrap();

    // Cross-broker EOS transactions (commit + abort + read_committed)
    let tx_topic = uniq("c3-tx");
    let tx_nt = NewTopic::new(&tx_topic, 6, TopicReplication::Fixed(3)).set("min.insync.replicas", "2");
    admin.create_topics(&[tx_nt], &opts).await.unwrap()[0].as_ref().unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let txp: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bs)
        .set("transactional.id", uniq("rs-c3-tx"))
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .unwrap();
    txp.init_transactions(Duration::from_secs(15)).unwrap();

    txp.begin_transaction().unwrap();
    for part in 0..6 {
        let v = format!("ok-{part}");
        txp.send(FutureRecord::to(&tx_topic).partition(part).key("k").payload(&v), Duration::from_secs(10))
            .await
            .unwrap();
    }
    txp.commit_transaction(Duration::from_secs(15)).unwrap();

    txp.begin_transaction().unwrap();
    for part in 0..6 {
        let v = format!("aborted-{part}");
        txp.send(FutureRecord::to(&tx_topic).partition(part).key("k").payload(&v), Duration::from_secs(10))
            .await
            .unwrap();
    }
    txp.abort_transaction(Duration::from_secs(15)).unwrap();

    txp.begin_transaction().unwrap();
    for part in 0..6 {
        let v = format!("ok2-{part}");
        txp.send(FutureRecord::to(&tx_topic).partition(part).key("k").payload(&v), Duration::from_secs(10))
            .await
            .unwrap();
    }
    txp.commit_transaction(Duration::from_secs(15)).unwrap();

    let rc: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bs)
        .set("group.id", uniq("c3-rc"))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    for part in 0..6 {
        tpl.add_partition_offset(&tx_topic, part, Offset::Beginning).unwrap();
    }
    rc.assign(&tpl).unwrap();
    let got_tx = poll_n(&rc, 12, Duration::from_secs(15));
    assert_eq!(got_tx.len(), 12);
    assert!(got_tx.iter().all(|m| !String::from_utf8_lossy(m.payload().unwrap()).starts_with("aborted-")));

    let _ = admin.delete_topics(&[&topic, &tx_topic], &opts).await;
}
