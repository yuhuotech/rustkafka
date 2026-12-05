use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{
    AdminClient, AdminOptions, AlterConfig, NewPartitions, NewTopic, ResourceSpecifier,
    TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::RDKafkaErrorCode;
use uuid::Uuid;

fn bootstrap() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:29092".to_string())
}

fn enable_kip848() -> bool {
    std::env::var("ENABLE_KIP848")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn uniq(prefix: &str) -> String {
    format!("rs-{prefix}-{}", &Uuid::new_v4().to_string()[..8])
}

fn new_admin() -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .expect("create rdkafka admin")
}

async fn create_topic(admin: &AdminClient<DefaultClientContext>, name: &str, parts: i32) {
    let nt = NewTopic::new(name, parts, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));
    let res = admin.create_topics(&[nt], &opts).await.expect("create_topics");
    res[0].as_ref().expect("topic created");
    tokio::time::sleep(Duration::from_millis(200)).await;
}

async fn delete_topic_quiet(admin: &AdminClient<DefaultClientContext>, name: &str) {
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let _ = admin.delete_topics(&[name], &opts).await;
}

fn poll_base_n(cons: &BaseConsumer, expected: usize, timeout: Duration) -> Vec<rdkafka::message::OwnedMessage> {
    let mut out = Vec::with_capacity(expected);
    let deadline = std::time::Instant::now() + timeout;
    while out.len() < expected && std::time::Instant::now() < deadline {
        if let Some(res) = cons.poll(Duration::from_millis(200)) {
            let msg = res.expect("poll message");
            out.push(msg.detach());
        }
    }
    out
}

#[tokio::test]
async fn test_01_metadata_topic_lifecycle_scale_and_configs() {
    let admin = new_admin();
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));
    let topic = uniq("life");

    // Cluster metadata check
    let md = admin
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .expect("fetch metadata");
    assert!(!md.brokers().is_empty());

    // Create topic with custom config
    let nt = NewTopic::new(&topic, 3, TopicReplication::Fixed(1)).set("retention.ms", "86400000");
    let created = admin.create_topics(&[nt], &opts).await.expect("create");
    created[0].as_ref().expect("created ok");

    // Duplicate topic fails with TopicAlreadyExists
    let dup = admin
        .create_topics(
            &[NewTopic::new(&topic, 3, TopicReplication::Fixed(1))],
            &opts,
        )
        .await
        .expect("dup call");
    assert!(matches!(dup[0], Err((_, RDKafkaErrorCode::TopicAlreadyExists))));

    // Scale partitions 3 -> 5
    let scaled = admin
        .create_partitions(&[NewPartitions::new(&topic, 5)], &opts)
        .await
        .expect("scale");
    scaled[0].as_ref().expect("scaled ok");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let tmd = admin
        .inner()
        .fetch_metadata(Some(&topic), Duration::from_secs(10))
        .expect("topic md");
    assert_eq!(tmd.topics()[0].partitions().len(), 5);

    // AlterConfigs + DescribeConfigs (wait briefly for KRaft propagation)
    let alter = AlterConfig::new(ResourceSpecifier::Topic(&topic)).set("retention.ms", "3600000");
    let alt_res = admin.alter_configs(&[alter], &opts).await.expect("alter cfg");
    alt_res[0].as_ref().expect("alter ok");

    let mut actual_ret = None;
    for _ in 0..30 {
        let desc = admin
            .describe_configs(&[ResourceSpecifier::Topic(&topic)], &opts)
            .await
            .expect("describe cfg");
        let cfg_res = desc[0].as_ref().expect("cfg ok");
        actual_ret = cfg_res
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.clone());
        if actual_ret.as_deref() == Some("3600000") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(actual_ret.as_deref(), Some("3600000"));

    // Delete topic
    let del = admin.delete_topics(&[&topic], &opts).await.expect("delete");
    del[0].as_ref().expect("deleted ok");
}

#[tokio::test]
async fn test_02_produce_all_codecs_acks_headers_tombstones_and_seek() {
    let admin = new_admin();
    let topic = uniq("codecs");
    create_topic(&admin, &topic, 2).await;

    let codecs = ["none", "gzip", "snappy", "lz4", "zstd"];
    let base_ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        - 5000;

    for (idx, codec) in codecs.iter().enumerate() {
        let prod: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("compression.type", *codec)
            .set("acks", if idx == 0 { "1" } else { "all" })
            .create()
            .expect("create producer");

        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "codec",
                value: Some(*codec),
            })
            .insert(Header {
                key: "lang",
                value: Some("rust"),
            });
        let key = format!("k-{codec}");
        let val = format!("v-{codec}");
        let rec = FutureRecord::to(&topic)
            .partition(0)
            .key(&key)
            .payload(&val)
            .timestamp(base_ts_ms + (idx as i64) * 1000)
            .headers(headers);
        let (part, off) = prod.send(rec, Duration::from_secs(10)).await.expect("send");
        assert_eq!(part, 0);
        assert_eq!(off, idx as i64);
    }

    // acks=0 on partition 1 + tombstone + null key on partition 0
    let prod0: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("acks", "0")
        .set("enable.idempotence", "false")
        .create()
        .unwrap();
    let _ = prod0
        .send(
            FutureRecord::to(&topic).partition(1).key("ff").payload("ok"),
            Duration::from_secs(5),
        )
        .await;

    let pm: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    pm.send(
        FutureRecord::<str, [u8]>::to(&topic).partition(0).key("tomb"),
        Duration::from_secs(10),
    )
    .await
    .expect("tombstone");
    pm.send(
        FutureRecord::<[u8], str>::to(&topic).partition(0).payload("nullkey-val"),
        Duration::from_secs(10),
    )
    .await
    .expect("nullkey");

    let cons: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("manual"))
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();

    let (low, high) = cons
        .fetch_watermarks(&topic, 0, Duration::from_secs(10))
        .expect("watermarks");
    assert_eq!((low, high), (0, 7));

    // Timestamp offset lookup
    let mut ts_tpl = TopicPartitionList::new();
    ts_tpl
        .add_partition_offset(&topic, 0, Offset::Offset(base_ts_ms + 2000))
        .unwrap();
    let ts_res = cons
        .offsets_for_times(ts_tpl, Duration::from_secs(10))
        .expect("offsets_for_times");
    assert_eq!(
        ts_res.find_partition(&topic, 0).unwrap().offset(),
        Offset::Offset(2)
    );

    // Assign & read all 7 records verifying headers, codecs, tombstone & null key
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic, 0, Offset::Beginning).unwrap();
    cons.assign(&tpl).unwrap();
    let msgs = poll_base_n(&cons, 7, Duration::from_secs(15));
    assert_eq!(msgs.len(), 7);
    for (idx, codec) in codecs.iter().enumerate() {
        assert_eq!(msgs[idx].key(), Some(format!("k-{codec}").as_bytes()));
        assert_eq!(msgs[idx].payload(), Some(format!("v-{codec}").as_bytes()));
        let hdrs = msgs[idx].headers().expect("headers");
        assert_eq!(hdrs.get(0).value, Some(codec.as_bytes()));
    }
    assert_eq!(msgs[5].key(), Some(b"tomb".as_slice()));
    assert_eq!(msgs[5].payload(), None);
    assert_eq!(msgs[6].key(), None);
    assert_eq!(msgs[6].payload(), Some(b"nullkey-val".as_slice()));

    // Seek to offset 4
    cons.seek(&topic, 0, Offset::Offset(4), Duration::from_secs(5))
        .expect("seek");
    let tail = poll_base_n(&cons, 3, Duration::from_secs(10));
    assert_eq!(tail.len(), 3);
    assert_eq!(tail[0].offset(), 4);

    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_03_idempotent_consumer_group_commit_resume_and_delete() {
    let admin = new_admin();
    let topic = uniq("cg");
    let group = uniq("grp");
    create_topic(&admin, &topic, 3).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .unwrap();
    for i in 0..9 {
        let val = format!("m-{i}");
        prod.send(
            FutureRecord::to(&topic).partition(i % 3).key("k").payload(&val),
            Duration::from_secs(10),
        )
        .await
        .expect("send");
    }

    // Consumer 1 reads 9 messages and commits
    {
        let c1: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &group)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "10000")
            .create()
            .unwrap();
        c1.subscribe(&[&topic]).unwrap();
        let mut count = 0;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while count < 9 && tokio::time::Instant::now() < deadline {
            if let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(2), c1.recv()).await {
                count += 1;
            }
        }
        assert_eq!(count, 9);
        c1.commit_consumer_state(CommitMode::Sync).expect("commit");

        let groups = c1
            .fetch_group_list(Some(&group), Duration::from_secs(10))
            .expect("fetch_group_list");
        assert!(groups.groups().iter().any(|g| g.name() == group));
    }

    // Produce 3 more records; Consumer 2 resumes and receives only 3 new records
    for i in 0..3 {
        let val = format!("new-{i}");
        prod.send(
            FutureRecord::to(&topic).partition(i).key("k").payload(&val),
            Duration::from_secs(10),
        )
        .await
        .expect("send new");
    }

    {
        let c2: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &group)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "10000")
            .create()
            .unwrap();
        c2.subscribe(&[&topic]).unwrap();
        let mut vals = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while vals.len() < 3 && tokio::time::Instant::now() < deadline {
            if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_secs(2), c2.recv()).await {
                vals.push(String::from_utf8_lossy(m.payload().unwrap()).into_owned());
            }
        }
        assert_eq!(vals.len(), 3);
        assert!(vals.iter().all(|v| v.starts_with("new-")));
        c2.commit_consumer_state(CommitMode::Sync).expect("commit2");
    }

    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let del_g = admin.delete_groups(&[&group], &opts).await.expect("delete_groups");
    del_g[0].as_ref().expect("group deleted");
    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_04_transactions_eos_commit_and_abort_read_committed() {
    let admin = new_admin();
    let topic = uniq("txn");
    let txn_id = uniq("txid");
    let cg = uniq("txcg");
    create_topic(&admin, &topic, 2).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("transactional.id", &txn_id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .unwrap();
    prod.init_transactions(Duration::from_secs(15))
        .expect("init_transactions");

    // Txn 1: COMMIT + send_offsets_to_transaction
    prod.begin_transaction().expect("begin 1");
    prod.send(
        FutureRecord::to(&topic).partition(0).key("k1").payload("rs-tx-ok-1"),
        Duration::from_secs(10),
    )
    .await
    .expect("send tx 1");
    let meta_cons: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", &cg)
        .create()
        .unwrap();
    let mut off_tpl = TopicPartitionList::new();
    off_tpl.add_partition_offset(&topic, 0, Offset::Offset(1)).unwrap();
    prod.send_offsets_to_transaction(
        &off_tpl,
        &meta_cons.group_metadata().expect("group metadata"),
        Duration::from_secs(10),
    )
    .expect("send_offsets_to_transaction");
    prod.commit_transaction(Duration::from_secs(15))
        .expect("commit 1");

    // Txn 2: ABORT — must NOT be seen by read_committed consumer
    prod.begin_transaction().expect("begin 2");
    prod.send(
        FutureRecord::to(&topic).partition(0).key("bad").payload("rs-tx-aborted"),
        Duration::from_secs(10),
    )
    .await
    .expect("send tx 2");
    prod.abort_transaction(Duration::from_secs(15))
        .expect("abort 2");

    // Txn 3: COMMIT after abort
    prod.begin_transaction().expect("begin 3");
    prod.send(
        FutureRecord::to(&topic).partition(0).key("k2").payload("rs-tx-ok-2"),
        Duration::from_secs(10),
    )
    .await
    .expect("send tx 3");
    prod.commit_transaction(Duration::from_secs(15))
        .expect("commit 3");

    let rc: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("rc"))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic, 0, Offset::Beginning).unwrap();
    rc.assign(&tpl).unwrap();
    let msgs = poll_base_n(&rc, 2, Duration::from_secs(15));
    let vals: Vec<String> = msgs
        .iter()
        .map(|m| String::from_utf8_lossy(m.payload().unwrap()).into_owned())
        .collect();
    assert_eq!(vals, vec!["rs-tx-ok-1", "rs-tx-ok-2"]);

    delete_topic_quiet(&admin, &topic).await;
}

fn wait_base_assignment(cons: &BaseConsumer, expected: usize, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        let _ = cons.poll(Duration::from_millis(100));
        if let Ok(tpl) = cons.assignment() {
            if tpl.count() == expected {
                return;
            }
        }
    }
    let got = cons.assignment().map(|t| t.count()).unwrap_or(0);
    assert_eq!(got, expected, "timed out waiting for partition assignment");
}

#[tokio::test]
async fn test_05_multi_consumer_live_rebalance_and_failover() {
    let admin = new_admin();
    let topic = uniq("rebal");
    let group = uniq("rebal-g");
    create_topic(&admin, &topic, 4).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    for i in 0..8 {
        let val = format!("v-{i}");
        prod.send(
            FutureRecord::to(&topic).partition(i % 4).key("k").payload(&val),
            Duration::from_secs(10),
        )
        .await
        .expect("send");
    }

    let make_consumer = || -> BaseConsumer {
        ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &group)
            .set("group.protocol", "classic")
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("heartbeat.interval.ms", "500")
            .set("session.timeout.ms", "10000")
            .create()
            .unwrap()
    };

    let c1 = make_consumer();
    c1.subscribe(&[&topic]).unwrap();
    wait_base_assignment(&c1, 4, Duration::from_secs(15));

    {
        let c2 = make_consumer();
        c2.subscribe(&[&topic]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while std::time::Instant::now() < deadline {
            let _ = c1.poll(Duration::from_millis(100));
            let _ = c2.poll(Duration::from_millis(100));
            let n1 = c1.assignment().map(|t| t.count()).unwrap_or(0);
            let n2 = c2.assignment().map(|t| t.count()).unwrap_or(0);
            if n1 > 0 && n2 > 0 && n1 + n2 == 4 {
                break;
            }
        }
        let a1: HashSet<i32> = c1
            .assignment()
            .unwrap()
            .elements()
            .iter()
            .map(|e| e.partition())
            .collect();
        let a2: HashSet<i32> = c2
            .assignment()
            .unwrap()
            .elements()
            .iter()
            .map(|e| e.partition())
            .collect();
        assert!(!a1.is_empty() && !a2.is_empty(), "a1={a1:?} a2={a2:?}");
        assert_eq!(a1.len() + a2.len(), 4);
        assert!(a1.is_disjoint(&a2), "partitions must be disjoint");
    }

    // c2 dropped -> c1 reclaims all 4 partitions
    wait_base_assignment(&c1, 4, Duration::from_secs(15));
    assert_eq!(c1.assignment().unwrap().count(), 4);
    drop(c1);

    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let _ = admin.delete_groups(&[&group], &opts).await;
    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_06_static_membership_pause_resume_and_latest_reset() {
    let admin = new_admin();
    let t_static = uniq("static");
    let g_static = uniq("static-g");
    let inst = uniq("inst");
    let t_pause = uniq("pause");
    create_topic(&admin, &t_static, 2).await;
    create_topic(&admin, &t_pause, 1).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    prod.send(FutureRecord::to(&t_static).partition(0).key("sk0").payload("sv0"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.send(FutureRecord::to(&t_static).partition(1).key("sk1").payload("sv1"), Duration::from_secs(10))
        .await
        .unwrap();

    // Static membership join -> commit -> rejoin
    {
        let c1: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &g_static)
            .set("group.protocol", "classic")
            .set("group.instance.id", &inst)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "10000")
            .create()
            .unwrap();
        c1.subscribe(&[&t_static]).unwrap();
        let got = poll_base_n(&c1, 2, Duration::from_secs(15));
        assert_eq!(got.len(), 2);
        c1.commit_consumer_state(CommitMode::Sync).unwrap();
    }

    prod.send(FutureRecord::to(&t_static).partition(0).key("sk2").payload("sv2"), Duration::from_secs(10))
        .await
        .unwrap();

    {
        let c2: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &g_static)
            .set("group.protocol", "classic")
            .set("group.instance.id", &inst)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "10000")
            .create()
            .unwrap();
        c2.subscribe(&[&t_static]).unwrap();
        let got = poll_base_n(&c2, 1, Duration::from_secs(15));
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].payload(), Some(b"sv2".as_slice()));
    }

    // auto.offset.reset=latest + pause/resume
    prod.send(FutureRecord::to(&t_pause).partition(0).key("old").payload("before-latest"), Duration::from_secs(10))
        .await
        .unwrap();

    let cp: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("latest-g"))
        .set("group.protocol", "classic")
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "true")
        .set("auto.commit.interval.ms", "200")
        .set("session.timeout.ms", "10000")
        .create()
        .unwrap();
    cp.subscribe(&[&t_pause]).unwrap();
    wait_base_assignment(&cp, 1, Duration::from_secs(15));
    for _ in 0..5 {
        let _ = cp.poll(Duration::from_millis(100));
    }

    let mut tp0 = TopicPartitionList::new();
    tp0.add_partition(&t_pause, 0);
    cp.pause(&tp0).expect("pause");

    prod.send(FutureRecord::to(&t_pause).partition(0).key("new").payload("after-resume"), Duration::from_secs(10))
        .await
        .unwrap();

    for _ in 0..4 {
        assert!(cp.poll(Duration::from_millis(100)).is_none(), "paused partition must yield no records");
    }

    cp.resume(&tp0).expect("resume");
    let got = poll_base_n(&cp, 1, Duration::from_secs(10));
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].payload(), Some(b"after-resume".as_slice()));

    delete_topic_quiet(&admin, &t_static).await;
    delete_topic_quiet(&admin, &t_pause).await;
}

#[tokio::test]
async fn test_07_regex_topic_subscription() {
    let admin = new_admin();
    let pfx = uniq("pat");
    let t_a = format!("{pfx}-alpha");
    let t_b = format!("{pfx}-beta");
    let t_other = uniq("other");
    create_topic(&admin, &t_a, 1).await;
    create_topic(&admin, &t_b, 1).await;
    create_topic(&admin, &t_other, 1).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    prod.send(FutureRecord::to(&t_a).key("ka").payload("va"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.send(FutureRecord::to(&t_b).key("kb").payload("vb"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.send(FutureRecord::to(&t_other).key("ko").payload("vo"), Duration::from_secs(10))
        .await
        .unwrap();

    let cons: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("pat-g"))
        .set("group.protocol", "classic")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("topic.metadata.refresh.interval.ms", "500")
        .create()
        .unwrap();
    let pattern = format!("^{pfx}-.*");
    cons.subscribe(&[&pattern]).unwrap();
    let got = poll_base_n(&cons, 2, Duration::from_secs(15));
    let vals: HashSet<String> = got
        .iter()
        .map(|m| String::from_utf8_lossy(m.payload().unwrap()).into_owned())
        .collect();
    assert_eq!(vals, HashSet::from(["va".to_string(), "vb".to_string()]));

    delete_topic_quiet(&admin, &t_a).await;
    delete_topic_quiet(&admin, &t_b).await;
    delete_topic_quiet(&admin, &t_other).await;
}

#[tokio::test]
async fn test_08_async_batched_and_large_payload_512kb() {
    let admin = new_admin();
    let topic = uniq("large");
    create_topic(&admin, &topic, 2).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("linger.ms", "10")
        .set("batch.size", "32768")
        .set("compression.type", "lz4")
        .set("message.max.bytes", "2097152")
        .create()
        .unwrap();

    // 1. 200 concurrent async batched messages
    let mut futs = Vec::with_capacity(200);
    for i in 0..200 {
        let key = format!("bk-{i}");
        let val = format!("bv-{i}");
        let p = prod.clone();
        let t = topic.clone();
        futs.push(tokio::spawn(async move {
            p.send(
                FutureRecord::to(&t).partition(i % 2).key(&key).payload(&val),
                Duration::from_secs(15),
            )
            .await
            .expect("batch send")
        }));
    }
    for f in futs {
        f.await.unwrap();
    }

    // 2. 512KB binary payload exact byte-for-byte verification
    let large: Vec<u8> = (0usize..(512 * 1024))
        .map(|i| ((i.wrapping_mul(31).wrapping_add(17)) & 0xFF) as u8)
        .collect();
    let (_, off) = prod
        .send(
            FutureRecord::to(&topic).partition(0).key("big").payload(&large),
            Duration::from_secs(15),
        )
        .await
        .expect("512KB send");
    assert_eq!(off, 100);

    let cons: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("large-r"))
        .set("enable.auto.commit", "false")
        .set("max.partition.fetch.bytes", "2097152")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic, 0, Offset::Offset(100)).unwrap();
    cons.assign(&tpl).unwrap();
    let got = poll_base_n(&cons, 1, Duration::from_secs(10));
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].payload(), Some(large.as_slice()));

    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_09_transactional_zombie_fencing_and_boundary_errors() {
    let admin = new_admin();
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let topic = uniq("zombie");
    let txn_id = uniq("ztx");
    create_topic(&admin, &topic, 1).await;

    let make_tx = || -> FutureProducer {
        ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("transactional.id", &txn_id)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .create()
            .unwrap()
    };

    let zombie = make_tx();
    zombie.init_transactions(Duration::from_secs(15)).expect("zombie init");
    zombie.begin_transaction().expect("zombie begin");
    zombie
        .send(FutureRecord::to(&topic).partition(0).key("zk").payload("zv"), Duration::from_secs(10))
        .await
        .expect("zombie send");

    let active = make_tx();
    active.init_transactions(Duration::from_secs(15)).expect("active init");
    active.begin_transaction().expect("active begin");
    active
        .send(FutureRecord::to(&topic).partition(0).key("ak").payload("av"), Duration::from_secs(10))
        .await
        .expect("active send");
    active.commit_transaction(Duration::from_secs(15)).expect("active commit");

    let zombie_commit = zombie.commit_transaction(Duration::from_secs(15));
    assert!(zombie_commit.is_err(), "zombie producer commit MUST be fenced");

    // Boundary Error 1: invalid topic name
    let bad_topic = admin
        .create_topics(&[NewTopic::new("bad topic!", 1, TopicReplication::Fixed(1))], &opts)
        .await
        .expect("bad topic call");
    assert!(
        matches!(bad_topic[0], Err((_, RDKafkaErrorCode::InvalidTopic))),
        "expected InvalidTopic, got {:?}",
        bad_topic[0]
    );

    // Boundary Error 2: invalid partitions (non-increasing)
    let bad_parts = admin
        .create_partitions(&[NewPartitions::new(&topic, 1)], &opts)
        .await
        .expect("bad parts call");
    assert!(
        matches!(bad_parts[0], Err((_, RDKafkaErrorCode::InvalidPartitions))),
        "expected InvalidPartitions, got {:?}",
        bad_parts[0]
    );

    // Boundary Error 3: delete active non-empty group -> NonEmptyGroup
    let active_grp = uniq("active-g");
    {
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &active_grp)
            .set("group.protocol", "classic")
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        c.subscribe(&[&topic]).unwrap();
        wait_base_assignment(&c, 1, Duration::from_secs(10));
        let del = admin.delete_groups(&[&active_grp], &opts).await.expect("delete active");
        assert!(
            matches!(del[0], Err((_, RDKafkaErrorCode::NonEmptyGroup))),
            "expected NonEmptyGroup, got {:?}",
            del[0]
        );
    }
    let del_ok = admin.delete_groups(&[&active_grp], &opts).await.expect("delete empty");
    del_ok[0].as_ref().expect("empty group deleted");

    // Broker DescribeConfigs
    let md = admin.inner().fetch_metadata(None, Duration::from_secs(10)).expect("md");
    let broker_id = md.brokers()[0].id();
    let bcfg = admin
        .describe_configs(&[ResourceSpecifier::Broker(broker_id)], &opts)
        .await
        .expect("describe broker configs");
    bcfg[0].as_ref().expect("broker config ok");

    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_10_kip848_nextgen_consumer_group() {
    if !enable_kip848() {
        eprintln!("[Rust] Skipping KIP-848 test (ENABLE_KIP848=false)");
        return;
    }
    let admin = new_admin();
    let topic = uniq("kip848");
    let group = uniq("g848");
    create_topic(&admin, &topic, 3).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    for i in 0..6 {
        let val = format!("v8-{i}");
        prod.send(
            FutureRecord::to(&topic).partition(i % 3).key("k8").payload(&val),
            Duration::from_secs(10),
        )
        .await
        .expect("send");
    }

    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", &group)
        .set("group.protocol", "consumer")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c.subscribe(&[&topic]).unwrap();
    let got = poll_base_n(&c, 6, Duration::from_secs(15));
    assert_eq!(got.len(), 6);
    c.commit_consumer_state(CommitMode::Sync).expect("kip848 commit");

    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_11_kip848_multi_consumer_rebalance_and_failover() {
    if !enable_kip848() {
        eprintln!("[Rust] Skipping KIP-848 multi-consumer test (ENABLE_KIP848=false)");
        return;
    }
    let admin = new_admin();
    let topic = uniq("k848-rebal");
    let group = uniq("k848-rebal-g");
    create_topic(&admin, &topic, 4).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    for i in 0..8 {
        let val = format!("v-{i}");
        prod.send(
            FutureRecord::to(&topic).partition(i % 4).key("k").payload(&val),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    }

    let make_c = || -> BaseConsumer {
        ClientConfig::new()
            .set("bootstrap.servers", bootstrap())
            .set("group.id", &group)
            .set("group.protocol", "consumer")
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap()
    };

    let c1 = make_c();
    c1.subscribe(&[&topic]).unwrap();
    wait_base_assignment(&c1, 4, Duration::from_secs(15));

    {
        let c2 = make_c();
        c2.subscribe(&[&topic]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while std::time::Instant::now() < deadline {
            let _ = c1.poll(Duration::from_millis(100));
            let _ = c2.poll(Duration::from_millis(100));
            let n1 = c1.assignment().map(|t| t.count()).unwrap_or(0);
            let n2 = c2.assignment().map(|t| t.count()).unwrap_or(0);
            if n1 > 0 && n2 > 0 && n1 + n2 == 4 {
                break;
            }
        }
        let a1: HashSet<i32> = c1.assignment().unwrap().elements().iter().map(|e| e.partition()).collect();
        let a2: HashSet<i32> = c2.assignment().unwrap().elements().iter().map(|e| e.partition()).collect();
        assert!(!a1.is_empty() && !a2.is_empty() && a1.len() + a2.len() == 4 && a1.is_disjoint(&a2));
    }

    wait_base_assignment(&c1, 4, Duration::from_secs(20));
    drop(c1);
    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_12_multi_topic_eos_and_read_uncommitted_vs_committed() {
    let admin = new_admin();
    let t1 = uniq("eos1");
    let t2 = uniq("eos2");
    let txn_id = uniq("mteos");
    create_topic(&admin, &t1, 1).await;
    create_topic(&admin, &t2, 1).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("transactional.id", &txn_id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .unwrap();
    prod.init_transactions(Duration::from_secs(15)).unwrap();

    prod.begin_transaction().unwrap();
    prod.send(FutureRecord::to(&t1).partition(0).key("k").payload("c1"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.send(FutureRecord::to(&t2).partition(0).key("k").payload("c2"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.commit_transaction(Duration::from_secs(15)).unwrap();

    prod.begin_transaction().unwrap();
    prod.send(FutureRecord::to(&t1).partition(0).key("k").payload("aborted-secret"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.abort_transaction(Duration::from_secs(15)).unwrap();

    prod.begin_transaction().unwrap();
    prod.send(FutureRecord::to(&t1).partition(0).key("k").payload("c3"), Duration::from_secs(10))
        .await
        .unwrap();
    prod.commit_transaction(Duration::from_secs(15)).unwrap();

    let ru: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("ru"))
        .set("isolation.level", "read_uncommitted")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&t1, 0, Offset::Beginning).unwrap();
    ru.assign(&tpl).unwrap();
    let ru_vals: Vec<String> = poll_base_n(&ru, 3, Duration::from_secs(10))
        .iter()
        .map(|m| String::from_utf8_lossy(m.payload().unwrap()).into_owned())
        .collect();
    assert_eq!(ru_vals, vec!["c1", "aborted-secret", "c3"]);

    let rc: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("rc2"))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    rc.assign(&tpl).unwrap();
    let rc_vals: Vec<String> = poll_base_n(&rc, 2, Duration::from_secs(10))
        .iter()
        .map(|m| String::from_utf8_lossy(m.payload().unwrap()).into_owned())
        .collect();
    assert_eq!(rc_vals, vec!["c1", "c3"]);

    delete_topic_quiet(&admin, &t1).await;
    delete_topic_quiet(&admin, &t2).await;
}

#[tokio::test]
async fn test_13_long_poll_duplicate_headers_empty_vs_null_and_key_order() {
    let admin = new_admin();
    let topic = uniq("edge");
    create_topic(&admin, &topic, 3).await;

    let cons: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("lp"))
        .set("fetch.min.bytes", "1")
        .set("fetch.wait.max.ms", "4000")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic, 0, Offset::Beginning).unwrap();
    cons.assign(&tpl).unwrap();
    let _ = cons.poll(Duration::from_millis(50));

    let t_clone = topic.clone();
    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(250));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let p: FutureProducer = ClientConfig::new()
                .set("bootstrap.servers", bootstrap())
                .create()
                .unwrap();
            let hdrs = OwnedHeaders::new()
                .insert(Header { key: "h", value: Some("1") })
                .insert(Header { key: "h", value: Some("2") });
            p.send(
                FutureRecord::to(&t_clone).partition(0).key("").payload("").headers(hdrs),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
            p.send(
                FutureRecord::<[u8], [u8]>::to(&t_clone).partition(0),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        });
    });

    let start = std::time::Instant::now();
    let got = poll_base_n(&cons, 2, Duration::from_secs(5));
    let elapsed = start.elapsed();
    writer.join().unwrap();
    assert_eq!(got.len(), 2);
    assert!(elapsed < Duration::from_secs(3), "long-poll took {elapsed:?}");
    assert_eq!(got[0].key(), Some(b"".as_slice()));
    assert_eq!(got[0].payload(), Some(b"".as_slice()));
    let h = got[0].headers().unwrap();
    assert_eq!(h.count(), 2);
    assert_eq!(h.get(0).value, Some(b"1".as_slice()));
    assert_eq!(h.get(1).value, Some(b"2".as_slice()));
    assert_eq!(got[1].key(), None);
    assert_eq!(got[1].payload(), None);

    // Key-hash deterministic partitioning
    let pk: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    let mut parts = HashSet::new();
    for i in 0..12 {
        let v = format!("v-{i}");
        let (p, _) = pk
            .send(FutureRecord::to(&topic).key("sticky-key").payload(&v), Duration::from_secs(10))
            .await
            .unwrap();
        parts.insert(p);
    }
    assert_eq!(parts.len(), 1);

    delete_topic_quiet(&admin, &topic).await;
}

#[tokio::test]
async fn test_14_message_too_large_and_unknown_topic_boundary() {
    let admin = new_admin();
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));
    let topic = uniq("limit");
    let nt = NewTopic::new(&topic, 1, TopicReplication::Fixed(1)).set("max.message.bytes", "2048");
    admin.create_topics(&[nt], &opts).await.unwrap()[0].as_ref().unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let prod: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("message.max.bytes", "1048576")
        .create()
        .unwrap();
    let big = vec![b'X'; 8192];
    let res = prod
        .send(FutureRecord::to(&topic).partition(0).key("k").payload(&big), Duration::from_secs(10))
        .await;
    assert!(res.is_err(), "expected MessageSizeTooLarge error");

    let missing = uniq("does-not-exist");
    let no_auto: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", uniq("noauto"))
        .set("allow.auto.create.topics", "false")
        .create()
        .unwrap();
    let md = no_auto
        .fetch_metadata(Some(&missing), Duration::from_secs(10))
        .unwrap();
    assert!(md.topics().is_empty() || md.topics()[0].error().is_some());

    delete_topic_quiet(&admin, &topic).await;
}
