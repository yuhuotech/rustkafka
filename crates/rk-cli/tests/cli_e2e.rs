use std::path::PathBuf;

use rk_broker::Broker;
use rk_cli::client::ClientConnConfig;
use rk_cli::{
    Cli, ClusterCmd, Commands, GroupCmd, PerfArgs, StartArgs, TopicCmd, build_start_config,
    run_cli, run_cluster_cmd, run_cluster_cmd_with_config, run_group_cmd, run_perf_benchmark,
    run_topic_cmd,
};
use rk_config::{AuthMode, Config, RunMode};

#[tokio::test]
async fn cli_topic_cluster_group_doctor_config_and_perf_end_to_end() {
    let broker = Broker::start_ephemeral().await.unwrap();
    let addr = broker.kafka_addr().to_string();

    // Doctor & config commands
    let doc = run_cli(Cli {
        command: Commands::Doctor { config: None },
    })
    .await
    .unwrap();
    assert!(doc.as_str().contains("[OK]"));

    let cfg_out = run_cli(Cli {
        command: Commands::Config { config: None },
    })
    .await
    .unwrap();
    assert!(cfg_out.as_str().contains("listen_addr"));

    // Topic create -> list -> describe -> delete
    let created = run_topic_cmd(
        &addr,
        TopicCmd::Create {
            name: "cli-demo".into(),
            partitions: 2,
            replication_factor: 1,
        },
    )
    .await
    .unwrap();
    assert!(created.contains("cli-demo"));
    assert!(
        run_topic_cmd(&addr, TopicCmd::List)
            .await
            .unwrap()
            .contains("cli-demo")
    );
    assert!(
        run_topic_cmd(
            &addr,
            TopicCmd::Describe {
                name: "cli-demo".into(),
            }
        )
        .await
        .unwrap()
        .contains("partition=1")
    );

    // Cluster info & quorum
    assert!(
        run_cluster_cmd(&addr, ClusterCmd::Info)
            .await
            .unwrap()
            .contains("broker=1")
    );
    assert!(
        run_cluster_cmd(&addr, ClusterCmd::Quorum)
            .await
            .unwrap()
            .contains("leader=1")
    );

    // Group list
    let _ = run_group_cmd(&addr, GroupCmd::List).await.unwrap();

    // Built-in perf benchmark
    let perf = run_perf_benchmark(PerfArgs {
        bootstrap: addr.clone(),
        conn: ClientConnConfig::default(),
        topic: "cli-demo".into(),
        records: 500,
        record_size: 128,
        batch_size: 50,
        compression: "lz4".into(),
    })
    .await
    .unwrap();
    assert!(perf.contains("Produced 500 records"));

    // --records 0 must return Config error instead of panicking
    assert!(
        run_perf_benchmark(PerfArgs {
            bootstrap: addr.clone(),
            conn: ClientConnConfig::default(),
            topic: "cli-demo".into(),
            records: 0,
            record_size: 128,
            batch_size: 50,
            compression: "none".into(),
        })
        .await
        .is_err()
    );

    assert!(
        run_topic_cmd(
            &addr,
            TopicCmd::Delete {
                name: "cli-demo".into(),
            }
        )
        .await
        .unwrap()
        .contains("Deleted")
    );

    // Exercise build_start_config with cluster/rack/flags
    let start_cfg = build_start_config(&StartArgs {
        config: None,
        ephemeral: false,
        cluster: true,
        node_id: Some(3),
        listen: Some("127.0.0.1:19092".into()),
        advertise: Some("127.0.0.1".into()),
        cluster_addr: Some("127.0.0.1:19093".into()),
        http_addr: Some("127.0.0.1:18080".into()),
        join: vec!["127.0.0.1:9093".into()],
        data_dir: vec![PathBuf::from("./tmp-cli-data")],
        rack: Some("az-1".into()),
        no_web_ui: true,
    })
    .unwrap();
    assert_eq!(start_cfg.mode, RunMode::Cluster);
    assert_eq!(start_cfg.node_id, 3);
    assert!(!start_cfg.advanced.enable_web_ui);

    // Group describe & delete error path
    let gd = run_group_cmd(
        &addr,
        GroupCmd::Describe {
            group_id: "missing".into(),
        },
    )
    .await
    .unwrap();
    assert!(gd.contains("Dead"));
    assert!(
        run_group_cmd(
            &addr,
            GroupCmd::Delete {
                group_id: "missing".into(),
            }
        )
        .await
        .is_err()
    );

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn cli_connects_over_tls_with_sasl_plain_and_redacts_config_secrets_and_url_userinfo() {
    let dir = tempfile::tempdir().unwrap();
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_p = dir.path().join("server.crt");
    let key_p = dir.path().join("server.key");
    std::fs::write(&cert_p, ck.cert.pem()).unwrap();
    std::fs::write(&key_p, ck.key_pair.serialize_pem()).unwrap();

    let mut cfg = Config::ephemeral();
    cfg.security.tls = true;
    cfg.security.cert_path = Some(cert_p.clone());
    cfg.security.key_path = Some(key_p.clone());
    cfg.security.auth = AuthMode::Plain;
    cfg.security
        .static_users
        .insert("admin".into(), "topsecret".into());
    cfg.security.admin_http_token = Some("tok-secret".into());
    let broker = Broker::start(cfg).await.unwrap();
    let addr = broker.kafka_addr().to_string();

    let conn = ClientConnConfig {
        tls: true,
        ca_cert: Some(cert_p.clone()),
        client_cert: None,
        client_key: None,
        tls_server_name: Some("localhost".into()),
        sasl_mechanism: Some("PLAIN".into()),
        sasl_username: Some("admin".into()),
        sasl_password: Some("topsecret".into()),
    };
    let info = run_cluster_cmd_with_config(&addr, &conn, ClusterCmd::Info)
        .await
        .unwrap();
    assert!(info.contains("broker=1"), "got: {info}");

    // Config command redacts secrets AND embedded URL userinfo consistently via Config::redacted()
    let cfg_file = dir.path().join("sec.toml");
    std::fs::write(
        &cfg_file,
        r#"
advertise_host = "127.0.0.1"
[security]
admin_http_token = "plain-secret-val"
oauth_jwks_endpoint_url = "https://oidcuser:oidcpass@idp.internal/jwks.json"
[security.static_users]
admin = "super-pass"
[tiered_storage]
s3_endpoint = "https://s3user:s3pass@minio.internal:9000"
"#,
    )
    .unwrap();
    let shown = run_cli(Cli {
        command: Commands::Config {
            config: Some(cfg_file),
        },
    })
    .await
    .unwrap();
    let text = shown.as_str();
    assert!(!text.contains("plain-secret-val"));
    assert!(!text.contains("super-pass"));
    assert!(!text.contains("oidcuser:oidcpass"));
    assert!(!text.contains("s3user:s3pass"));
    assert!(text.contains("https://***@idp.internal/jwks.json"));
    assert!(text.contains("https://***@minio.internal:9000"));
    assert!(text.contains("***"));

    broker.shutdown().await.unwrap();
}
