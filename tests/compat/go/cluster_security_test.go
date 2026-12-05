package rkcompat

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func TestSecurityTlsMtls_Go(t *testing.T) {
	bs := os.Getenv("SEC_TLS_BOOTSTRAP")
	caFile := os.Getenv("SEC_CA_CERT")
	certFile := os.Getenv("SEC_CLIENT_CERT")
	keyFile := os.Getenv("SEC_CLIENT_KEY")
	if bs == "" || caFile == "" {
		t.Skip("SEC_TLS_BOOTSTRAP not set")
	}

	caPem, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatalf("read ca: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPem) {
		t.Fatalf("parse ca cert failed")
	}
	tlsCfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			t.Fatalf("load client cert: %v", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(kgo.SeedBrokers(bs), kgo.DialTLSConfig(tlsCfg))
	if err != nil {
		t.Fatalf("tls client: %v", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	topic := uniquePrefix("go-mtls")
	if _, err := adm.CreateTopics(ctx, 1, 1, nil, topic); err != nil {
		t.Fatalf("tls create topic: %v", err)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("go-mtls-ok")}).FirstErr(); err != nil {
		t.Fatalf("tls produce: %v", err)
	}
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(bs),
		kgo.DialTLSConfig(tlsCfg),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}),
	)
	if err != nil {
		t.Fatalf("tls consumer: %v", err)
	}
	defer cons.Close()
	var got string
	deadline := time.Now().Add(10 * time.Second)
	for got == "" && time.Now().Before(deadline) {
		cons.PollFetches(ctx).EachRecord(func(r *kgo.Record) { got = string(r.Value) })
	}
	if got != "go-mtls-ok" {
		t.Fatalf("expected go-mtls-ok, got %q", got)
	}
}

func TestSecurityScramAcl_Go(t *testing.T) {
	bs := os.Getenv("SEC_SASL_BOOTSTRAP")
	if bs == "" {
		t.Skip("SEC_SASL_BOOTSTRAP not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Real SCRAM-SHA-256 client (bob)
	bob, err := kgo.NewClient(
		kgo.SeedBrokers(bs),
		kgo.SASL(scram.Auth{User: "bob", Pass: "bobpass256"}.AsSha256Mechanism()),
	)
	if err != nil {
		t.Fatalf("bob scram256: %v", err)
	}
	defer bob.Close()

	// Denied topic -> TopicAuthorizationFailed
	err = bob.ProduceSync(ctx, &kgo.Record{Topic: "sec-denied", Value: []byte("nope")}).FirstErr()
	if err != kerr.TopicAuthorizationFailed {
		t.Fatalf("expected TopicAuthorizationFailed on sec-denied, got %v", err)
	}
	// Allowed topic -> succeeds
	if err := bob.ProduceSync(ctx, &kgo.Record{Topic: "sec-allowed", Value: []byte("go-scram256-ok")}).FirstErr(); err != nil {
		t.Fatalf("bob scram256 produce allowed: %v", err)
	}

	// Real SCRAM-SHA-512 client (carol)
	carol, err := kgo.NewClient(
		kgo.SeedBrokers(bs),
		kgo.SASL(scram.Auth{User: "carol", Pass: "carolpass512"}.AsSha512Mechanism()),
	)
	if err != nil {
		t.Fatalf("carol scram512: %v", err)
	}
	defer carol.Close()
	if err := carol.ProduceSync(ctx, &kgo.Record{Topic: "sec-allowed", Value: []byte("go-scram512-ok")}).FirstErr(); err != nil {
		t.Fatalf("carol scram512 produce allowed: %v", err)
	}
}

func TestCluster3Node_Go(t *testing.T) {
	bs := os.Getenv("CLUSTER_BOOTSTRAP")
	if bs == "" {
		t.Skip("CLUSTER_BOOTSTRAP not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(kgo.SeedBrokers(bs), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatalf("cluster client: %v", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	md, err := adm.Metadata(ctx)
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	if len(md.Brokers) != 3 {
		t.Fatalf("expected 3 brokers, got %d", len(md.Brokers))
	}

	topic := uniquePrefix("go-c3")
	minIsr := "2"
	if _, err := adm.CreateTopics(ctx, 6, 3, map[string]*string{"min.insync.replicas": &minIsr}, topic); err != nil {
		t.Fatalf("create rf3 topic: %v", err)
	}
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	// Wait for 6 partitions with ISR=3 across 3 leaders
	leaders := map[int32]bool{}
	for i := 0; i < 30; i++ {
		tmd, err := adm.Metadata(ctx, topic)
		if err == nil && len(tmd.Topics[topic].Partitions) == 6 {
			all3 := true
			leaders = map[int32]bool{}
			for _, p := range tmd.Topics[topic].Partitions {
				if len(p.ISR) != 3 {
					all3 = false
				}
				leaders[p.Leader] = true
			}
			if all3 && len(leaders) == 3 {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(leaders) != 3 {
		t.Fatalf("expected leaders across 3 brokers, got %v", leaders)
	}

	// Cross-broker acks=all produce & group consume across all 6 partitions
	for i := 0; i < 36; i++ {
		if err := cl.ProduceSync(ctx, &kgo.Record{
			Topic:     topic,
			Partition: int32(i % 6),
			Key:       []byte(fmt.Sprintf("k-%d", i)),
			Value:     []byte(fmt.Sprintf("v-%d", i)),
		}).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	grp := uniquePrefix("go-c3-g")
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(bs),
		kgo.ConsumerGroup(grp),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("group cons: %v", err)
	}
	got := 0
	deadline := time.Now().Add(15 * time.Second)
	for got < 36 && time.Now().Before(deadline) {
		got += cons.PollFetches(ctx).NumRecords()
	}
	_ = cons.CommitUncommittedOffsets(ctx)
	cons.Close()
	if got != 36 {
		t.Fatalf("expected 36 records from 3-node cluster, got %d", got)
	}

	// Cross-broker EOS transactions (commit + abort + read_committed)
	txTopic := uniquePrefix("go-c3-tx")
	if _, err := adm.CreateTopics(ctx, 6, 3, map[string]*string{"min.insync.replicas": &minIsr}, txTopic); err != nil {
		t.Fatalf("create tx topic: %v", err)
	}
	defer func() { _, _ = adm.DeleteTopics(context.Background(), txTopic) }()
	time.Sleep(200 * time.Millisecond)

	txProd, err := kgo.NewClient(
		kgo.SeedBrokers(bs),
		kgo.TransactionalID(uniquePrefix("go-c3-txid")),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("tx prod: %v", err)
	}
	defer txProd.Close()

	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin 1: %v", err)
	}
	for p := int32(0); p < 6; p++ {
		if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: txTopic, Partition: p, Value: []byte(fmt.Sprintf("ok-%d", p))}).FirstErr(); err != nil {
			t.Fatalf("tx produce p%d: %v", p, err)
		}
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit 1: %v", err)
	}

	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin 2: %v", err)
	}
	for p := int32(0); p < 6; p++ {
		if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: txTopic, Partition: p, Value: []byte(fmt.Sprintf("aborted-%d", p))}).FirstErr(); err != nil {
			t.Fatalf("tx abort produce p%d: %v", p, err)
		}
	}
	if err := txProd.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatalf("abort 2: %v", err)
	}

	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin 3: %v", err)
	}
	for p := int32(0); p < 6; p++ {
		if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: txTopic, Partition: p, Value: []byte(fmt.Sprintf("ok2-%d", p))}).FirstErr(); err != nil {
			t.Fatalf("tx produce2 p%d: %v", p, err)
		}
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit 3: %v", err)
	}

	partsMap := map[int32]kgo.Offset{}
	for p := int32(0); p < 6; p++ {
		partsMap[p] = kgo.NewOffset().At(0)
	}
	rc, err := kgo.NewClient(
		kgo.SeedBrokers(bs),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{txTopic: partsMap}),
	)
	if err != nil {
		t.Fatalf("rc: %v", err)
	}
	defer rc.Close()
	var vals []string
	deadline = time.Now().Add(15 * time.Second)
	for len(vals) < 12 && time.Now().Before(deadline) {
		rc.PollFetches(ctx).EachRecord(func(r *kgo.Record) { vals = append(vals, string(r.Value)) })
	}
	if len(vals) != 12 {
		t.Fatalf("expected 12 committed records across 6 partitions, got %d (%v)", len(vals), vals)
	}
	for _, v := range vals {
		if len(v) >= 7 && v[:7] == "aborted" {
			t.Fatalf("read_committed leaked aborted record: %s", v)
		}
	}
}
