package rkcompat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func getBootstrap() string {
	if v := os.Getenv("KAFKA_BOOTSTRAP"); v != "" {
		return v
	}
	return "127.0.0.1:29092"
}

func uniquePrefix(tag string) string {
	return fmt.Sprintf("go-%s-%d", tag, time.Now().UnixNano()%1_000_000_000)
}

func newAdmin(t *testing.T) (*kgo.Client, *kadm.Client) {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.RequestTimeoutOverhead(10*time.Second),
	)
	if err != nil {
		t.Fatalf("new kgo client: %v", err)
	}
	return cl, kadm.NewClient(cl)
}

func createTopic(t *testing.T, adm *kadm.Client, name string, parts int32, cfg map[string]*string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := adm.CreateTopics(ctx, parts, 1, cfg, name)
	if err != nil {
		t.Fatalf("create topic %s: %v", name, err)
	}
	if err := resp.Error(); err != nil {
		t.Fatalf("create topic %s response err: %v", name, err)
	}
}

func Test01_ClusterMetadataAndLogDirs(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	meta, err := adm.Metadata(ctx)
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	if meta.Cluster == "" || len(meta.Brokers) == 0 {
		t.Fatalf("invalid metadata: cluster=%q brokers=%d", meta.Cluster, len(meta.Brokers))
	}
	dirs, err := adm.DescribeAllLogDirs(ctx, nil)
	if err != nil {
		t.Fatalf("describe log dirs: %v", err)
	}
	if len(dirs) == 0 {
		t.Fatalf("expected non-empty log dirs")
	}
}

func Test02_TopicLifecycleAndConfigs(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topic := uniquePrefix("life")
	ret := "86400000"
	createTopic(t, adm, topic, 3, map[string]*string{"retention.ms": &ret})

	// Duplicate topic fails with TOPIC_ALREADY_EXISTS
	dup, err := adm.CreateTopics(ctx, 3, 1, nil, topic)
	if err != nil {
		t.Fatalf("dup call transport err: %v", err)
	}
	if dup[topic].Err != kerr.TopicAlreadyExists {
		t.Fatalf("expected TopicAlreadyExists, got %v", dup[topic].Err)
	}

	// Describe & List
	listed, err := adm.ListTopics(ctx, topic)
	if err != nil || !listed.Has(topic) || len(listed[topic].Partitions) != 3 {
		t.Fatalf("list/describe topic failed: err=%v parts=%v", err, listed[topic].Partitions)
	}

	// Scale partitions 3 -> 5 (wait briefly for KRaft metadata propagation)
	up, err := adm.UpdatePartitions(ctx, 5, topic)
	if err != nil || up.Error() != nil {
		t.Fatalf("update partitions: err=%v resp=%v", err, up.Error())
	}
	var scaled kadm.TopicDetails
	for i := 0; i < 30; i++ {
		scaled, err = adm.ListTopics(ctx, topic)
		if err == nil && len(scaled[topic].Partitions) == 5 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || len(scaled[topic].Partitions) != 5 {
		t.Fatalf("expected 5 partitions after scale, got %d", len(scaled[topic].Partitions))
	}

	// IncrementalAlterConfigs + DescribeConfigs (wait briefly for KRaft propagation)
	newRet := "3600000"
	altRes, err := adm.AlterTopicConfigs(ctx, []kadm.AlterConfig{
		{Op: kadm.SetConfig, Name: "retention.ms", Value: &newRet},
	}, topic)
	if err != nil || len(altRes) == 0 || altRes[0].Err != nil {
		t.Fatalf("alter topic configs: err=%v resp=%+v", err, altRes)
	}
	found := false
	for i := 0; i < 30 && !found; i++ {
		cfgs, cerr := adm.DescribeTopicConfigs(ctx, topic)
		if cerr == nil && len(cfgs) > 0 {
			for _, c := range cfgs[0].Configs {
				if c.Key == "retention.ms" && c.Value != nil && *c.Value == "3600000" {
					found = true
					break
				}
			}
		}
		if !found {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if !found {
		t.Fatalf("retention.ms=3600000 not reflected in DescribeConfigs")
	}

	// Delete topic
	del, err := adm.DeleteTopics(ctx, topic)
	if err != nil || del.Error() != nil {
		t.Fatalf("delete topic: err=%v resp=%v", err, del.Error())
	}
}

func Test03_ProduceAllCodecsAcksHeadersTombstonesAndSeek(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := uniquePrefix("codecs")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	codecs := []struct {
		name  string
		codec kgo.CompressionCodec
	}{
		{"none", kgo.NoCompression()},
		{"gzip", kgo.GzipCompression()},
		{"snappy", kgo.SnappyCompression()},
		{"lz4", kgo.Lz4Compression()},
		{"zstd", kgo.ZstdCompression()},
	}

	baseTime := time.Now().Add(-5 * time.Second).Truncate(time.Millisecond)
	for i, c := range codecs {
		p, err := kgo.NewClient(
			kgo.SeedBrokers(getBootstrap()),
			kgo.ProducerBatchCompression(c.codec),
			kgo.RequiredAcks(kgo.AllISRAcks()),
			kgo.RecordPartitioner(kgo.ManualPartitioner()),
		)
		if err != nil {
			t.Fatalf("new producer (%s): %v", c.name, err)
		}
		rec := &kgo.Record{
			Topic:     topic,
			Partition: 0,
			Key:       []byte("k-" + c.name),
			Value:     []byte("v-" + c.name),
			Timestamp: baseTime.Add(time.Duration(i) * time.Second),
			Headers: []kgo.RecordHeader{
				{Key: "codec", Value: []byte(c.name)},
				{Key: "lang", Value: []byte("go")},
			},
		}
		if err := p.ProduceSync(ctx, rec).FirstErr(); err != nil {
			p.Close()
			t.Fatalf("produce (%s): %v", c.name, err)
		}
		p.Close()
	}

	// Produce Tombstone (nil value) + nil key + acks=0 on partition 1
	p0, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.RequiredAcks(kgo.NoAck()),
		kgo.DisableIdempotentWrite(),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("acks=0 producer: %v", err)
	}
	_ = p0.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 1, Key: []byte("ff"), Value: []byte("ok")})
	p0.Close()

	pm, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("manual producer: %v", err)
	}
	if err := pm.ProduceSync(ctx,
		&kgo.Record{Topic: topic, Partition: 0, Key: []byte("tomb"), Value: nil},
		&kgo.Record{Topic: topic, Partition: 0, Key: nil, Value: []byte("nullkey")},
	).FirstErr(); err != nil {
		pm.Close()
		t.Fatalf("produce tomb/nullkey: %v", err)
	}
	pm.Close()

	// Watermarks & Timestamp offset lookup (ListOffsets)
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil || starts[topic][0].Offset != 0 {
		t.Fatalf("start offsets: err=%v off=%v", err, starts[topic][0])
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil || ends[topic][0].Offset != 7 {
		t.Fatalf("end offsets expected 7, got err=%v off=%v", err, ends[topic][0])
	}
	tsOffs, err := adm.ListOffsetsAfterMilli(ctx, baseTime.Add(2*time.Second).UnixMilli(), topic)
	if err != nil || tsOffs[topic][0].Offset != 2 {
		t.Fatalf("timestamp lookup expected offset 2, got err=%v off=%v", err, tsOffs[topic][0])
	}

	// Consume all 7 records from partition 0 and verify headers/values/tombstone
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().At(0)},
		}),
	)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()

	var recs []*kgo.Record
	deadline := time.Now().Add(10 * time.Second)
	for len(recs) < 7 && time.Now().Before(deadline) {
		fetches := cons.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("fetch errors: %v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) { recs = append(recs, r) })
	}
	if len(recs) != 7 {
		t.Fatalf("expected 7 records, got %d", len(recs))
	}
	for i, c := range codecs {
		if string(recs[i].Key) != "k-"+c.name || string(recs[i].Value) != "v-"+c.name {
			t.Fatalf("mismatch at %d (%s): got k=%q v=%q", i, c.name, recs[i].Key, recs[i].Value)
		}
		if len(recs[i].Headers) < 2 || string(recs[i].Headers[0].Value) != c.name {
			t.Fatalf("header mismatch at %d: %+v", i, recs[i].Headers)
		}
	}
	if recs[5].Value != nil {
		t.Fatalf("expected tombstone nil value, got %q", recs[5].Value)
	}
	if recs[6].Key != nil || string(recs[6].Value) != "nullkey" {
		t.Fatalf("expected nil key + nullkey value, got k=%v v=%q", recs[6].Key, recs[6].Value)
	}
}

func Test04_ConsumerGroupCommitResumeAndAdmin(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := uniquePrefix("cg")
	group := uniquePrefix("grp")
	createTopic(t, adm, topic, 3, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	// Produce 9 messages across 3 partitions
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("prod: %v", err)
	}
	for i := 0; i < 9; i++ {
		if err := prod.ProduceSync(ctx, &kgo.Record{
			Topic: topic, Partition: int32(i % 3), Key: []byte("k"), Value: []byte(fmt.Sprintf("m-%d", i)),
		}).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}

	// Consumer 1 consumes 9 messages and commits
	c1, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("c1: %v", err)
	}
	got := 0
	deadline := time.Now().Add(15 * time.Second)
	for got < 9 && time.Now().Before(deadline) {
		f := c1.PollFetches(ctx)
		got += f.NumRecords()
	}
	if got != 9 {
		c1.Close()
		t.Fatalf("c1 expected 9 records, got %d", got)
	}
	if err := c1.CommitUncommittedOffsets(ctx); err != nil {
		c1.Close()
		t.Fatalf("commit offsets: %v", err)
	}

	// List & Describe group while active
	groups, err := adm.ListGroups(ctx)
	if _, ok := groups[group]; err != nil || !ok {
		t.Fatalf("list groups missing %s: err=%v", group, err)
	}
	desc, err := adm.DescribeGroups(ctx, group)
	if err != nil || len(desc[group].Members) != 1 {
		t.Fatalf("describe group failed: err=%v members=%d", err, len(desc[group].Members))
	}
	c1.Close()

	// Produce 3 more messages, start Consumer 2 -> resumes cleanly and sees only 3 new messages
	for i := 0; i < 3; i++ {
		if err := prod.ProduceSync(ctx, &kgo.Record{
			Topic: topic, Partition: int32(i), Value: []byte(fmt.Sprintf("new-%d", i)),
		}).FirstErr(); err != nil {
			t.Fatalf("produce extra: %v", err)
		}
	}
	prod.Close()

	c2, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("c2: %v", err)
	}
	got2 := 0
	deadline = time.Now().Add(15 * time.Second)
	for got2 < 3 && time.Now().Before(deadline) {
		f := c2.PollFetches(ctx)
		got2 += f.NumRecords()
	}
	if got2 != 3 {
		c2.Close()
		t.Fatalf("c2 expected 3 resumed records, got %d", got2)
	}
	_ = c2.CommitUncommittedOffsets(ctx)
	c2.Close()

	// FetchOffsets -> DeleteOffsets -> DeleteGroup
	offs, err := adm.FetchOffsets(ctx, group)
	if err != nil || offs[topic][0].At != 4 {
		t.Fatalf("fetch offsets expected 4 on p0, got err=%v at=%v", err, offs[topic][0])
	}
	var delSet kadm.TopicsSet
	delSet.Add(topic, 0)
	_, err = adm.DeleteOffsets(ctx, group, delSet)
	if err != nil {
		t.Fatalf("delete offsets: %v", err)
	}
	_, err = adm.DeleteGroup(ctx, group)
	if err != nil {
		t.Fatalf("delete group: %v", err)
	}
}

func Test05_TransactionsEosCommitAbortDeleteRecordsAndQuotas(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := uniquePrefix("txn")
	txnID := uniquePrefix("txid")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	txProd, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.TransactionalID(txnID),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("txn client: %v", err)
	}
	defer txProd.Close()

	// Txn 1: COMMIT
	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin txn 1: %v", err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("tx-commit-1")}).FirstErr(); err != nil {
		t.Fatalf("produce txn 1: %v", err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit txn 1: %v", err)
	}

	// Txn 2: ABORT (must be filtered out for ReadCommitted consumers!)
	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin txn 2: %v", err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("tx-abort-secret")}).FirstErr(); err != nil {
		t.Fatalf("produce txn 2: %v", err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatalf("abort txn 2: %v", err)
	}

	// Txn 3: COMMIT after abort
	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin txn 3: %v", err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("tx-commit-2")}).FirstErr(); err != nil {
		t.Fatalf("produce txn 3: %v", err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit txn 3: %v", err)
	}

	// ReadCommitted consumer must see ONLY tx-commit-1 and tx-commit-2
	rcCons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().At(0)},
		}),
	)
	if err != nil {
		t.Fatalf("rc consumer: %v", err)
	}
	defer rcCons.Close()

	var vals []string
	deadline := time.Now().Add(10 * time.Second)
	for len(vals) < 2 && time.Now().Before(deadline) {
		f := rcCons.PollFetches(ctx)
		f.EachRecord(func(r *kgo.Record) { vals = append(vals, string(r.Value)) })
	}
	if len(vals) != 2 || vals[0] != "tx-commit-1" || vals[1] != "tx-commit-2" {
		t.Fatalf("read_committed expected [tx-commit-1, tx-commit-2], got %v", vals)
	}

	// DeleteRecords
	var delOffs kadm.Offsets
	delOffs.Add(kadm.Offset{Topic: topic, Partition: 0, At: 1})
	delRes, err := adm.DeleteRecords(ctx, delOffs)
	if err != nil || delRes.Error() != nil {
		t.Fatalf("delete records: err=%v resp=%v", err, delRes.Error())
	}

	// DescribeProducers & ListTransactions
	var prodSet kadm.TopicsSet
	prodSet.Add(topic, 0)
	prods, err := adm.DescribeProducers(ctx, prodSet)
	if err != nil || len(prods) == 0 {
		t.Fatalf("describe producers: err=%v prods=%+v", err, prods)
	}
	txns, err := adm.ListTransactions(ctx, nil, nil)
	if err != nil {
		t.Fatalf("list transactions: %v", err)
	}
	if len(txns) == 0 {
		t.Fatalf("expected non-empty transaction list")
	}

	// Client Quotas create -> describe -> remove
	cid := uniquePrefix("qclient")
	qres, err := adm.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{
		{
			Entity: kadm.ClientQuotaEntity{{Type: "client-id", Name: &cid}},
			Ops:    []kadm.AlterClientQuotaOp{{Key: "producer_byte_rate", Value: 2_000_000}},
		},
	})
	if err != nil || len(qres) == 0 || qres[0].Err != nil {
		t.Fatalf("alter client quotas: err=%v resp=%+v", err, qres)
	}
	var qdesc kadm.DescribedClientQuotas
	for i := 0; i < 30; i++ {
		qdesc, err = adm.DescribeClientQuotas(ctx, false, nil)
		if err == nil && len(qdesc) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil || len(qdesc) == 0 {
		t.Fatalf("describe client quotas: err=%v count=%d", err, len(qdesc))
	}
	_, _ = adm.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{
		{
			Entity: kadm.ClientQuotaEntity{{Type: "client-id", Name: &cid}},
			Ops:    []kadm.AlterClientQuotaOp{{Key: "producer_byte_rate", Remove: true}},
		},
	})
}

func Test06_MultiConsumerLiveRebalanceAndFailover(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := uniquePrefix("rebal")
	group := uniquePrefix("rebal-g")
	createTopic(t, adm, topic, 4, nil)
	defer func() {
		_, _ = adm.DeleteGroup(context.Background(), group)
		_, _ = adm.DeleteTopics(context.Background(), topic)
	}()

	var mu1, mu2 sync.Mutex
	p1 := map[int32]bool{}
	p2 := map[int32]bool{}

	c1, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.HeartbeatInterval(500*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			mu1.Lock()
			for _, p := range m[topic] {
				p1[p] = true
			}
			mu1.Unlock()
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			mu1.Lock()
			for _, p := range m[topic] {
				delete(p1, p)
			}
			mu1.Unlock()
		}),
	)
	if err != nil {
		t.Fatalf("c1: %v", err)
	}
	defer c1.Close()

	// Wait for c1 to claim all 4 partitions
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(ctx, 150*time.Millisecond)
		c1.PollFetches(pctx)
		pcancel()
		mu1.Lock()
		n1 := len(p1)
		mu1.Unlock()
		if n1 == 4 {
			break
		}
	}

	// Join c2 -> both must hold non-empty disjoint partitions summing to 4
	c2, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.HeartbeatInterval(500*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			mu2.Lock()
			for _, p := range m[topic] {
				p2[p] = true
			}
			mu2.Unlock()
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			mu2.Lock()
			for _, p := range m[topic] {
				delete(p2, p)
			}
			mu2.Unlock()
		}),
	)
	if err != nil {
		t.Fatalf("c2: %v", err)
	}

	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		pctx1, pc1 := context.WithTimeout(ctx, 120*time.Millisecond)
		c1.PollFetches(pctx1)
		pc1()
		pctx2, pc2 := context.WithTimeout(ctx, 120*time.Millisecond)
		c2.PollFetches(pctx2)
		pc2()
		mu1.Lock()
		n1 := len(p1)
		mu1.Unlock()
		mu2.Lock()
		n2 := len(p2)
		mu2.Unlock()
		if n1 > 0 && n2 > 0 && n1+n2 == 4 {
			break
		}
	}
	mu1.Lock()
	n1 := len(p1)
	mu1.Unlock()
	mu2.Lock()
	n2 := len(p2)
	mu2.Unlock()
	if n1 == 0 || n2 == 0 || n1+n2 != 4 {
		c2.Close()
		t.Fatalf("expected split across 2 consumers summing to 4, got c1=%d c2=%d", n1, n2)
	}

	// Close c2 -> c1 must take back all 4 partitions
	c2.Close()
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		pctx1, pc1 := context.WithTimeout(ctx, 150*time.Millisecond)
		c1.PollFetches(pctx1)
		pc1()
		mu1.Lock()
		n1 = len(p1)
		mu1.Unlock()
		if n1 == 4 {
			break
		}
	}
	if n1 != 4 {
		t.Fatalf("expected c1 to reclaim all 4 partitions after c2 closed, got %d", n1)
	}
}

func Test07_StaticGroupMembership(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topic := uniquePrefix("static")
	group := uniquePrefix("static-g")
	inst := uniquePrefix("inst")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte("k"), Value: []byte("sv1")}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	c1, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumerGroup(group),
		kgo.InstanceID(inst),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("static c1: %v", err)
	}
	got := 0
	deadline := time.Now().Add(10 * time.Second)
	for got < 1 && time.Now().Before(deadline) {
		got += c1.PollFetches(ctx).NumRecords()
	}
	if got != 1 {
		c1.Close()
		t.Fatalf("expected 1 record on static member, got %d", got)
	}
	_ = c1.CommitUncommittedOffsets(ctx)
	desc, err := adm.DescribeGroups(ctx, group)
	if err != nil || len(desc[group].Members) != 1 || desc[group].Members[0].InstanceID == nil || *desc[group].Members[0].InstanceID != inst {
		c1.Close()
		t.Fatalf("static instance id mismatch: err=%v members=%+v", err, desc[group].Members)
	}
	c1.Close()
}

func Test08_ConsumerPauseResumeAndLatestOffset(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topic := uniquePrefix("pause")
	createTopic(t, adm, topic, 1, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("old-before-end")}).FirstErr(); err != nil {
		t.Fatalf("produce old: %v", err)
	}

	cons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		t.Fatalf("cons: %v", err)
	}
	defer cons.Close()

	// Initialize metadata & end offset, then pause topic
	pctx, pc := context.WithTimeout(ctx, 400*time.Millisecond)
	_ = cons.PollFetches(pctx)
	pc()
	cons.PauseFetchTopics(topic)

	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("after-resume")}).FirstErr(); err != nil {
		t.Fatalf("produce new: %v", err)
	}

	pctx2, pc2 := context.WithTimeout(ctx, 400*time.Millisecond)
	if n := cons.PollFetches(pctx2).NumRecords(); n != 0 {
		pc2()
		t.Fatalf("expected 0 records while paused, got %d", n)
	}
	pc2()

	cons.ResumeFetchTopics(topic)
	var vals []string
	deadline := time.Now().Add(10 * time.Second)
	for len(vals) < 1 && time.Now().Before(deadline) {
		cons.PollFetches(ctx).EachRecord(func(r *kgo.Record) { vals = append(vals, string(r.Value)) })
	}
	if len(vals) != 1 || vals[0] != "after-resume" {
		t.Fatalf("expected [after-resume], got %v", vals)
	}
}

func Test09_RegexTopicSubscription(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pfx := uniquePrefix("pat")
	t1, t2, tOther := pfx+"-one", pfx+"-two", uniquePrefix("other")
	createTopic(t, adm, t1, 1, nil)
	createTopic(t, adm, t2, 1, nil)
	createTopic(t, adm, tOther, 1, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), t1, t2, tOther) }()

	_ = cl.ProduceSync(ctx,
		&kgo.Record{Topic: t1, Value: []byte("v1")},
		&kgo.Record{Topic: t2, Value: []byte("v2")},
		&kgo.Record{Topic: tOther, Value: []byte("v-ignored")},
	).FirstErr()

	cons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumeTopics("^"+pfx+"-.*"),
		kgo.ConsumeRegex(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("regex cons: %v", err)
	}
	defer cons.Close()

	seen := map[string]bool{}
	deadline := time.Now().Add(15 * time.Second)
	for len(seen) < 2 && time.Now().Before(deadline) {
		pctx, pc := context.WithTimeout(ctx, 500*time.Millisecond)
		cons.PollFetches(pctx).EachRecord(func(r *kgo.Record) { seen[string(r.Value)] = true })
		pc()
	}
	if !seen["v1"] || !seen["v2"] || seen["v-ignored"] {
		t.Fatalf("regex mismatch: seen=%v", seen)
	}
}

func Test10_AsyncBatchedAndLargePayload512KB(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	topic := uniquePrefix("large")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	prod, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ProducerLinger(10*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("batch prod: %v", err)
	}
	defer prod.Close()

	var wg sync.WaitGroup
	var errCount int
	var emu sync.Mutex
	for i := 0; i < 200; i++ {
		wg.Add(1)
		prod.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(i % 2), Value: []byte(fmt.Sprintf("b-%d", i))}, func(_ *kgo.Record, err error) {
			if err != nil {
				emu.Lock()
				errCount++
				emu.Unlock()
			}
			wg.Done()
		})
	}
	wg.Wait()
	if errCount > 0 {
		t.Fatalf("async batch produce had %d errors", errCount)
	}

	// 512 KB binary payload integrity check
	large := bytes.Repeat([]byte("RustKafka-512KB-Integrity-Check!"), 16*1024)
	wantHash := sha256.Sum256(large)
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Key: []byte("big"), Value: large}).FirstErr(); err != nil {
		t.Fatalf("produce 512KB: %v", err)
	}

	cons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.FetchMaxPartitionBytes(2*1024*1024),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().At(100)},
		}),
	)
	if err != nil {
		t.Fatalf("large cons: %v", err)
	}
	defer cons.Close()

	var got []byte
	deadline := time.Now().Add(10 * time.Second)
	for got == nil && time.Now().Before(deadline) {
		cons.PollFetches(ctx).EachRecord(func(r *kgo.Record) { got = r.Value })
	}
	if gotHash := sha256.Sum256(got); gotHash != wantHash {
		t.Fatalf("512KB SHA-256 mismatch (len=%d)", len(got))
	}
}

func Test11_TransactionalZombieFencing(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	topic := uniquePrefix("zombie")
	txID := uniquePrefix("ztx")
	createTopic(t, adm, topic, 1, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	zombie, err := kgo.NewClient(kgo.SeedBrokers(getBootstrap()), kgo.TransactionalID(txID))
	if err != nil {
		t.Fatalf("zombie: %v", err)
	}
	defer zombie.Close()

	if err := zombie.BeginTransaction(); err != nil {
		t.Fatalf("zombie begin: %v", err)
	}
	if err := zombie.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("z1")}).FirstErr(); err != nil {
		t.Fatalf("zombie produce: %v", err)
	}

	// Active producer claims same transactional.id -> fences zombie.
	// Note: Kafka 4.x may transiently return retriable CONCURRENT_TRANSACTIONS while aborting zombie's open txn.
	var active *kgo.Client
	var beginErr error
	for attempt := 0; attempt < 15; attempt++ {
		active, err = kgo.NewClient(kgo.SeedBrokers(getBootstrap()), kgo.TransactionalID(txID))
		if err != nil {
			t.Fatalf("active: %v", err)
		}
		beginErr = active.BeginTransaction()
		if beginErr == nil {
			break
		}
		active.Close()
		if !strings.Contains(beginErr.Error(), "CONCURRENT_TRANSACTIONS") {
			t.Fatalf("active begin: %v", beginErr)
		}
		time.Sleep(150 * time.Millisecond)
	}
	if beginErr != nil {
		t.Fatalf("active begin after retries: %v", beginErr)
	}
	if err := active.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("a1")}).FirstErr(); err != nil {
		active.Close()
		t.Fatalf("active produce: %v", err)
	}
	if err := active.EndTransaction(ctx, kgo.TryCommit); err != nil {
		active.Close()
		t.Fatalf("active commit: %v", err)
	}
	active.Close()

	if err := zombie.EndTransaction(ctx, kgo.TryCommit); err == nil {
		t.Fatalf("expected fenced error on zombie commit, got nil")
	}
}

func Test12_BoundaryErrorCodesAndBrokerAdmin(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Invalid topic name
	badRes, err := adm.CreateTopics(ctx, 1, 1, nil, "bad topic!")
	if err != nil {
		t.Fatalf("bad topic transport err: %v", err)
	}
	if badRes["bad topic!"].Err != kerr.InvalidTopicException {
		t.Fatalf("expected InvalidTopicException, got %v", badRes["bad topic!"].Err)
	}

	// 2. UpdatePartitions with non-increasing count fails with InvalidPartitions
	topic := uniquePrefix("bounds")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	upRes, err := adm.UpdatePartitions(ctx, 2, topic)
	if err != nil {
		t.Fatalf("update partitions transport err: %v", err)
	}
	if upRes[topic].Err != kerr.InvalidPartitions {
		t.Fatalf("expected InvalidPartitions, got %v", upRes[topic].Err)
	}

	// 3. Delete active non-empty group fails with NonEmptyGroup
	grp := uniquePrefix("active-g")
	c, err := kgo.NewClient(kgo.SeedBrokers(getBootstrap()), kgo.ConsumerGroup(grp), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatalf("active consumer: %v", err)
	}
	pctx, pc := context.WithTimeout(ctx, 1500*time.Millisecond)
	_ = c.PollFetches(pctx)
	pc()

	delRes, err := adm.DeleteGroup(ctx, grp)
	if err != nil && delRes.Err == nil {
		c.Close()
		t.Fatalf("delete group transport err: %v", err)
	}
	if delRes.Err != kerr.NonEmptyGroup {
		c.Close()
		t.Fatalf("expected NonEmptyGroup, got %v", delRes.Err)
	}
	c.Close()
	_, _ = adm.DeleteGroup(ctx, grp)

	// 4. Broker configs & ListPartitionReassignments
	meta, err := adm.Metadata(ctx)
	if err != nil || len(meta.Brokers) == 0 {
		t.Fatalf("metadata: %v", err)
	}
	if _, err := adm.DescribeBrokerConfigs(ctx, meta.Brokers[0].NodeID); err != nil {
		t.Fatalf("describe broker configs: %v", err)
	}
	if _, err := adm.ListPartitionReassignments(ctx, nil); err != nil {
		t.Fatalf("list partition reassignments: %v", err)
	}
}

func Test13_MultiTopicEosAndReadUncommittedVsCommitted(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	t1, t2 := uniquePrefix("eos1"), uniquePrefix("eos2")
	txID := uniquePrefix("mt-tx")
	createTopic(t, adm, t1, 1, nil)
	createTopic(t, adm, t2, 1, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), t1, t2) }()

	txProd, err := kgo.NewClient(kgo.SeedBrokers(getBootstrap()), kgo.TransactionalID(txID))
	if err != nil {
		t.Fatalf("txProd: %v", err)
	}
	defer txProd.Close()

	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin 1: %v", err)
	}
	if err := txProd.ProduceSync(ctx,
		&kgo.Record{Topic: t1, Value: []byte("c1")},
		&kgo.Record{Topic: t2, Value: []byte("c2")},
	).FirstErr(); err != nil {
		t.Fatalf("produce 1: %v", err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit 1: %v", err)
	}

	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin 2: %v", err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: t1, Value: []byte("aborted-rec")}).FirstErr(); err != nil {
		t.Fatalf("produce 2: %v", err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatalf("abort 2: %v", err)
	}

	if err := txProd.BeginTransaction(); err != nil {
		t.Fatalf("begin 3: %v", err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{Topic: t1, Value: []byte("c3")}).FirstErr(); err != nil {
		t.Fatalf("produce 3: %v", err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit 3: %v", err)
	}

	// read_uncommitted exposes aborted-rec
	ru, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{t1: {0: kgo.NewOffset().At(0)}}),
	)
	if err != nil {
		t.Fatalf("ru: %v", err)
	}
	defer ru.Close()
	var ruVals []string
	deadline := time.Now().Add(10 * time.Second)
	for len(ruVals) < 3 && time.Now().Before(deadline) {
		ru.PollFetches(ctx).EachRecord(func(r *kgo.Record) { ruVals = append(ruVals, string(r.Value)) })
	}
	if len(ruVals) != 3 || ruVals[1] != "aborted-rec" {
		t.Fatalf("read_uncommitted expected [c1, aborted-rec, c3], got %v", ruVals)
	}

	// read_committed filters aborted-rec
	rc, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{t1: {0: kgo.NewOffset().At(0)}}),
	)
	if err != nil {
		t.Fatalf("rc: %v", err)
	}
	defer rc.Close()
	var rcVals []string
	deadline = time.Now().Add(10 * time.Second)
	for len(rcVals) < 2 && time.Now().Before(deadline) {
		rc.PollFetches(ctx).EachRecord(func(r *kgo.Record) { rcVals = append(rcVals, string(r.Value)) })
	}
	if len(rcVals) != 2 || rcVals[0] != "c1" || rcVals[1] != "c3" {
		t.Fatalf("read_committed expected [c1, c3], got %v", rcVals)
	}
}

func Test14_LongPollWakeupAndMessageTooLarge(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topic := uniquePrefix("lp-lim")
	maxBytes := "2048"
	createTopic(t, adm, topic, 1, map[string]*string{"max.message.bytes": &maxBytes})
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	// Oversized uncompressed message (> 2048 bytes) must fail with MessageTooLarge
	rawProd, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
	)
	if err != nil {
		t.Fatalf("rawProd: %v", err)
	}
	defer rawProd.Close()
	if err := rawProd.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: bytes.Repeat([]byte("A"), 8192)}).FirstErr(); err == nil {
		t.Fatalf("expected MessageTooLarge error, got nil")
	}

	// Long-poll fetch wakes up quickly when record arrives
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(4*time.Second),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}),
	)
	if err != nil {
		t.Fatalf("lp cons: %v", err)
	}
	defer cons.Close()

	go func() {
		time.Sleep(250 * time.Millisecond)
		_ = cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("wake-go")}).FirstErr()
	}()
	start := time.Now()
	var got string
	for got == "" && time.Since(start) < 5*time.Second {
		cons.PollFetches(ctx).EachRecord(func(r *kgo.Record) { got = string(r.Value) })
	}
	if got != "wake-go" || time.Since(start) > 3*time.Second {
		t.Fatalf("long-poll failed: got=%q elapsed=%v", got, time.Since(start))
	}
}

func Test15_DuplicateHeadersEmptyVsNullAndKeyOrdering(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topic := uniquePrefix("edge")
	createTopic(t, adm, topic, 3, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	// Duplicate header keys + empty bytes vs nil on partition 0 via explicit partitioner
	pm, err := kgo.NewClient(kgo.SeedBrokers(getBootstrap()), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatalf("pm: %v", err)
	}
	defer pm.Close()
	if err := pm.ProduceSync(ctx,
		&kgo.Record{
			Topic: topic, Partition: 0, Key: []byte{}, Value: []byte{},
			Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("1")}, {Key: "h", Value: []byte("2")}},
		},
		&kgo.Record{Topic: topic, Partition: 0, Key: nil, Value: nil},
	).FirstErr(); err != nil {
		t.Fatalf("produce edge: %v", err)
	}

	cons, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}),
	)
	if err != nil {
		t.Fatalf("cons: %v", err)
	}
	defer cons.Close()
	var recs []*kgo.Record
	deadline := time.Now().Add(10 * time.Second)
	for len(recs) < 2 && time.Now().Before(deadline) {
		cons.PollFetches(ctx).EachRecord(func(r *kgo.Record) { recs = append(recs, r) })
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(recs))
	}
	if recs[0].Key == nil || len(recs[0].Key) != 0 || recs[0].Value == nil || len(recs[0].Value) != 0 {
		t.Fatalf("expected non-nil empty slice for record 0, got key=%v val=%v", recs[0].Key, recs[0].Value)
	}
	if len(recs[0].Headers) != 2 || string(recs[0].Headers[0].Value) != "1" || string(recs[0].Headers[1].Value) != "2" {
		t.Fatalf("duplicate header order mismatch: %+v", recs[0].Headers)
	}
	if recs[1].Key != nil || recs[1].Value != nil {
		t.Fatalf("expected nil key and nil value for record 1, got key=%v val=%v", recs[1].Key, recs[1].Value)
	}

	// Key-hash deterministic partitioning across 15 messages
	firstPart := int32(-1)
	for i := 0; i < 15; i++ {
		res := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte("sticky-key"), Value: []byte(fmt.Sprintf("v-%d", i))})
		if err := res.FirstErr(); err != nil {
			t.Fatalf("key produce %d: %v", i, err)
		}
		p := res[0].Record.Partition
		if firstPart == -1 {
			firstPart = p
		} else if p != firstPart {
			t.Fatalf("key hashed to different partition: %d vs %d", p, firstPart)
		}
	}
}

func Test16_TopicIdMetadataAndRemoveStaticMember(t *testing.T) {
	cl, adm := newAdmin(t)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topic := uniquePrefix("tid-rm")
	grp := uniquePrefix("rm-g")
	inst := uniquePrefix("rm-i")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	// Verify non-zero TopicID via Metadata
	md, err := adm.Metadata(ctx, topic)
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	tid := md.Topics[topic].ID
	var zeroID [16]byte
	if tid == zeroID {
		t.Fatalf("expected non-zero TopicID for %s", topic)
	}

	// Static member join -> close without LeaveGroup -> explicit RemoveMembersFromGroup -> DeleteGroup succeeds
	c, err := kgo.NewClient(
		kgo.SeedBrokers(getBootstrap()),
		kgo.ConsumerGroup(grp),
		kgo.InstanceID(inst),
		kgo.ConsumeTopics(topic),
		kgo.SessionTimeout(30*time.Second),
	)
	if err != nil {
		t.Fatalf("static c: %v", err)
	}
	pctx, pc := context.WithTimeout(ctx, 1500*time.Millisecond)
	_ = c.PollFetches(pctx)
	pc()
	c.Close()

	lres, err := adm.LeaveGroup(ctx, kadm.LeaveGroup(grp).InstanceIDs(inst))
	if err != nil || lres.Error() != nil {
		t.Fatalf("remove static member failed: err=%v resp=%v", err, lres.Error())
	}
	if delRes, err := adm.DeleteGroup(ctx, grp); err != nil || delRes.Err != nil {
		t.Fatalf("delete group after static removal failed: err=%v resp=%+v", err, delRes)
	}
}
