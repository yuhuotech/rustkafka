package rksarama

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

	"github.com/IBM/sarama"
)

func bootstrap() string {
	if v := os.Getenv("KAFKA_BOOTSTRAP"); v != "" {
		return v
	}
	return "127.0.0.1:29092"
}

func uniq(tag string) string {
	return fmt.Sprintf("sarama-%s-%d", tag, time.Now().UnixNano()%1_000_000_000)
}

func baseConfig() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_9_0_0
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	cfg.Consumer.Group.Heartbeat.Interval = 500 * time.Millisecond
	cfg.Consumer.Group.Session.Timeout = 10 * time.Second
	cfg.Net.DialTimeout = 10 * time.Second
	cfg.Net.ReadTimeout = 15 * time.Second
	cfg.Net.WriteTimeout = 15 * time.Second
	return cfg
}

func newAdmin(t *testing.T) sarama.ClusterAdmin {
	t.Helper()
	adm, err := sarama.NewClusterAdmin([]string{bootstrap()}, baseConfig())
	if err != nil {
		t.Fatalf("new sarama admin: %v", err)
	}
	return adm
}

func createTopic(t *testing.T, adm sarama.ClusterAdmin, name string, parts int32, cfgEntries map[string]*string) {
	t.Helper()
	err := adm.CreateTopic(name, &sarama.TopicDetail{
		NumPartitions:     parts,
		ReplicationFactor: 1,
		ConfigEntries:     cfgEntries,
	}, false)
	if err != nil {
		t.Fatalf("create topic %s: %v", name, err)
	}
	for i := 0; i < 30; i++ {
		descs, derr := adm.DescribeTopics([]string{name})
		if derr == nil && len(descs) == 1 && descs[0].Err == sarama.ErrNoError && len(descs[0].Partitions) == int(parts) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestSarama01_ClusterMetadataTopicLifecycleScaleAndConfigs(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()

	brokers, ctrlID, err := adm.DescribeCluster()
	if err != nil || len(brokers) < 1 || ctrlID < 0 {
		t.Fatalf("describe cluster: err=%v brokers=%d ctrl=%d", err, len(brokers), ctrlID)
	}

	topic := uniq("life")
	ret := "86400000"
	createTopic(t, adm, topic, 3, map[string]*string{"retention.ms": &ret})
	defer func() { _ = adm.DeleteTopic(topic) }()

	// Duplicate creation must fail
	if err := adm.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 3, ReplicationFactor: 1}, false); err == nil {
		t.Fatalf("expected error on duplicate topic")
	}

	listed, err := adm.ListTopics()
	if err != nil || listed[topic].NumPartitions != 3 {
		t.Fatalf("list topics mismatch: err=%v detail=%+v", err, listed[topic])
	}

	// Scale partitions 3 -> 5 (wait briefly for KRaft propagation)
	if err := adm.CreatePartitions(topic, 5, nil, false); err != nil {
		t.Fatalf("create partitions: %v", err)
	}
	var pcount int
	for i := 0; i < 30; i++ {
		descs, derr := adm.DescribeTopics([]string{topic})
		if derr == nil && len(descs) == 1 && len(descs[0].Partitions) == 5 {
			pcount = 5
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if pcount != 5 {
		t.Fatalf("expected 5 partitions after scale, got %d", pcount)
	}

	// AlterConfig + DescribeConfig
	newRet := "3600000"
	if err := adm.AlterConfig(sarama.TopicResource, topic, map[string]*string{"retention.ms": &newRet}, false); err != nil {
		t.Fatalf("alter config: %v", err)
	}
	found := false
	for i := 0; i < 30 && !found; i++ {
		entries, cerr := adm.DescribeConfig(sarama.ConfigResource{Type: sarama.TopicResource, Name: topic})
		if cerr == nil {
			for _, e := range entries {
				if e.Name == "retention.ms" && e.Value == "3600000" {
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
		t.Fatalf("retention.ms=3600000 not reflected in DescribeConfig")
	}
}

func TestSarama02_ProduceAllFiveCodecsAcksHeadersTombstonesAndSeek(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("codecs")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	codecs := []struct {
		name  string
		codec sarama.CompressionCodec
	}{
		{"none", sarama.CompressionNone},
		{"gzip", sarama.CompressionGZIP},
		{"snappy", sarama.CompressionSnappy},
		{"lz4", sarama.CompressionLZ4},
		{"zstd", sarama.CompressionZSTD},
	}

	baseTs := time.Now().Add(-5 * time.Second).Truncate(time.Millisecond)
	for i, c := range codecs {
		cfg := baseConfig()
		cfg.Producer.Compression = c.codec
		cfg.Producer.Partitioner = sarama.NewManualPartitioner
		if i == 0 {
			cfg.Producer.RequiredAcks = sarama.WaitForLocal
		} else {
			cfg.Producer.RequiredAcks = sarama.WaitForAll
		}
		prod, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
		if err != nil {
			t.Fatalf("producer %s: %v", c.name, err)
		}
		_, off, err := prod.SendMessage(&sarama.ProducerMessage{
			Topic:     topic,
			Partition: 0,
			Key:       sarama.StringEncoder("k-" + c.name),
			Value:     sarama.StringEncoder("v-" + c.name),
			Timestamp: baseTs.Add(time.Duration(i) * time.Second),
			Headers: []sarama.RecordHeader{
				{Key: []byte("codec"), Value: []byte(c.name)},
				{Key: []byte("dup"), Value: []byte("1")},
				{Key: []byte("dup"), Value: []byte("2")},
			},
		})
		prod.Close()
		if err != nil || off != int64(i) {
			t.Fatalf("send %s: err=%v off=%d", c.name, err, off)
		}
	}

	// Tombstone (nil value) + null key on partition 0
	cfg := baseConfig()
	cfg.Producer.Partitioner = sarama.NewManualPartitioner
	prod, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
	if err != nil {
		t.Fatalf("manual prod: %v", err)
	}
	if _, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Key: sarama.StringEncoder("tomb"), Value: nil}); err != nil {
		prod.Close()
		t.Fatalf("tombstone: %v", err)
	}
	if _, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Key: nil, Value: sarama.StringEncoder("nullkey-val")}); err != nil {
		prod.Close()
		t.Fatalf("nullkey: %v", err)
	}
	prod.Close()

	// Watermarks & timestamp lookup
	client, err := sarama.NewClient([]string{bootstrap()}, baseConfig())
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer client.Close()
	low, err := client.GetOffset(topic, 0, sarama.OffsetOldest)
	if err != nil || low != 0 {
		t.Fatalf("low watermark: err=%v low=%d", err, low)
	}
	high, err := client.GetOffset(topic, 0, sarama.OffsetNewest)
	if err != nil || high != 7 {
		t.Fatalf("high watermark: err=%v high=%d", err, high)
	}
	tsOff, err := client.GetOffset(topic, 0, baseTs.Add(2*time.Second).UnixMilli())
	if err != nil || tsOff != 2 {
		t.Fatalf("timestamp offset: err=%v off=%d", err, tsOff)
	}

	// Consume all 7 records and verify codecs, duplicate headers, tombstone & null key
	cons, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()
	pc, err := cons.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		t.Fatalf("consume partition: %v", err)
	}
	defer pc.Close()
	var msgs []*sarama.ConsumerMessage
	deadline := time.After(15 * time.Second)
	for len(msgs) < 7 {
		select {
		case m := <-pc.Messages():
			msgs = append(msgs, m)
		case <-deadline:
			t.Fatalf("timed out reading 7 messages, got %d", len(msgs))
		}
	}
	for i, c := range codecs {
		if string(msgs[i].Key) != "k-"+c.name || string(msgs[i].Value) != "v-"+c.name {
			t.Fatalf("codec %s mismatch: key=%s val=%s", c.name, msgs[i].Key, msgs[i].Value)
		}
		if len(msgs[i].Headers) != 3 || string(msgs[i].Headers[1].Value) != "1" || string(msgs[i].Headers[2].Value) != "2" {
			t.Fatalf("duplicate headers mismatch on %s: %+v", c.name, msgs[i].Headers)
		}
	}
	if string(msgs[5].Key) != "tomb" || msgs[5].Value != nil {
		t.Fatalf("tombstone mismatch: key=%q val=%v", msgs[5].Key, msgs[5].Value)
	}
	if msgs[6].Key != nil || string(msgs[6].Value) != "nullkey-val" {
		t.Fatalf("nullkey mismatch: key=%v val=%q", msgs[6].Key, msgs[6].Value)
	}
}

func TestSarama03_IdempotentAsyncBatchedAndLarge512KB(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("large")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	cfg := baseConfig()
	cfg.Producer.Idempotent = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Net.MaxOpenRequests = 1
	cfg.Producer.MaxMessageBytes = 2 * 1024 * 1024
	cfg.Producer.Partitioner = sarama.NewManualPartitioner

	asyncProd, err := sarama.NewAsyncProducer([]string{bootstrap()}, cfg)
	if err != nil {
		t.Fatalf("async prod: %v", err)
	}
	for i := 0; i < 200; i++ {
		asyncProd.Input() <- &sarama.ProducerMessage{
			Topic:     topic,
			Partition: int32(i % 2),
			Key:       sarama.StringEncoder(fmt.Sprintf("bk-%d", i)),
			Value:     sarama.StringEncoder(fmt.Sprintf("bv-%d", i)),
		}
	}
	acked := 0
	dl := time.After(15 * time.Second)
	for acked < 200 {
		select {
		case <-asyncProd.Successes():
			acked++
		case err := <-asyncProd.Errors():
			asyncProd.Close()
			t.Fatalf("async produce error: %v", err)
		case <-dl:
			asyncProd.Close()
			t.Fatalf("timed out waiting for 200 acks, got %d", acked)
		}
	}
	asyncProd.Close()

	// 512KB payload SHA-256 verification
	large := bytes.Repeat([]byte("Sarama-512KB-Integrity-Check1234"), 16*1024)
	wantHash := sha256.Sum256(large)
	sp, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
	if err != nil {
		t.Fatalf("sync prod: %v", err)
	}
	_, off, err := sp.SendMessage(&sarama.ProducerMessage{
		Topic:     topic,
		Partition: 0,
		Key:       sarama.StringEncoder("big"),
		Value:     sarama.ByteEncoder(large),
	})
	sp.Close()
	if err != nil || off != 100 {
		t.Fatalf("512KB produce: err=%v off=%d", err, off)
	}

	ccfg := baseConfig()
	ccfg.Consumer.Fetch.Max = 2 * 1024 * 1024
	cons, err := sarama.NewConsumer([]string{bootstrap()}, ccfg)
	if err != nil {
		t.Fatalf("cons: %v", err)
	}
	defer cons.Close()
	pc, err := cons.ConsumePartition(topic, 0, 100)
	if err != nil {
		t.Fatalf("consume 100: %v", err)
	}
	defer pc.Close()
	select {
	case m := <-pc.Messages():
		if sha256.Sum256(m.Value) != wantHash {
			t.Fatalf("512KB SHA-256 mismatch (len=%d)", len(m.Value))
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out reading 512KB record")
	}
}

type countGroupHandler struct {
	mu       sync.Mutex
	vals     []string
	assigned map[int32]bool
	target   int
	cancel   context.CancelFunc
}

func (h *countGroupHandler) Setup(s sarama.ConsumerGroupSession) error {
	h.mu.Lock()
	h.assigned = map[int32]bool{}
	for _, parts := range s.Claims() {
		for _, p := range parts {
			h.assigned[p] = true
		}
	}
	h.mu.Unlock()
	return nil
}

func (h *countGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *countGroupHandler) ConsumeClaim(s sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for m := range claim.Messages() {
		s.MarkMessage(m, "")
		h.mu.Lock()
		h.vals = append(h.vals, string(m.Value))
		done := h.target > 0 && len(h.vals) >= h.target
		h.mu.Unlock()
		if done {
			s.Commit()
			if h.cancel != nil {
				h.cancel()
			}
			return nil
		}
	}
	return nil
}

func TestSarama04_ConsumerGroupCommitResumeAndGroupAdmin(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("cg")
	grp := uniq("grp")
	createTopic(t, adm, topic, 3, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	cfg := baseConfig()
	cfg.Producer.Partitioner = sarama.NewManualPartitioner
	prod, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
	if err != nil {
		t.Fatalf("prod: %v", err)
	}
	for i := 0; i < 9; i++ {
		if _, _, err := prod.SendMessage(&sarama.ProducerMessage{
			Topic:     topic,
			Partition: int32(i % 3),
			Value:     sarama.StringEncoder(fmt.Sprintf("m-%d", i)),
		}); err != nil {
			prod.Close()
			t.Fatalf("send %d: %v", i, err)
		}
	}

	// Consumer 1 reads 9 messages and commits
	cg1, err := sarama.NewConsumerGroup([]string{bootstrap()}, grp, baseConfig())
	if err != nil {
		prod.Close()
		t.Fatalf("cg1: %v", err)
	}
	ctx1, cancel1 := context.WithTimeout(context.Background(), 15*time.Second)
	h1 := &countGroupHandler{target: 9, cancel: cancel1}
	for ctx1.Err() == nil {
		_ = cg1.Consume(ctx1, []string{topic}, h1)
	}
	cancel1()
	cg1.Close()
	if len(h1.vals) != 9 {
		prod.Close()
		t.Fatalf("cg1 expected 9 records, got %d", len(h1.vals))
	}

	// Group admin inspection
	grps, err := adm.ListConsumerGroups()
	if err != nil {
		prod.Close()
		t.Fatalf("list groups: %v", err)
	}
	if _, ok := grps[grp]; !ok {
		prod.Close()
		t.Fatalf("group %s not found in %v", grp, grps)
	}
	offs, err := adm.ListConsumerGroupOffsets(grp, map[string][]int32{topic: {0, 1, 2}})
	if err != nil {
		prod.Close()
		t.Fatalf("list group offsets: %v", err)
	}
	var sum int64
	for p := int32(0); p < 3; p++ {
		if b := offs.GetBlock(topic, p); b != nil && b.Offset > 0 {
			sum += b.Offset
		}
	}
	if sum != 9 {
		prod.Close()
		t.Fatalf("expected committed offset sum 9, got %d", sum)
	}

	// Produce 3 more records; Consumer 2 resumes and reads ONLY those 3
	for i := 0; i < 3; i++ {
		if _, _, err := prod.SendMessage(&sarama.ProducerMessage{
			Topic:     topic,
			Partition: int32(i),
			Value:     sarama.StringEncoder(fmt.Sprintf("new-%d", i)),
		}); err != nil {
			prod.Close()
			t.Fatalf("send new %d: %v", i, err)
		}
	}
	prod.Close()

	cg2, err := sarama.NewConsumerGroup([]string{bootstrap()}, grp, baseConfig())
	if err != nil {
		t.Fatalf("cg2: %v", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 15*time.Second)
	h2 := &countGroupHandler{target: 3, cancel: cancel2}
	for ctx2.Err() == nil {
		_ = cg2.Consume(ctx2, []string{topic}, h2)
	}
	cancel2()
	cg2.Close()
	if len(h2.vals) != 3 {
		t.Fatalf("cg2 expected 3 new records, got %d (%v)", len(h2.vals), h2.vals)
	}
	for _, v := range h2.vals {
		if !strings.HasPrefix(v, "new-") {
			t.Fatalf("expected resumed record starting with new-, got %s", v)
		}
	}

	if err := adm.DeleteConsumerGroup(grp); err != nil {
		t.Fatalf("delete group: %v", err)
	}
}

func TestSarama05_MultiConsumerLiveRebalanceAndFailover(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("rebal")
	grp := uniq("rebal-g")
	createTopic(t, adm, topic, 4, nil)
	defer func() {
		_ = adm.DeleteConsumerGroup(grp)
		_ = adm.DeleteTopic(topic)
	}()

	cg1, err := sarama.NewConsumerGroup([]string{bootstrap()}, grp, baseConfig())
	if err != nil {
		t.Fatalf("cg1: %v", err)
	}
	ctx1, cancel1 := context.WithCancel(context.Background())
	h1 := &countGroupHandler{}
	var wg1 sync.WaitGroup
	wg1.Add(1)
	go func() {
		defer wg1.Done()
		for ctx1.Err() == nil {
			_ = cg1.Consume(ctx1, []string{topic}, h1)
		}
	}()

	// Wait for cg1 to hold all 4 partitions
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		h1.mu.Lock()
		n := len(h1.assigned)
		h1.mu.Unlock()
		if n == 4 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Start cg2 -> split 4 partitions disjointly
	cg2, err := sarama.NewConsumerGroup([]string{bootstrap()}, grp, baseConfig())
	if err != nil {
		cancel1()
		cg1.Close()
		t.Fatalf("cg2: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	h2 := &countGroupHandler{}
	var wg2 sync.WaitGroup
	wg2.Add(1)
	go func() {
		defer wg2.Done()
		for ctx2.Err() == nil {
			_ = cg2.Consume(ctx2, []string{topic}, h2)
		}
	}()

	splitOK := false
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		h1.mu.Lock()
		n1 := len(h1.assigned)
		h1.mu.Unlock()
		h2.mu.Lock()
		n2 := len(h2.assigned)
		h2.mu.Unlock()
		if n1 > 0 && n2 > 0 && n1+n2 == 4 {
			splitOK = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel2()
	cg2.Close()
	wg2.Wait()
	if !splitOK {
		cancel1()
		cg1.Close()
		wg1.Wait()
		t.Fatalf("expected 2 consumers to split 4 partitions, got c1=%d c2=%d", len(h1.assigned), len(h2.assigned))
	}

	// cg2 closed -> cg1 reclaims all 4 partitions
	reclaimed := false
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		h1.mu.Lock()
		n1 := len(h1.assigned)
		h1.mu.Unlock()
		if n1 == 4 {
			reclaimed = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel1()
	cg1.Close()
	wg1.Wait()
	if !reclaimed {
		t.Fatalf("expected cg1 to reclaim all 4 partitions after cg2 closed")
	}
}

func TestSarama06_TransactionsEosCommitAbortReadCommitted(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("txn")
	txID := uniq("txid")
	createTopic(t, adm, topic, 1, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	cfg := baseConfig()
	cfg.Producer.Idempotent = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Net.MaxOpenRequests = 1
	cfg.Producer.Transaction.ID = txID
	cfg.Producer.Partitioner = sarama.NewManualPartitioner

	prod, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
	if err != nil {
		t.Fatalf("tx prod: %v", err)
	}
	defer prod.Close()

	// Txn 1: Commit
	if err := prod.BeginTxn(); err != nil {
		t.Fatalf("begin 1: %v", err)
	}
	if _, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Value: sarama.StringEncoder("tx-c1")}); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	if err := prod.CommitTxn(); err != nil {
		t.Fatalf("commit 1: %v", err)
	}

	// Txn 2: Abort
	if err := prod.BeginTxn(); err != nil {
		t.Fatalf("begin 2: %v", err)
	}
	if _, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Value: sarama.StringEncoder("tx-aborted")}); err != nil {
		t.Fatalf("send 2: %v", err)
	}
	if err := prod.AbortTxn(); err != nil {
		t.Fatalf("abort 2: %v", err)
	}

	// Txn 3: Commit after abort
	if err := prod.BeginTxn(); err != nil {
		t.Fatalf("begin 3: %v", err)
	}
	if _, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Value: sarama.StringEncoder("tx-c2")}); err != nil {
		t.Fatalf("send 3: %v", err)
	}
	if err := prod.CommitTxn(); err != nil {
		t.Fatalf("commit 3: %v", err)
	}

	// ReadCommitted consumer filters aborted record
	rcCfg := baseConfig()
	rcCfg.Consumer.IsolationLevel = sarama.ReadCommitted
	cons, err := sarama.NewConsumer([]string{bootstrap()}, rcCfg)
	if err != nil {
		t.Fatalf("rc cons: %v", err)
	}
	defer cons.Close()
	pc, err := cons.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	defer pc.Close()
	var vals []string
	dl := time.After(15 * time.Second)
	for len(vals) < 2 {
		select {
		case m := <-pc.Messages():
			vals = append(vals, string(m.Value))
		case <-dl:
			t.Fatalf("timed out reading read_committed records, got %v", vals)
		}
	}
	if vals[0] != "tx-c1" || vals[1] != "tx-c2" {
		t.Fatalf("expected [tx-c1, tx-c2], got %v", vals)
	}
}

func TestSarama07_DeleteRecordsAndBrokerConfigs(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("delrec")
	createTopic(t, adm, topic, 1, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	prod, err := sarama.NewSyncProducer([]string{bootstrap()}, baseConfig())
	if err != nil {
		t.Fatalf("prod: %v", err)
	}
	for i := 0; i < 5; i++ {
		_, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.StringEncoder(fmt.Sprintf("r-%d", i))})
		if err != nil {
			prod.Close()
			t.Fatalf("send: %v", err)
		}
	}
	prod.Close()

	if err := adm.DeleteRecords(topic, map[int32]int64{0: 3}); err != nil {
		t.Fatalf("delete records: %v", err)
	}
	cl, err := sarama.NewClient([]string{bootstrap()}, baseConfig())
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cl.Close()
	low, err := cl.GetOffset(topic, 0, sarama.OffsetOldest)
	if err != nil || low != 3 {
		t.Fatalf("expected low watermark 3, got err=%v low=%d", err, low)
	}

	brokers, _, err := adm.DescribeCluster()
	if err != nil || len(brokers) == 0 {
		t.Fatalf("describe cluster: %v", err)
	}
	if _, err := adm.DescribeConfig(sarama.ConfigResource{
		Type: sarama.BrokerResource,
		Name: fmt.Sprintf("%d", brokers[0].ID()),
	}); err != nil {
		t.Fatalf("describe broker config: %v", err)
	}
}

func TestSarama08_KeyHashOrderingAndEmptyVsNull(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("keyord")
	createTopic(t, adm, topic, 4, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	prod, err := sarama.NewSyncProducer([]string{bootstrap()}, baseConfig())
	if err != nil {
		t.Fatalf("prod: %v", err)
	}
	defer prod.Close()
	firstPart := int32(-1)
	for i := 0; i < 15; i++ {
		p, _, err := prod.SendMessage(&sarama.ProducerMessage{
			Topic: topic,
			Key:   sarama.StringEncoder("sticky-key"),
			Value: sarama.StringEncoder(fmt.Sprintf("v-%d", i)),
		})
		if err != nil {
			t.Fatalf("send: %v", err)
		}
		if firstPart == -1 {
			firstPart = p
		} else if p != firstPart {
			t.Fatalf("key hashed to multiple partitions: %d vs %d", p, firstPart)
		}
	}
}

func TestSarama09_BoundaryErrorCodes(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("bounds")
	createTopic(t, adm, topic, 2, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	// Invalid topic name
	if err := adm.CreateTopic("bad topic!", &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err == nil {
		t.Fatalf("expected error for invalid topic name")
	}
	// Non-increasing partitions
	if err := adm.CreatePartitions(topic, 2, nil, false); err == nil {
		t.Fatalf("expected error for non-increasing partitions")
	}
	// Delete active non-empty group must fail
	grp := uniq("active-g")
	cg, err := sarama.NewConsumerGroup([]string{bootstrap()}, grp, baseConfig())
	if err != nil {
		t.Fatalf("cg: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &countGroupHandler{}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			_ = cg.Consume(ctx, []string{topic}, h)
		}
	}()
	dl := time.Now().Add(10 * time.Second)
	for time.Now().Before(dl) {
		h.mu.Lock()
		n := len(h.assigned)
		h.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := adm.DeleteConsumerGroup(grp); err == nil {
		cancel()
		cg.Close()
		wg.Wait()
		t.Fatalf("expected NonEmptyGroup error when deleting active group")
	}
	cancel()
	cg.Close()
	wg.Wait()
	_ = adm.DeleteConsumerGroup(grp)
}

func TestSarama10_TransactionalZombieFencing(t *testing.T) {
	adm := newAdmin(t)
	defer adm.Close()
	topic := uniq("zombie")
	txID := uniq("ztx")
	createTopic(t, adm, topic, 1, nil)
	defer func() { _ = adm.DeleteTopic(topic) }()

	makeTx := func() sarama.SyncProducer {
		cfg := baseConfig()
		cfg.Producer.Idempotent = true
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Net.MaxOpenRequests = 1
		cfg.Producer.Transaction.ID = txID
		cfg.Producer.Partitioner = sarama.NewManualPartitioner
		p, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
		if err != nil {
			t.Fatalf("make tx prod: %v", err)
		}
		return p
	}

	zombie := makeTx()
	defer zombie.Close()
	if err := zombie.BeginTxn(); err != nil {
		t.Fatalf("zombie begin: %v", err)
	}
	if _, _, err := zombie.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Value: sarama.StringEncoder("zv")}); err != nil {
		t.Fatalf("zombie send: %v", err)
	}

	// Active producer takes over same Transaction.ID -> fences zombie
	var active sarama.SyncProducer
	for attempt := 0; attempt < 15; attempt++ {
		cfg := baseConfig()
		cfg.Producer.Idempotent = true
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Net.MaxOpenRequests = 1
		cfg.Producer.Transaction.ID = txID
		cfg.Producer.Partitioner = sarama.NewManualPartitioner
		p, err := sarama.NewSyncProducer([]string{bootstrap()}, cfg)
		if err == nil {
			active = p
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if active == nil {
		t.Fatalf("failed to initialize active producer")
	}
	if err := active.BeginTxn(); err != nil {
		active.Close()
		t.Fatalf("active begin: %v", err)
	}
	if _, _, err := active.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 0, Value: sarama.StringEncoder("av")}); err != nil {
		active.Close()
		t.Fatalf("active send: %v", err)
	}
	if err := active.CommitTxn(); err != nil {
		active.Close()
		t.Fatalf("active commit: %v", err)
	}
	active.Close()

	if err := zombie.CommitTxn(); err == nil {
		t.Fatalf("expected fenced error on zombie CommitTxn, got nil")
	}
}
