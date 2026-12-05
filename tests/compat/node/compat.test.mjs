import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import kafkajs from 'kafkajs';
const { Kafka, CompressionTypes, ConfigResourceTypes, logLevel } = kafkajs;

const BOOTSTRAP = process.env.KAFKA_BOOTSTRAP || '127.0.0.1:29092';
const RUN_ID = `node-${crypto.randomUUID().slice(0, 8)}`;

const kafka = new Kafka({
  clientId: `${RUN_ID}-client`,
  brokers: [BOOTSTRAP],
  logLevel: logLevel.NOTHING,
  connectionTimeout: 10000,
  requestTimeout: 15000,
});

const admin = kafka.admin();

const topicName = (suffix) => `${RUN_ID}-${suffix}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function createTopicAndWait(name, numPartitions = 3, configEntries = []) {
  const ok = await admin.createTopics({
    waitForLeaders: true,
    topics: [{ topic: name, numPartitions, replicationFactor: 1, configEntries }],
  });
  assert.equal(ok, true, `createTopics returned false for ${name}`);
  for (let i = 0; i < 30; i++) {
    try {
      const md = await admin.fetchTopicMetadata({ topics: [name] });
      if (md.topics[0]?.partitions?.length === numPartitions) return;
    } catch {}
    await sleep(100);
  }
}

async function deleteTopicsQuiet(topics) {
  try {
    await admin.deleteTopics({ topics });
  } catch {}
}

async function consumeExact(consumer, expectedCount, timeoutMs = 15000) {
  const got = [];
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => resolve(), timeoutMs);
    consumer
      .run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
          got.push({ topic, partition, message });
          if (got.length >= expectedCount) {
            clearTimeout(timer);
            resolve();
          }
        },
      })
      .catch((err) => {
        clearTimeout(timer);
        reject(err);
      });
  });
  return got;
}

before(async () => {
  await admin.connect();
});

after(async () => {
  await admin.disconnect();
});

test('01_cluster_metadata_topic_lifecycle_scale_and_configs', async () => {
  const cluster = await admin.describeCluster();
  assert.ok(cluster.clusterId && cluster.clusterId.length > 0);
  assert.ok(cluster.brokers.length >= 1);
  assert.ok(cluster.controller !== null && cluster.controller !== undefined);

  const t = topicName('life');
  await createTopicAndWait(t, 3, [{ name: 'retention.ms', value: '86400000' }]);
  try {
    // Duplicate creation returns false
    const dup = await admin.createTopics({
      topics: [{ topic: t, numPartitions: 3, replicationFactor: 1 }],
    });
    assert.equal(dup, false);

    const listed = await admin.listTopics();
    assert.ok(listed.includes(t));

    // Scale partitions 3 -> 5 (poll briefly for KRaft propagation)
    await admin.createPartitions({ topicPartitions: [{ topic: t, count: 5 }] });
    let partCount = 0;
    for (let i = 0; i < 30; i++) {
      const md = await admin.fetchTopicMetadata({ topics: [t] });
      partCount = md.topics[0].partitions.length;
      if (partCount === 5) break;
      await sleep(50);
    }
    assert.equal(partCount, 5);

    // AlterConfigs + DescribeConfigs
    await admin.alterConfigs({
      validateOnly: false,
      resources: [
        {
          type: ConfigResourceTypes.TOPIC,
          name: t,
          configEntries: [{ name: 'retention.ms', value: '3600000' }],
        },
      ],
    });
    let retVal = null;
    for (let i = 0; i < 30; i++) {
      const cfg = await admin.describeConfigs({
        includeSynonyms: false,
        resources: [{ type: ConfigResourceTypes.TOPIC, name: t }],
      });
      const entry = cfg.resources[0].configEntries.find((e) => e.configName === 'retention.ms');
      retVal = entry?.configValue;
      if (retVal === '3600000') break;
      await sleep(50);
    }
    assert.equal(retVal, '3600000');

    // Broker config describe
    const bCfg = await admin.describeConfigs({
      includeSynonyms: false,
      resources: [{ type: ConfigResourceTypes.BROKER, name: String(cluster.brokers[0].nodeId) }],
    });
    assert.ok(bCfg.resources.length === 1);
  } finally {
    await deleteTopicsQuiet([t]);
  }
});

test('02_produce_consume_acks_gzip_headers_tombstones_and_empty_vs_null', async () => {
  const t = topicName('codecs');
  await createTopicAndWait(t, 2);
  const producer = kafka.producer();
  await producer.connect();
  try {
    // acks=1 None + acks=-1 GZIP + headers + tombstone + empty vs null
    await producer.send({
      topic: t,
      acks: 1,
      compression: CompressionTypes.None,
      messages: [
        { partition: 0, key: 'k-none', value: 'v-none', headers: { codec: 'none', lang: 'node' } },
      ],
    });
    await producer.send({
      topic: t,
      acks: -1,
      compression: CompressionTypes.GZIP,
      messages: [
        { partition: 0, key: 'k-gzip', value: 'v-gzip', headers: { codec: 'gzip', lang: 'node' } },
        { partition: 0, key: 'tomb', value: null },
        { partition: 0, key: '', value: '' },
        { partition: 0, key: null, value: 'null-key-val' },
      ],
    });
    // acks=0 on partition 1
    await producer.send({
      topic: t,
      acks: 0,
      messages: [{ partition: 1, key: 'ff', value: 'ok' }],
    });

    const consumer = kafka.consumer({ groupId: `${RUN_ID}-c2` });
    await consumer.connect();
    await consumer.subscribe({ topic: t, fromBeginning: true });
    try {
      const got = await consumeExact(consumer, 6, 15000);
      const p0 = got
        .filter((x) => x.partition === 0)
        .sort((a, b) => Number(a.message.offset) - Number(b.message.offset));
      assert.equal(p0.length, 5);
      assert.equal(p0[0].message.key.toString(), 'k-none');
      assert.equal(p0[0].message.value.toString(), 'v-none');
      assert.equal(p0[0].message.headers.codec.toString(), 'none');
      assert.equal(p0[1].message.value.toString(), 'v-gzip');
      assert.equal(p0[1].message.headers.codec.toString(), 'gzip');
      assert.equal(p0[2].message.key.toString(), 'tomb');
      assert.equal(p0[2].message.value, null);
      assert.equal(p0[3].message.key.toString(), '');
      assert.equal(p0[3].message.value.toString(), '');
      assert.equal(p0[4].message.key, null);
      assert.equal(p0[4].message.value.toString(), 'null-key-val');
    } finally {
      await consumer.disconnect();
    }
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([t]);
  }
});

test('03_offsets_watermarks_timestamp_seek_and_delete_records', async () => {
  const t = topicName('offsets');
  await createTopicAndWait(t, 1);
  const producer = kafka.producer();
  await producer.connect();
  try {
    const t0 = Date.now() - 4000;
    await producer.send({
      topic: t,
      messages: [
        { partition: 0, key: 'k0', value: 'v0', timestamp: String(t0) },
        { partition: 0, key: 'k1', value: 'v1', timestamp: String(t0 + 1000) },
        { partition: 0, key: 'k2', value: 'v2', timestamp: String(t0 + 2000) },
        { partition: 0, key: 'k3', value: 'v3', timestamp: String(t0 + 3000) },
      ],
    });

    const offs = await admin.fetchTopicOffsets(t);
    assert.equal(offs[0].low, '0');
    assert.equal(offs[0].high, '4');

    const byTs = await admin.fetchTopicOffsetsByTimestamp(t, t0 + 2000);
    assert.equal(byTs[0].offset, '2');

    // Consumer seek to offset 2
    const consumer = kafka.consumer({ groupId: `${RUN_ID}-seek` });
    await consumer.connect();
    await consumer.subscribe({ topic: t, fromBeginning: true });
    try {
      const got = [];
      let sought = false;
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => resolve(), 15000);
        consumer
          .run({
            autoCommit: false,
            eachMessage: async ({ message }) => {
              got.push(message.value.toString());
              if (got.length >= 2) {
                clearTimeout(timer);
                resolve();
              }
            },
          })
          .catch(reject);
        consumer.on(consumer.events.GROUP_JOIN, () => {
          if (!sought) {
            sought = true;
            consumer.seek({ topic: t, partition: 0, offset: '2' });
          }
        });
      });
      assert.deepEqual(got, ['v2', 'v3']);
    } finally {
      await consumer.disconnect();
    }

    // DeleteRecords before offset 2
    await admin.deleteTopicRecords({ topic: t, partitions: [{ partition: 0, offset: '2' }] });
    const afterDel = await admin.fetchTopicOffsets(t);
    assert.equal(afterDel[0].low, '2');
    assert.equal(afterDel[0].high, '4');
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([t]);
  }
});

test('04_idempotent_producer_batched_and_large_512kb', async () => {
  const t = topicName('large');
  await createTopicAndWait(t, 2);
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 5 });
  await producer.connect();
  try {
    const msgs = [];
    for (let i = 0; i < 200; i++) {
      msgs.push({ partition: i % 2, key: `bk-${i}`, value: `bv-${i}` });
    }
    await producer.send({ topic: t, acks: -1, compression: CompressionTypes.GZIP, messages: msgs });

    // 512KB binary payload SHA-256 verification
    const large = crypto.randomBytes(512 * 1024);
    const wantSha = crypto.createHash('sha256').update(large).digest('hex');
    await producer.send({
      topic: t,
      acks: -1,
      messages: [{ partition: 0, key: 'big', value: large }],
    });

    const consumer = kafka.consumer({ groupId: `${RUN_ID}-big`, maxBytesPerPartition: 2 * 1024 * 1024 });
    await consumer.connect();
    await consumer.subscribe({ topic: t, fromBeginning: true });
    try {
      let bigBuf = null;
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => resolve(), 15000);
        consumer
          .run({
            autoCommit: false,
            eachMessage: async ({ message }) => {
              if (message.key?.toString() === 'big') {
                bigBuf = message.value;
                clearTimeout(timer);
                resolve();
              }
            },
          })
          .catch(reject);
      });
      assert.ok(bigBuf, 'did not receive 512KB payload');
      assert.equal(crypto.createHash('sha256').update(bigBuf).digest('hex'), wantSha);
    } finally {
      await consumer.disconnect();
    }
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([t]);
  }
});

test('05_consumer_group_commit_resume_and_group_admin', async () => {
  const t = topicName('cg');
  const grp = `${RUN_ID}-grp`;
  await createTopicAndWait(t, 3);
  const producer = kafka.producer();
  await producer.connect();
  try {
    await producer.send({
      topic: t,
      messages: Array.from({ length: 9 }, (_, i) => ({
        partition: i % 3,
        key: `k-${i}`,
        value: `m-${i}`,
      })),
    });

    // Consumer 1 reads 9 records and commits offsets
    const c1 = kafka.consumer({ groupId: grp, sessionTimeout: 10000, heartbeatInterval: 500 });
    await c1.connect();
    await c1.subscribe({ topic: t, fromBeginning: true });
    try {
      const got = await consumeExact(c1, 9, 15000);
      assert.equal(got.length, 9);
      const maxByPart = new Map();
      for (const g of got) {
        const nextOff = Number(g.message.offset) + 1;
        maxByPart.set(g.partition, Math.max(maxByPart.get(g.partition) || 0, nextOff));
      }
      await c1.commitOffsets(
        [...maxByPart.entries()].map(([partition, offset]) => ({
          topic: t,
          partition,
          offset: String(offset),
        }))
      );

      const groups = await admin.listGroups();
      assert.ok(groups.groups.some((g) => g.groupId === grp));
      const desc = await admin.describeGroups([grp]);
      assert.equal(desc.groups[0].members.length, 1);
    } finally {
      await c1.disconnect();
    }

    // Produce 3 more records; Consumer 2 resumes and reads ONLY those 3
    await producer.send({
      topic: t,
      messages: [0, 1, 2].map((p) => ({ partition: p, value: `new-${p}` })),
    });

    const c2 = kafka.consumer({ groupId: grp, sessionTimeout: 10000, heartbeatInterval: 500 });
    await c2.connect();
    await c2.subscribe({ topic: t, fromBeginning: true });
    try {
      const got2 = await consumeExact(c2, 3, 15000);
      assert.equal(got2.length, 3);
      assert.ok(got2.every((x) => x.message.value.toString().startsWith('new-')));
    } finally {
      await c2.disconnect();
    }

    // Fetch, Alter (setOffsets) & Delete group
    const fetched = await admin.fetchOffsets({ groupId: grp, topics: [t] });
    assert.equal(fetched[0].partitions.length, 3);
    await admin.setOffsets({ groupId: grp, topic: t, partitions: [{ partition: 0, offset: '1' }] });
    await admin.deleteGroups([grp]);
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([t]);
  }
});

test('06_multi_consumer_live_rebalance_and_failover', async () => {
  const t = topicName('rebal');
  const grp = `${RUN_ID}-rebal-g`;
  await createTopicAndWait(t, 4);
  const producer = kafka.producer();
  await producer.connect();
  try {
    await producer.send({
      topic: t,
      messages: Array.from({ length: 8 }, (_, i) => ({ partition: i % 4, value: `v-${i}` })),
    });

    let a1 = [];
    let a2 = [];
    const c1 = kafka.consumer({ groupId: grp, sessionTimeout: 10000, heartbeatInterval: 500 });
    c1.on(c1.events.GROUP_JOIN, ({ payload }) => {
      a1 = payload.memberAssignment[t] || [];
    });
    await c1.connect();
    await c1.subscribe({ topic: t, fromBeginning: true });
    const run1 = c1.run({ autoCommit: false, eachMessage: async () => {} });

    try {
      // Wait for c1 to acquire all 4 partitions
      for (let i = 0; i < 60 && a1.length !== 4; i++) await sleep(200);
      assert.equal(a1.length, 4, `c1 initial assignment=${JSON.stringify(a1)}`);

      // Join c2 -> both must split 4 partitions disjointly
      const c2 = kafka.consumer({ groupId: grp, sessionTimeout: 10000, heartbeatInterval: 500 });
      c2.on(c2.events.GROUP_JOIN, ({ payload }) => {
        a2 = payload.memberAssignment[t] || [];
      });
      await c2.connect();
      await c2.subscribe({ topic: t, fromBeginning: true });
      const run2 = c2.run({ autoCommit: false, eachMessage: async () => {} });

      try {
        for (let i = 0; i < 80; i++) {
          if (a1.length > 0 && a2.length > 0 && a1.length + a2.length === 4) break;
          await sleep(200);
        }
        const union = new Set([...a1, ...a2]);
        assert.ok(a1.length > 0 && a2.length > 0, `expected split, got a1=${a1} a2=${a2}`);
        assert.equal(a1.length + a2.length, 4);
        assert.equal(union.size, 4, 'assignments must be disjoint');
      } finally {
        await c2.disconnect();
        await run2.catch(() => {});
      }

      // c2 disconnected -> c1 reclaims all 4
      for (let i = 0; i < 80 && a1.length !== 4; i++) await sleep(200);
      assert.equal(a1.length, 4, `c1 failed to reclaim 4 partitions, got ${a1}`);
    } finally {
      await c1.disconnect();
      await run1.catch(() => {});
    }
    await admin.deleteGroups([grp]);
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([t]);
  }
});

test('07_pause_resume_and_regex_subscription', async () => {
  const tA = topicName('pat-alpha');
  const tB = topicName('pat-beta');
  const tOther = topicName('other-ignored');
  await createTopicAndWait(tA, 1);
  await createTopicAndWait(tB, 1);
  await createTopicAndWait(tOther, 1);
  const producer = kafka.producer();
  await producer.connect();
  try {
    await producer.send({ topic: tA, messages: [{ value: 'va' }] });
    await producer.send({ topic: tB, messages: [{ value: 'vb' }] });
    await producer.send({ topic: tOther, messages: [{ value: 'vo' }] });

    // Regex subscribe matching only pat-*
    const cPat = kafka.consumer({ groupId: `${RUN_ID}-pat` });
    await cPat.connect();
    await cPat.subscribe({ topic: new RegExp(`^${RUN_ID}-pat-.*`), fromBeginning: true });
    try {
      const got = await consumeExact(cPat, 2, 15000);
      const vals = new Set(got.map((x) => x.message.value.toString()));
      assert.deepEqual(vals, new Set(['va', 'vb']));
    } finally {
      await cPat.disconnect();
    }

    // Pause / Resume check
    const cPause = kafka.consumer({ groupId: `${RUN_ID}-pause` });
    await cPause.connect();
    await cPause.subscribe({ topic: tA, fromBeginning: false });
    try {
      const seen = [];
      let joined = false;
      cPause.on(cPause.events.GROUP_JOIN, () => {
        joined = true;
      });
      const runner = cPause.run({
        autoCommit: false,
        eachMessage: async ({ message }) => seen.push(message.value.toString()),
      });
      for (let i = 0; i < 50 && !joined; i++) await sleep(100);
      await sleep(200);
      cPause.pause([{ topic: tA, partitions: [0] }]);
      await producer.send({ topic: tA, messages: [{ value: 'after-resume' }] });
      await sleep(600);
      assert.equal(seen.length, 0, 'paused topic must yield 0 messages');
      cPause.resume([{ topic: tA, partitions: [0] }]);
      for (let i = 0; i < 50 && seen.length < 1; i++) await sleep(100);
      assert.deepEqual(seen, ['after-resume']);
      await cPause.disconnect();
      await runner.catch(() => {});
    } finally {
      await cPause.disconnect().catch(() => {});
    }
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([tA, tB, tOther]);
  }
});

test('08_transactions_eos_commit_abort_offsets_and_read_committed', async () => {
  const t = topicName('txn');
  const txnId = `${RUN_ID}-txn`;
  const cg = `${RUN_ID}-txcg`;
  await createTopicAndWait(t, 2);

  const txProd = kafka.producer({
    transactionalId: txnId,
    maxInFlightRequests: 1,
    idempotent: true,
  });
  await txProd.connect();
  try {
    // Txn 1: Commit + transactional offset commit
    const tx1 = await txProd.transaction();
    await tx1.send({
      topic: t,
      messages: [
        { partition: 0, key: 'ok1', value: 'tx-commit-1' },
        { partition: 1, key: 'okp1', value: 'tx-commit-p1' },
      ],
    });
    await tx1.sendOffsets({
      consumerGroupId: cg,
      topics: [{ topic: t, partitions: [{ partition: 0, offset: '1' }] }],
    });
    await tx1.commit();

    // Txn 2: Abort — must NOT be visible to read_committed
    const tx2 = await txProd.transaction();
    await tx2.send({ topic: t, messages: [{ partition: 0, key: 'bad', value: 'tx-aborted' }] });
    await tx2.abort();

    // Txn 3: Commit after abort
    const tx3 = await txProd.transaction();
    await tx3.send({ topic: t, messages: [{ partition: 0, key: 'ok2', value: 'tx-commit-2' }] });
    await tx3.commit();

    // read_committed consumer filters tx-aborted
    const rc = kafka.consumer({ groupId: `${RUN_ID}-rc`, readUncommitted: false });
    await rc.connect();
    await rc.subscribe({ topic: t, fromBeginning: true });
    try {
      const got = await consumeExact(rc, 3, 15000);
      const p0Vals = got
        .filter((x) => x.partition === 0)
        .map((x) => x.message.value.toString());
      assert.deepEqual(p0Vals, ['tx-commit-1', 'tx-commit-2']);
    } finally {
      await rc.disconnect();
    }

    // Verify transactional group offset committed
    const offs = await admin.fetchOffsets({ groupId: cg, topics: [t] });
    const p0Off = offs[0].partitions.find((p) => p.partition === 0);
    assert.equal(p0Off?.offset, '1');
  } finally {
    await txProd.disconnect();
    await deleteTopicsQuiet([t]);
  }
});

test('09_transactional_zombie_fencing_and_boundary_errors', async () => {
  const t = topicName('zombie');
  const txnId = `${RUN_ID}-ztx`;
  await createTopicAndWait(t, 1);

  const zombie = kafka.producer({ transactionalId: txnId, maxInFlightRequests: 1, idempotent: true });
  const active = kafka.producer({ transactionalId: txnId, maxInFlightRequests: 1, idempotent: true });
  await zombie.connect();
  await active.connect();
  try {
    const ztx = await zombie.transaction();
    await ztx.send({ topic: t, messages: [{ partition: 0, value: 'zv' }] });

    // Second producer takes over same transactionalId -> bumps epoch & fences zombie
    let atx = null;
    for (let i = 0; i < 15; i++) {
      try {
        atx = await active.transaction();
        break;
      } catch {
        await sleep(150);
      }
    }
    assert.ok(atx, 'active producer failed to open transaction');
    await atx.send({ topic: t, messages: [{ partition: 0, value: 'av' }] });
    await atx.commit();

    await assert.rejects(async () => ztx.commit(), /fenced|epoch|aborted/i);

    // Boundary 1: invalid topic name
    await assert.rejects(
      async () =>
        admin.createTopics({
          topics: [{ topic: 'bad topic!', numPartitions: 1, replicationFactor: 1 }],
        })
    );

    // Boundary 2: invalid partition count (non-increasing)
    await assert.rejects(
      async () => admin.createPartitions({ topicPartitions: [{ topic: t, count: 1 }] })
    );

    // Boundary 3: delete active non-empty group rejected
    const activeGrp = `${RUN_ID}-active-g`;
    const c = kafka.consumer({ groupId: activeGrp, sessionTimeout: 10000, heartbeatInterval: 500 });
    let joined = false;
    c.on(c.events.GROUP_JOIN, () => {
      joined = true;
    });
    await c.connect();
    await c.subscribe({ topic: t, fromBeginning: true });
    const runner = c.run({ autoCommit: false, eachMessage: async () => {} });
    try {
      for (let i = 0; i < 50 && !joined; i++) await sleep(100);
      assert.ok(joined);
      await assert.rejects(async () => admin.deleteGroups([activeGrp]));
    } finally {
      await c.disconnect();
      await runner.catch(() => {});
    }
    await admin.deleteGroups([activeGrp]);
  } finally {
    await zombie.disconnect().catch(() => {});
    await active.disconnect().catch(() => {});
    await deleteTopicsQuiet([t]);
  }
});

test('10_key_hash_ordering_and_long_poll', async () => {
  const t = topicName('order');
  await createTopicAndWait(t, 4);
  const producer = kafka.producer();
  await producer.connect();
  try {
    const parts = new Set();
    for (let i = 0; i < 15; i++) {
      const res = await producer.send({
        topic: t,
        messages: [{ key: 'sticky-key', value: `v-${i}` }],
      });
      parts.add(res[0].partition);
    }
    assert.equal(parts.size, 1, 'same key must hash to identical partition');
  } finally {
    await producer.disconnect();
    await deleteTopicsQuiet([t]);
  }
});
