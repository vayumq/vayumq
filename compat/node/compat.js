// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// kafkajs compat client. Usage: node compat.js <bootstrap> <topic>
// Prints one "RESULT <scenario> PASS|FAIL <detail>" line per scenario.
// kafkajs has no assign() API: its only consumer is a group consumer, so d-consume needs group APIs too.
const { Kafka, logLevel } = require('kafkajs')

const [boot, topic] = process.argv.slice(2)
const N = 1000
const expected = Array.from({ length: N }, (_, i) => `k-${i}=v-${i}`).sort().join(',')
const kafka = new Kafka({ clientId: 'vayumq-compat', brokers: [boot], logLevel: logLevel.NOTHING })

const withTimeout = (p, ms = 30000) =>
  Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error(`timeout after ${ms}ms`)), ms))])

async function run(name, fn) {
  try {
    console.log(`RESULT ${name} PASS ${(await withTimeout(fn())) || ''}`)
  } catch (e) {
    console.log(`RESULT ${name} FAIL ${e.name}: ${e.message}`.replace(/\n/g, ' '))
  }
}

// Group consumer reading the whole topic; returns the consumer still connected.
async function consumeAll(groupId) {
  const c = kafka.consumer({ groupId })
  const got = []
  const next = {} // partition -> next offset to commit
  await c.connect()
  await c.subscribe({ topic, fromBeginning: true })
  await new Promise((resolve, reject) => {
    c.on(c.events.CRASH, (e) => reject(e.payload.error))
    c.run({
      autoCommit: false,
      eachMessage: async ({ partition, message }) => {
        next[partition] = String(Number(message.offset) + 1)
        got.push(`${message.key}=${message.value}`)
        if (got.length === N) resolve()
      },
    }).catch(reject)
  })
  if (got.sort().join(',') !== expected) throw new Error(`got ${got.length}/${N} records or content mismatch`)
  c.next = next
  return c
}

;(async () => {
  const admin = kafka.admin()

  await run('a-connect', async () => {
    await admin.connect()
    const { brokers } = await admin.describeCluster()
    if (!brokers.length) throw new Error('no brokers in metadata')
    return `${brokers.length} broker(s)`
  })

  await run('b-create', async () => {
    await admin.createTopics({ topics: [{ topic, numPartitions: 3 }], waitForLeaders: true })
    const { topics } = await admin.fetchTopicMetadata({ topics: [topic] })
    if (topics[0].partitions.length !== 3) throw new Error(`metadata shows ${topics[0].partitions.length} partitions`)
    return '3 partitions'
  })

  await run('c-produce', async () => {
    const p = kafka.producer()
    await p.connect()
    const messages = Array.from({ length: N }, (_, i) => ({ key: `k-${i}`, value: `v-${i}` }))
    await p.send({ topic, acks: -1, messages })
    await p.disconnect()
    return `${N} acked`
  })

  await run('d-consume', async () => {
    const c = await consumeAll(`${topic}-assign`)
    await c.disconnect()
    return `${N} records match (via group consumer)`
  })

  await run('e-group', async () => {
    const group = `${topic}-group`
    const c = await consumeAll(group)
    await c.commitOffsets(Object.entries(c.next).map(([partition, offset]) => ({ topic, partition: Number(partition), offset })))
    await c.disconnect()
    const [{ partitions }] = await admin.fetchOffsets({ groupId: group, topics: [topic] })
    const sum = partitions.reduce((s, p) => s + Number(p.offset), 0)
    if (sum !== N) throw new Error(`committed offsets sum to ${sum}`)
    return 'committed'
  })

  process.exit(0)
})()
