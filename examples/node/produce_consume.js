// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Produce 3 records to `hello-node` and read them back with kafkajs.
//   npm install kafkajs
//   node produce_consume.js            # BOOTSTRAP=host:port to use another broker
const { Kafka, logLevel } = require('kafkajs')

const boot = process.env.BOOTSTRAP || 'localhost:9092'
const topic = process.env.TOPIC || 'hello-node'
const kafka = new Kafka({ clientId: 'example-node', brokers: [boot], logLevel: logLevel.NOTHING })

;(async () => {
  const admin = kafka.admin()
  await admin.connect()
  await admin.createTopics({ topics: [{ topic, numPartitions: 3 }], waitForLeaders: true }) // false if it exists
  await admin.disconnect()

  const producer = kafka.producer()
  await producer.connect()
  await producer.send({ topic, acks: -1, messages: [0, 1, 2].map((i) => ({ key: `k${i}`, value: `hello ${i}` })) })
  await producer.disconnect()
  console.log('produced 3 records')

  const consumer = kafka.consumer({ groupId: 'example-node' })
  await consumer.connect()
  await consumer.subscribe({ topic, fromBeginning: true })
  let got = 0
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timed out waiting for records')), 30000)
    consumer.run({
      eachMessage: async ({ partition, message }) => {
        console.log(`consumed ${message.key}=${message.value} (partition ${partition}, offset ${message.offset})`)
        if (++got === 3) { clearTimeout(timer); resolve() }
      },
    })
  })
  await consumer.disconnect()
})().catch((e) => { console.error(e); process.exit(1) })
