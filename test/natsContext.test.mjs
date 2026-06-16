import assert from 'node:assert/strict'
import test from 'node:test'
import createNatsContext, { headers } from '../natsContext.js'
import { NATS_IP_ADDRESS } from './config.mjs'

function uniqueName(prefix) {
  return `${prefix}_${Date.now()}_${Math.random().toString(36).slice(2)}`
}

async function closeContext(natsContext) {
  try {
    const connection = await natsContext?.connection?.()
    await connection?.close?.()
  } catch { }
}

test('bucket forwards KV create options to NATS', async (t) => {
  assert.ok(NATS_IP_ADDRESS, 'NATS_IP_ADDRESS missing')

  const natsContext = createNatsContext({ servers: NATS_IP_ADDRESS })
  const name = uniqueName('context_options')
  let bucket

  t.after(async () => {
    try { await bucket?.destroy?.() } catch { }
    await closeContext(natsContext)
  })

  bucket = await natsContext.bucket(name, { history: 3, ttl: 60_000 })
  const cachedBucket = await natsContext.bucket(name, { history: 1, ttl: 1_000 })
  const status = await bucket.status()

  assert.equal(cachedBucket, bucket)
  assert.equal(status.bucket, name)
  assert.equal(status.history, 3)
  assert.equal(status.ttl, 60_000)
})

test('publish forwards JetStream publish options to NATS', async (t) => {
  assert.ok(NATS_IP_ADDRESS, 'NATS_IP_ADDRESS missing')

  const natsContext = createNatsContext({ servers: NATS_IP_ADDRESS })
  const streamName = uniqueName('CONTEXT_OPTIONS')
  const subject = `${streamName}.events.created`
  const msgID = uniqueName('message')
  const jsm = await natsContext.jetstreamManager()

  t.after(async () => {
    try { await jsm.streams.delete(streamName) } catch { }
    await closeContext(natsContext)
  })

  await jsm.streams.add({ name: streamName, subjects: [`${streamName}.>`] })

  const first = await natsContext.publish(subject, JSON.stringify({ ok: true }), { msgID })
  const second = await natsContext.publish(subject, JSON.stringify({ ok: true }), { msgID })

  assert.equal(first.duplicate, false)
  assert.equal(second.duplicate, true)
  assert.equal(second.seq, first.seq)
})

test('publish sends custom JetStream headers', async (t) => {
  assert.ok(NATS_IP_ADDRESS, 'NATS_IP_ADDRESS missing')

  const natsContext = createNatsContext({ servers: NATS_IP_ADDRESS })
  const streamName = uniqueName('CONTEXT_HEADERS')
  const subject = `${streamName}.events.created`
  const jsm = await natsContext.jetstreamManager()
  const hdrs = headers()
  hdrs.set('x-correlation-id', 'correlation-1')
  hdrs.set('x-tenant-id', 'tenant-1')

  t.after(async () => {
    try { await jsm.streams.delete(streamName) } catch { }
    await closeContext(natsContext)
  })

  await jsm.streams.add({ name: streamName, subjects: [`${streamName}.>`] })

  const ack = await natsContext.publish(
    subject,
    JSON.stringify({ ok: true }),
    { headers: hdrs, msgID: uniqueName('message') },
  )
  const stored = await jsm.streams.getMessage(streamName, { seq: ack.seq })

  assert.equal(stored.subject, subject)
  assert.equal(stored.header.get('x-correlation-id'), 'correlation-1')
  assert.equal(stored.header.get('x-tenant-id'), 'tenant-1')
})

test('jetstream forwards client options', async (t) => {
  assert.ok(NATS_IP_ADDRESS, 'NATS_IP_ADDRESS missing')

  const natsContext = createNatsContext({ servers: NATS_IP_ADDRESS })
  t.after(async () => closeContext(natsContext))

  const client = await natsContext.jetstream({ apiPrefix: '$JS.custom.API', timeout: 1_000 })
  const cachedClient = await natsContext.jetstream({ apiPrefix: '$JS.other.API', timeout: 2_000 })
  const options = client.getOptions()

  assert.equal(cachedClient, client)
  assert.equal(options.apiPrefix, '$JS.custom.API')
  assert.equal(options.timeout, 1_000)
})

test('jetstreamManager forwards manager options', async (t) => {
  assert.ok(NATS_IP_ADDRESS, 'NATS_IP_ADDRESS missing')

  const natsContext = createNatsContext({ servers: NATS_IP_ADDRESS })
  t.after(async () => closeContext(natsContext))

  const manager = await natsContext.jetstreamManager({ apiPrefix: '$JS.custom.API', checkAPI: false, timeout: 1_000 })
  const cachedManager = await natsContext.jetstreamManager({ apiPrefix: '$JS.other.API', checkAPI: false, timeout: 2_000 })
  const options = manager.getOptions()

  assert.equal(cachedManager, manager)
  assert.equal(options.apiPrefix, '$JS.custom.API')
  assert.equal(options.checkAPI, false)
  assert.equal(options.timeout, 1_000)
})

test('Kvm keeps the original connection-backed cache behavior', async (t) => {
  assert.ok(NATS_IP_ADDRESS, 'NATS_IP_ADDRESS missing')

  const natsContext = createNatsContext({ servers: NATS_IP_ADDRESS })
  t.after(async () => closeContext(natsContext))

  const kvm = await natsContext.Kvm()
  const cachedKvm = await natsContext.Kvm()

  assert.equal(cachedKvm, kvm)
})
