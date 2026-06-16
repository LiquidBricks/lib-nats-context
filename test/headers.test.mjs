import assert from 'node:assert/strict'
import test from 'node:test'

import { create } from '../headers/index.js'

test('build returns NATS headers', () => {
  const hdrs = create().build()

  hdrs.set('x-test', 'ok')

  assert.equal(hdrs.get('x-test'), 'ok')
})

test('correlationID method builds x-correlation-id header fluently', () => {
  const builder = create().correlationID('correlation-1')

  assert.equal(builder.build().get('x-correlation-id'), 'correlation-1')
})

test('correlationID can be initialized', () => {
  const hdrs = create({ correlationID: 'correlation-2' }).build()

  assert.equal(hdrs.get('x-correlation-id'), 'correlation-2')
})
