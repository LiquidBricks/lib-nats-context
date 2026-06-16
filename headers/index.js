import { headers } from '@nats-io/nats-core'

const CORRELATION_ID = 'x-correlation-id'

const hasValue = (value) => value !== undefined && value !== null

export function create(init = {}) {
  const state = {
    correlationID: init?.correlationID,
  }

  const builder = {
    correlationID(value) {
      state.correlationID = value
      return builder
    },
    build() {
      const hdrs = headers()
      if (hasValue(state.correlationID)) hdrs.set(CORRELATION_ID, String(state.correlationID))
      return hdrs
    },
  }

  return builder
}
