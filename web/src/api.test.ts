import assert from 'node:assert/strict'
import { test } from 'node:test'
import { newKey } from './api.ts'

const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/

test('Idempotency-Keys are random v4 UUIDs', () => {
  const a = newKey()
  assert.match(a, UUID_V4)
  assert.notEqual(a, newKey())
})

// crypto.randomUUID exists only in secure contexts (HTTPS or localhost).
test('without crypto.randomUUID the fallback still makes v4 UUIDs', () => {
  Object.defineProperty(crypto, 'randomUUID', { value: undefined, configurable: true })
  try {
    assert.equal(typeof crypto.randomUUID, 'undefined', 'the fallback path is the one tested')
    const keys = new Set(Array.from({ length: 100 }, () => newKey()))
    assert.equal(keys.size, 100)
    for (const k of keys) assert.match(k, UUID_V4)
  } finally {
    delete (crypto as { randomUUID?: unknown }).randomUUID // back to the prototype's method
  }
})
