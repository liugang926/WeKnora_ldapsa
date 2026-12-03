import assert from 'node:assert/strict'
import test from 'node:test'
import { consumeMediaGrant, mediaGrantStorageKey, prepareMediaGrant } from './dingTalkMediaGrant'

function transaction(): Storage {
  const values = new Map<string, string>()
  return {
    get length() { return values.size },
    key: (index: number) => Array.from(values.keys())[index] ?? null,
    clear: () => values.clear(),
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => values.set(key, value),
    removeItem: (key: string) => values.delete(key),
  }
}

const endpoint = 'https://login.dingtalk.com/oauth2/auth?state=state-a'

test('callback uses only the source that started OAuth and consumes its state once', () => {
  const storage = transaction()
  assert.equal(prepareMediaGrant(storage, 'source-a', 'state-a', endpoint), endpoint)
  const params = new URLSearchParams('state=state-a&authCode=issued&source_id=other')
  assert.deepEqual(consumeMediaGrant(storage, params), { id: 'source-a', state: 'state-a', code: 'issued' })
  assert.equal(consumeMediaGrant(storage, params), undefined)
})

test('invalid redirect, mismatched state and denied authorization cannot bind a source', () => {
  const storage = transaction()
  for (const url of [endpoint.replace('login.dingtalk.com', 'attacker.example'), endpoint.replace('state-a', 'state-b')]) {
    assert.throws(() => prepareMediaGrant(storage, 'source-a', 'state-a', url))
    assert.equal(storage.getItem(mediaGrantStorageKey), null)
  }
  for (const query of ['state=state-b&code=issued', 'state=state-a&error=denied&code=ignored', 'state=state-a']) {
    prepareMediaGrant(storage, 'source-a', 'state-a', endpoint)
    assert.equal(consumeMediaGrant(storage, new URLSearchParams(query)), undefined)
    assert.equal(storage.getItem(mediaGrantStorageKey), null)
  }
})
