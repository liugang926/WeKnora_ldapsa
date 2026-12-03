// The transaction stays in the authorization window and is consumed exactly once.
export const mediaCallbackPath = '/dingtalk/media-callback'
export const mediaGrantStorageKey = 'weknora_dingtalk_media_grant'

export function prepareMediaGrant(storage: Storage, id: string, state: string, authorizationURL: string) {
  const target = new URL(authorizationURL)
  if (target.origin !== 'https://login.dingtalk.com' || target.pathname !== '/oauth2/auth' ||
      target.username || target.password || !state || !id ||
      target.searchParams.get('state') !== state) {
    throw new Error('Invalid DingTalk authorization response')
  }
  storage.setItem(mediaGrantStorageKey, JSON.stringify({ id, state }))
  return target.href
}

export function consumeMediaGrant(storage: Storage, query: URLSearchParams) {
  const raw = storage.getItem(mediaGrantStorageKey)
  storage.removeItem(mediaGrantStorageKey)
  if (!raw) return
  const { id, state } = JSON.parse(raw)
  const code = query.get('authCode') || query.get('code')
  if (typeof id !== 'string' || !id || typeof state !== 'string' || !state ||
      state !== query.get('state') || !code || query.has('error')) return
  return { id, state, code }
}
