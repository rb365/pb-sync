import simpleDDP from 'simpleddp'

const ALPHABET = 'abcdefghijklmnopqrstuvwxyz0123456789'

let clock = 0

export function randomId(): string {
  const bytes = new Uint8Array(15)
  crypto.getRandomValues(bytes)
  let id = ''
  for (const byte of bytes) id += ALPHABET[byte % ALPHABET.length]
  return id
}

export function nextStamp(): string {
  let now = Date.now()
  if (now <= clock) now = clock + 1
  clock = now
  return new Date(now).toISOString()
}

export function endpoint(): string {
  const configured = import.meta.env.VITE_DDP_URL
  if (configured) return configured
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${proto}//${location.host}/websocket`
}

let client: simpleDDP | null = null

export function wire(): simpleDDP {
  if (!client) {
    client = new simpleDDP({
      endpoint: endpoint(),
      SocketConstructor: WebSocket,
      autoReconnect: true,
      reconnectInterval: 2000,
    })
  }
  return client
}

export function cutWire(): void {
  const socket = wire().ddpConnection.socket
  if (socket) socket.close()
}

export function reason(err: unknown): string {
  if (err && typeof err === 'object') {
    const record = err as { reason?: unknown; message?: unknown; error?: unknown }
    if (typeof record.reason === 'string' && record.reason) return record.reason
    if (typeof record.message === 'string' && record.message) return record.message
    if (record.error === 'duplicate') return 'That note is already on the wire.'
  }
  if (err instanceof Error && err.message) return err.message
  return 'The desk could not file that note.'
}
