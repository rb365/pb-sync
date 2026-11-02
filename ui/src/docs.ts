import { useEffect, useState } from 'react'
import * as Y from 'yjs'
import { IndexeddbPersistence } from 'y-indexeddb'
import { WebsocketProvider } from 'y-websocket'

export type Channel = {
  id: string
  name: string
  kind: 'chat' | 'wiki'
  doc: string
  created: number
  private: boolean
}

export type ConnStatus = 'connecting' | 'connected' | 'disconnected'

export type Peer = {
  clientID: number
  name: string
  color: string
  self: boolean
  cursor?: { field: 'title' | 'body'; index: number }
}

const PALETTE = ['#2f6f4e', '#1d4e89', '#8a4b08', '#6b3fa0', '#0f6e6e', '#a33b4a', '#c24b2c']

export function colorFor(seed: string): string {
  let h = 0
  for (const c of seed) h = (h * 33 + c.charCodeAt(0)) >>> 0
  return PALETTE[h % PALETTE.length] ?? PALETTE[0]
}

function serverUrl(): string {
  return `${window.location.origin}/yjs`
}

export function useYRoom(room: string | null, token: string) {
  const [rev, setRev] = useState(0)
  const [doc, setDoc] = useState<Y.Doc | null>(null)
  const [provider, setProvider] = useState<WebsocketProvider | null>(null)
  const [status, setStatus] = useState<ConnStatus>('connecting')
  const [synced, setSynced] = useState(false)
  const [idbSynced, setIdbSynced] = useState(false)
  const [held, setHeld] = useState(false)
  const [closed, setClosed] = useState<string | null>(null)

  useEffect(() => {
    if (!room) {
      setDoc(null)
      setProvider(null)
      return
    }
    const ydoc = new Y.Doc()
    const idb = new IndexeddbPersistence(`sable:${room}`, ydoc)
    const ws = new WebsocketProvider(serverUrl(), room, ydoc, {
      disableBc: true,
      connect: true,
      params: token ? { token } : {},
      maxBackoffTime: 4000,
    })
    const bump = () => setRev((n) => n + 1)
    const onStatus = ({ status: next }: { status: ConnStatus }) => {
      setStatus(next)
      if (next === 'connected') setClosed(null)
    }
    const onSync = (state: boolean) => setSynced(state)
    const onClosed = (event: { code: number; reason: string }) => {
      setClosed(event.reason || `Closed (${event.code})`)
      setStatus('disconnected')
    }
    idb.on('synced', () => setIdbSynced(true))
    ws.on('status', onStatus)
    ws.on('sync', onSync)
    ws.on('closed', onClosed)
    ws.awareness.on('change', bump)
    ydoc.on('update', bump)
    setDoc(ydoc)
    setProvider(ws)
    setStatus('connecting')
    setSynced(false)
    setIdbSynced(false)
    setHeld(false)
    setClosed(null)
    bump()
    return () => {
      ws.awareness.off('change', bump)
      ydoc.off('update', bump)
      ws.destroy()
      idb.destroy()
      ydoc.destroy()
    }
  }, [room, token])

  const peers: Peer[] = []
  if (provider) {
    provider.awareness.getStates().forEach((state, clientID) => {
      if (!state?.user) return
      peers.push({
        clientID,
        name: state.user.name,
        color: state.user.color,
        self: clientID === provider.awareness.clientID,
        cursor: state.cursor ?? undefined,
      })
    })
  }

  return {
    rev,
    doc,
    provider,
    status,
    synced,
    idbSynced,
    held,
    closed,
    peers,
    drop() {
      provider?.disconnect()
      setHeld(true)
    },
    reconnect() {
      setHeld(false)
      setClosed(null)
      provider?.connect()
    },
  }
}

export function readChannels(doc: Y.Doc | null): Channel[] {
  if (!doc) return []
  const map = doc.getMap('channels')
  const out: Channel[] = []
  map.forEach((value, key) => {
    if (!value || typeof value !== 'object') return
    const row = value as Partial<Channel>
    if (row.kind !== 'chat' && row.kind !== 'wiki') return
    if (typeof row.doc !== 'string' || typeof row.name !== 'string') return
    out.push({
      id: typeof row.id === 'string' ? row.id : key,
      name: row.name,
      kind: row.kind,
      doc: row.doc,
      created: typeof row.created === 'number' ? row.created : 0,
      private: Boolean(row.private),
    })
  })
  out.sort((a, b) => a.created - b.created || a.name.localeCompare(b.name))
  return out
}

export function seedDirectory(doc: Y.Doc) {
  const map = doc.getMap('channels')
  if (map.size > 0) return
  doc.transact(() => {
    if (map.size > 0) return
    map.set('general', {
      id: 'general',
      name: 'General',
      kind: 'chat',
      doc: 'chat/general',
      created: 1,
      private: false,
    })
    map.set('welcome', {
      id: 'welcome',
      name: 'Field notes',
      kind: 'wiki',
      doc: 'wiki/welcome',
      created: 2,
      private: false,
    })
  })
}

export function addChannel(doc: Y.Doc, channel: Channel) {
  doc.getMap('channels').set(channel.id, channel)
}

const WELCOME = `This page is one Y.Text, shared by every browser that opens it.

Type. A second tab on this same page should show your letters as you go. Drop the socket with the button above, keep typing, then reconnect. The paragraph you wrote offline is still here, in IndexedDB, and it merges with whatever the other tab did in the meantime.

The chat next door is the same protocol with a Y.Array of messages instead of a string. Sable keeps every update in SQLite and folds the log into a single snapshot every 32 writes.`

export function seedWelcome(doc: Y.Doc) {
  const meta = doc.getMap('meta')
  const body = doc.getText('body')
  if (meta.get('seeded') || body.length > 0) return
  doc.transact(() => {
    if (meta.get('seeded') || body.length > 0) return
    const title = doc.getText('title')
    if (title.length === 0) title.insert(0, 'Field notes')
    body.insert(0, WELCOME)
    meta.set('seeded', true)
  })
}

export function slugRoom(kind: 'chat' | 'wiki', name: string): { id: string; doc: string } {
  const base = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-|-$/g, '')
    .slice(0, 32) || 'room'
  const id = `${base}-${crypto.randomUUID().slice(0, 8)}`
  return { id, doc: `${kind}/${id}` }
}
