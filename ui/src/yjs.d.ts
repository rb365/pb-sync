declare module 'y-websocket' {
  import type * as Y from 'yjs'

  type AwarenessUser = { name: string; color: string }
  type AwarenessCursor = { field: 'title' | 'body'; index: number }

  export class WebsocketProvider {
    constructor(
      serverUrl: string,
      room: string,
      doc: Y.Doc,
      opts?: {
        connect?: boolean
        params?: Record<string, string>
        disableBc?: boolean
        maxBackoffTime?: number
      },
    )
    awareness: {
      clientID: number
      setLocalState: (state: Record<string, unknown> | null) => void
      setLocalStateField: (field: string, value: unknown) => void
      getStates: () => Map<number, { user?: AwarenessUser; cursor?: AwarenessCursor | null } | null>
      on: (event: 'change' | 'update', cb: () => void) => void
      off: (event: 'change' | 'update', cb: () => void) => void
    }
    synced: boolean
    on(event: 'sync', cb: (state: boolean) => void): void
    on(event: 'status', cb: (event: { status: 'connecting' | 'connected' | 'disconnected' }) => void): void
    on(event: 'closed', cb: (event: { code: number; reason: string }) => void): void
    disconnect(): void
    connect(): void
    destroy(): void
  }
}

declare module 'y-indexeddb' {
  import type * as Y from 'yjs'
  export class IndexeddbPersistence {
    constructor(name: string, doc: Y.Doc)
    on(event: 'synced', cb: () => void): void
    destroy(): void
  }
}
