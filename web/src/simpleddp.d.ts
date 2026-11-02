declare module 'simpleddp' {
  interface ChangeHandle {
    stop(): void
  }

  interface Subscription {
    ready(): Promise<void>
    stop(): Promise<void>
    isReady(): boolean
    isOn(): boolean
  }

  interface DeskDoc {
    id: string
    [key: string]: unknown
  }

  interface Collection {
    fetch(): DeskDoc[]
    onChange(cb: (event: unknown) => void): ChangeHandle
  }

  interface EventHandle {
    stop(): void
  }

  export interface ReadyMessage {
    msg?: string
    subs?: string[]
  }

  export default class SimpleDDP {
    connected: boolean
    constructor(opts: {
      endpoint: string
      SocketConstructor: typeof WebSocket
      autoConnect?: boolean
      autoReconnect?: boolean
      reconnectInterval?: number
      clearDataOnReconnection?: boolean
      maxTimeout?: number
    })
    connect(): Promise<void>
    disconnect(): Promise<void>
    on(event: string, cb: (message: ReadyMessage) => void): EventHandle
    subscribe(name: string, ...args: unknown[]): Subscription
    call(method: string, ...args: unknown[]): Promise<unknown>
    collection(name: string): Collection
    ddpConnection: { socket: { close(): void } | null }
  }
}
