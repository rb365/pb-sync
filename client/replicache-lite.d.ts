export interface ReadTx {
  get(key: string): Promise<any>;
  has(key: string): Promise<boolean>;
  scan(prefix: string): Promise<{ key: string; value: any }[]>;
}

export interface WriteTx extends ReadTx {
  set(key: string, value: any): Promise<void>;
  del(key: string): Promise<void>;
}

export interface Status {
  state: "connecting" | "online" | "offline";
  pending: number;
  detail: string;
}

export interface ReplicacheLiteOptions {
  pushURL: string;
  pullURL: string;
  pokeURL: string;
  mutators: Record<string, (tx: WriteTx, args: any) => Promise<void>>;
  schemaVersion?: string;
  name?: string;
  profileID?: string;
  storage?: {
    load(): Promise<any>;
    save(state: any): Promise<void>;
  };
  getAuth?: () => string | undefined;
  pushDelay?: number;
  pullInterval?: number;
  retryBaseMs?: number;
  retryMaxMs?: number;
}

export class ReplicacheLite {
  clientID: string;
  ready: Promise<void>;
  readonly mutate: Record<string, (args: any) => Promise<void>>;
  static open(options: ReplicacheLiteOptions): Promise<ReplicacheLite>;
  subscribe<T>(
    query: (tx: ReadTx) => Promise<T>,
    onData: (value: T) => void,
    onError?: (err: unknown) => void,
  ): () => void;
  query<T>(fn: (tx: ReadTx) => Promise<T>): Promise<T>;
  onStatus(fn: (status: Status) => void): () => void;
  holdSync(hold: boolean): void;
  pendingCount(): number;
  pendingMessageIDs(): Set<string>;
  setConnected(online: boolean): void;
  close(): void;
}
