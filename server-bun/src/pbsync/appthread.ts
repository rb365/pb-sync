// Threads that run the app's code: readers (readers.ts) and the writer
// (writer.ts). Functions cannot cross threads, so the app has a small module of
// its own that such a thread starts with (runThread in thread.ts).

export interface AppThreadInit {
  /** Which of the module's apps. */
  app: string;
  role: "reader" | "writer";
  dir: string;
  /** The writer. */
  groupCommit: number;
  timing: boolean;
  /** The writer: SQLite's wal_autocheckpoint, in pages; 0: another thread does it. */
  autoCheckpoint: number;
}

/** Where the app's module is, and the name it has there. */
export interface AppModule { url: string; app: string }

/** One thread, which is replaced when it ends. */
export class AppThread {
  worker!: Worker;
  ready = false;
  private stopped = false;
  private failures = 0;
  private onStopped: (() => void) | null = null;

  constructor(
    private what: string,
    private module: AppModule,
    private init: () => Omit<AppThreadInit, "app">,
    private on: { message(data: any): void; ready(): void; died(): void },
  ) {}

  /** Resolves when the thread has loaded the app and opened the database. */
  start(): Promise<void> {
    const worker = new Worker(this.module.url);
    this.worker = worker;
    return new Promise<void>((ok, fail) => {
      let error = "it has ended";
      worker.addEventListener("message", (e: MessageEvent) => {
        if (e.data === "ready") {
          this.ready = true;
          this.failures = 0;
          ok();
          this.on.ready();
        } else if (e.data === "stopped") this.onStopped?.();
        else this.on.message(e.data);
      });
      worker.addEventListener("error", (e) => {
        error = e.message;
        console.error(`pbsync: error in ${this.what}:`, e.message);
      });
      worker.addEventListener("close", () => {
        const first = !this.ready && this.failures === 0;
        this.ready = false;
        this.onStopped?.();
        fail(new Error(`${this.what} did not start: ${error}`));
        if (this.stopped) return;
        this.on.died();
        const wait = Math.min(5000, 50 * 2 ** this.failures++);
        if (!first) console.error(`pbsync: ${this.what} has ended, starting another`);
        setTimeout(() => {
          if (!this.stopped) this.start().catch(() => {});
        }, wait);
      });
      worker.postMessage({ ...this.init(), app: this.module.app } satisfies AppThreadInit);
    });
  }

  post(message: string) {
    this.worker.postMessage(message);
  }

  /** polite: a message on which the thread finishes what it is at, and says "stopped"; it gets 5 s for that. */
  async stop(polite?: string) {
    this.stopped = true;
    if (polite !== undefined && this.ready) {
      await new Promise<void>((ok) => {
        const timer = setTimeout(ok, 5000);
        this.onStopped = () => {
          clearTimeout(timer);
          ok();
        };
        this.post(polite);
      });
    }
    this.worker.terminate();
  }
}
