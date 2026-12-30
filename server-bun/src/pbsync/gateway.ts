// The socket side: HTTP endpoints, WebSocket framing, login, heartbeat and the
// parsing of messages. With --workers it runs on several threads (workers.ts);
// it talks to the engine through a Hub only.
import type { Server, ServerWebSocket } from "bun";
import { EXPIRED, refused, type Accounts, type Login } from "./auth";
import { errMessage, type ClientMsg } from "./engine";
import { AppError } from "./errors";

/** The engine as a gateway sees it. */
export interface Hub {
  /** The loop's position; an older one is fine. */
  pos(): number;
  /** An authenticated connection, after its hello. */
  open(ws: Socket, login: Login): void;
  message(ws: Socket, m: ClientMsg, raw: string): void;
  renew(ws: Socket, login: Login): void;
  /** Ends a connection whose login has ended or was refused. */
  expel(ws: Socket, message: string): void;
  gone(ws: Socket): void;
}

export interface SocketData {
  state: "new" | "open" | "ended";
  since: number;
  /** ms; 0: does not expire. */
  exp: number;
  /** For the hub: the engine's connection, or its number. */
  conn: any;
}
export type Socket = ServerWebSocket<SocketData>;

export interface GatewayOptions {
  hostname: string;
  port: number;
  reusePort: boolean;
  build: string;
  /** Other browser origins that may connect (exact match); empty: any. */
  origins: string[];
  /** Files served at /: path -> content. */
  files: Record<string, { type: string; body: string }>;
  /** Seconds without a sign of life after which a connection is dropped. A client is pinged before that. */
  idleTimeout: number;
}

const MAX_BACKLOG = 16 << 20; // bytes queued for a client that does not read; then it is closed
/** The largest message a client may send, in bytes; a connection that sends more is closed. The hello names it, so that the client does not send one. */
const MAX_MESSAGE = 1 << 20;
const AUTH_TIMEOUT = 30_000;
const CORS = {
  "access-control-allow-origin": "*", "access-control-allow-methods": "GET, POST, OPTIONS", "access-control-allow-headers": "authorization, content-type",
};

export function startGateway(accounts: Accounts, hub: Hub, opts: GatewayOptions): Server<SocketData> {
  const waiting = new Set<Socket>(); // not authenticated yet

  const originAllowed = (req: Request) => {
    const origin = req.headers.get("origin");
    if (opts.origins.length === 0 || origin === null || opts.origins.includes(origin)) return true;
    try { // a page served by this server
      return new URL(origin).host.toLowerCase() === (req.headers.get("host") ?? "").toLowerCase();
    } catch {
      return false;
    }
  };

  const end = (ws: Socket, code: string, message: string) => {
    ws.data.state = "ended";
    ws.send(errMessage(code, message));
    ws.close();
  };

  const login = (token: unknown): Login | string => {
    try {
      return accounts.login(token, hub.pos());
    } catch (e) {
      if (e instanceof AppError) return e.message;
      console.error("pbsync: error in a login:", e);
      return "internal error";
    }
  };

  const receive = (ws: Socket, raw: string) => {
    const d = ws.data;
    if (d.state === "ended") return; // until the error has been sent and the socket is closed
    let m: ClientMsg | null;
    try {
      m = JSON.parse(raw);
    } catch {
      m = null;
    }
    const valid = typeof m === "object" && m !== null && !Array.isArray(m);
    if (d.state === "new") {
      waiting.delete(ws);
      if (!valid || m!.t !== "auth") return end(ws, "proto", "expected auth");
      const l = login(m!.token);
      if (typeof l === "string") return end(ws, "auth", l);
      d.state = "open";
      d.exp = l.exp;
      ws.send(`{"t":"hello","user":${JSON.stringify(l.user)},"build":${JSON.stringify(opts.build)},"max":${MAX_MESSAGE}}`);
      hub.open(ws, l);
      return;
    }
    if (!valid) {
      ws.send(errMessage("proto", "bad json"));
      return;
    }
    if (m!.t === "auth") {
      const l = login(m!.token);
      if (typeof l === "string") {
        d.state = "ended";
        hub.expel(ws, l);
      } else {
        d.exp = l.exp;
        hub.renew(ws, l);
      }
    } else if (d.exp && d.exp <= Date.now()) {
      d.state = "ended";
      hub.expel(ws, EXPIRED);
    } else {
      hub.message(ws, m!, raw);
    }
  };

  const http = async (req: Request, server: Server<SocketData>): Promise<Response | undefined> => {
    const { pathname } = new URL(req.url);
    if (pathname === "/sync") {
      if (!originAllowed(req)) return refused(403, "The origin is not allowed.");
      const data: SocketData = { state: "new", since: Date.now(), exp: 0, conn: null };
      return server.upgrade(req, { data }) ? undefined : refused(400, "Expected a WebSocket.");
    }
    if (pathname.startsWith("/api/")) {
      if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
      const m = /^\/api\/collections\/([^/]+)\/(auth-with-password|auth-refresh)$/.exec(pathname);
      let res: Response;
      if (pathname === "/api/health") res = Response.json({ message: "API is healthy.", code: 200, data: {} });
      else if (m && req.method === "POST") res = await accounts.handle(req, m[1]!, m[2]!);
      else res = refused(404, "The requested resource wasn't found.");
      for (const [k, v] of Object.entries(CORS)) res.headers.set(k, v);
      return res;
    }
    const file = Object.hasOwn(opts.files, pathname) ? opts.files[pathname] : undefined;
    if (!file || (req.method !== "GET" && req.method !== "HEAD")) return refused(404, "File not found.");
    return new Response(file.body, { headers: { "content-type": file.type, "cache-control": "no-cache" } });
  };

  const server = Bun.serve<SocketData>({
    hostname: opts.hostname,
    port: opts.port,
    reusePort: opts.reusePort,
    maxRequestBodySize: 1 << 20,
    fetch: http,
    error(e) {
      console.error("pbsync: error in an HTTP request:", e);
      return refused(500, "Something went wrong.");
    },
    websocket: {
      data: {} as SocketData,
      perMessageDeflate: false,
      maxPayloadLength: MAX_MESSAGE,
      idleTimeout: opts.idleTimeout,
      sendPings: true,
      backpressureLimit: MAX_BACKLOG,
      closeOnBackpressureLimit: true,
      open(ws) {
        waiting.add(ws);
      },
      message(ws, raw) {
        try {
          receive(ws, typeof raw === "string" ? raw : raw.toString());
        } catch (e) { // costs this connection only
          console.error("pbsync: error in a connection:", e);
          ws.terminate();
        }
      },
      close(ws) {
        waiting.delete(ws);
        if (ws.data.conn !== null) hub.gone(ws);
      },
    },
  });

  const timer = setInterval(() => {
    const before = Date.now() - AUTH_TIMEOUT;
    for (const ws of waiting) if (ws.data.since < before) end(ws, "proto", "expected auth");
  }, 5000);
  timer.unref();
  return server;
}
