import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { mutators } from "../../client/mutators.js";
import {
  ReplicacheLite,
  type ReadTx,
  type Status,
} from "../../client/replicache-lite.js";
import { idbStorage, memoryStorage } from "../../client/storage.js";

const NAMES = ["Ada", "Grace", "Lin", "Radia", "Barbara", "Edsger", "Margaret", "Alan"];

type Channel = { id: string; name: string; createdAt: number };
type Message = {
  id: string;
  channelID: string;
  author: string;
  body: string;
  createdAt: number;
};
type View = { channels: Channel[]; messages: Message[]; messageLimit: number };

const emptyView: View = { channels: [], messages: [], messageLimit: 120 };

function tabKey() {
  const key = "kindling-tab";
  let id = sessionStorage.getItem(key);
  if (!id) {
    id = crypto.randomUUID();
    sessionStorage.setItem(key, id);
  }
  return id;
}

function authorFor(tab: string) {
  const saved = sessionStorage.getItem("kindling-author");
  if (saved) return saved;
  let n = 0;
  for (const ch of tab) n = (n + ch.charCodeAt(0)) % NAMES.length;
  return NAMES[n] ?? "Ada";
}

function useKindling() {
  const tab = useMemo(() => tabKey(), []);
  const [rep, setRep] = useState<ReplicacheLite | null>(null);
  const [status, setStatus] = useState<Status>({
    state: "connecting",
    pending: 0,
    detail: "",
  });
  const [bootError, setBootError] = useState<string | null>(null);

  useEffect(() => {
    let dead = false;
    let client: ReplicacheLite | null = null;
    (async () => {
      let storage;
      try {
        const idb = idbStorage(`kindling-${tab}`);
        await idb.load();
        storage = idb;
      } catch {
        storage = memoryStorage();
      }
      try {
        client = await ReplicacheLite.open({
          name: tab,
          pushURL: "/replicache-push",
          pullURL: "/replicache-pull",
          pokeURL: "/replicache-poke",
          schemaVersion: "chat-v1",
          mutators,
          storage,
        });
      } catch (err) {
        if (!dead) {
          setBootError(err instanceof Error ? err.message : "Could not open the local store");
        }
        return;
      }
      if (dead) {
        client.close();
        return;
      }
      setRep(client);
    })();
    return () => {
      dead = true;
      client?.close();
    };
  }, [tab]);

  useEffect(() => {
    if (!rep) return;
    return rep.onStatus(setStatus);
  }, [rep]);

  return { rep, status, bootError, tab };
}

function useView(rep: ReplicacheLite | null) {
  const query = useCallback(async (tx: ReadTx): Promise<View> => {
    const channels = (await tx.scan("channel/")).map((row) => row.value as Channel);
    const messages = (await tx.scan("message/")).map((row) => row.value as Message);
    const control = (await tx.get("control/query")) as { messageLimit?: number } | undefined;
    channels.sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id));
    messages.sort(
      (a, b) => a.createdAt - b.createdAt || a.id.localeCompare(b.id),
    );
    return {
      channels,
      messages,
      messageLimit: control?.messageLimit ?? 120,
    };
  }, []);

  const [view, setView] = useState<View>(emptyView);
  useEffect(() => {
    if (!rep) return;
    return rep.subscribe(query, setView);
  }, [rep, query]);
  return view;
}

export default function App() {
  const { rep, status, bootError, tab } = useKindling();
  const view = useView(rep);
  const [author, setAuthor] = useState(() => authorFor(tab));
  const [channelID, setChannelID] = useState("general");
  const [draft, setDraft] = useState("");
  const [channelDraft, setChannelDraft] = useState("");
  const [held, setHeld] = useState(false);
  const scroller = useRef<HTMLDivElement>(null);
  const stick = useRef(true);

  useEffect(() => {
    sessionStorage.setItem("kindling-author", author);
  }, [author]);

  useEffect(() => {
    if (view.channels.length === 0) return;
    if (!view.channels.some((c) => c.id === channelID)) {
      setChannelID(view.channels[0]?.id ?? "general");
    }
  }, [view.channels, channelID]);

  const visible = useMemo(
    () => view.messages.filter((m) => m.channelID === channelID),
    [view.messages, channelID],
  );
  const channel = view.channels.find((c) => c.id === channelID);
  const pendingIDs = rep ? rep.pendingMessageIDs() : new Set<string>();

  useEffect(() => {
    const el = scroller.current;
    if (!el || !stick.current) return;
    el.scrollTop = el.scrollHeight;
  }, [visible, channelID]);

  async function send() {
    const body = draft.trim();
    const name = author.trim();
    if (!rep || !body || !name || !channelID) return;
    setDraft("");
    stick.current = true;
    await rep.mutate.createMessage({
      id: crypto.randomUUID(),
      channelID,
      author: name,
      body,
      createdAt: Date.now(),
    });
  }

  async function createChannel() {
    const name = channelDraft.trim();
    if (!rep || !name) return;
    const id = `c-${crypto.randomUUID().slice(0, 8)}`;
    setChannelDraft("");
    await rep.mutate.createChannel({ id, name, createdAt: Date.now() });
    setChannelID(id);
  }

  async function remove(id: string) {
    if (!rep) return;
    await rep.mutate.deleteMessage({ id });
  }

  async function toggleWindow() {
    if (!rep) return;
    const messageLimit = view.messageLimit === 0 ? 120 : 0;
    await rep.mutate.setWindow({ messageLimit });
  }

  function toggleHold() {
    if (!rep) return;
    const next = !held;
    setHeld(next);
    rep.setConnected(!next);
  }

  const windowLabel =
    view.messageLimit === 0
      ? "Showing full history"
      : `Showing the latest ${view.messageLimit} in each channel`;

  return (
    <div className="flex h-dvh flex-col bg-[var(--paper)] text-[var(--ink)]">
      <header className="flex items-center gap-3 border-b border-[var(--line)] px-4 py-3 md:px-6">
        <div className="flex min-w-0 items-baseline gap-3">
          <h1 className="display text-2xl leading-none tracking-tight">Kindling</h1>
          <p className="hidden truncate text-sm text-[#6d6258] sm:block">
            Lands on this screen first. The room catches up after.
          </p>
        </div>
        <div className="ml-auto flex items-center gap-2">
          <label className="sr-only" htmlFor="author">
            Your name
          </label>
          <input
            id="author"
            value={author}
            maxLength={80}
            onChange={(e) => setAuthor(e.target.value)}
            className="w-28 rounded-full border border-[var(--line)] bg-[var(--panel)] px-3 py-1.5 text-sm outline-none focus:border-[var(--ink)] md:w-36"
          />
          <StatusPill status={status} held={held} />
        </div>
      </header>

      {bootError ? (
        <ErrorState detail={bootError} />
      ) : (
        <div className="grid min-h-0 flex-1 grid-cols-1 grid-rows-[auto_minmax(0,1fr)] md:grid-cols-[240px_1fr] md:grid-rows-1">
          <aside className="flex items-center gap-2 overflow-x-auto border-b border-[var(--line)] bg-[#241c18] px-3 py-3 text-[#f6f0e6] md:flex-col md:items-stretch md:gap-1 md:overflow-y-auto md:border-r md:border-b-0 md:px-3 md:py-4">
            <div className="hidden px-2 pb-2 text-[11px] font-medium tracking-[0.16em] text-[#c8b8a6] uppercase md:block">
              Channels
            </div>
            {view.channels.map((c) => {
              const active = c.id === channelID;
              const count = view.messages.filter((m) => m.channelID === c.id).length;
              return (
                <button
                  key={c.id}
                  type="button"
                  onClick={() => setChannelID(c.id)}
                  className={`flex shrink-0 items-center justify-between gap-3 rounded-xl px-3 py-2 text-left text-sm ${
                    active ? "bg-[#3a2e28] text-white" : "text-[#f0e6da] hover:bg-[#322822]"
                  }`}
                >
                  <span className="truncate">
                    <span className="text-[#e4572e]">#</span> {c.name}
                  </span>
                  <span className="text-xs text-[#b5a394]">{count}</span>
                </button>
              );
            })}
            <form
              className="mt-1 flex shrink-0 gap-1 md:mt-3"
              onSubmit={(e) => {
                e.preventDefault();
                void createChannel();
              }}
            >
              <label className="sr-only" htmlFor="new-channel">
                New channel name
              </label>
              <input
                id="new-channel"
                value={channelDraft}
                maxLength={80}
                placeholder="New channel"
                onChange={(e) => setChannelDraft(e.target.value)}
                className="w-36 rounded-xl border border-[#4a3d36] bg-[#1b1512] px-3 py-2 text-sm text-[#f6f0e6] outline-none placeholder:text-[#8d7d70] md:w-auto md:flex-1"
              />
              <button
                type="submit"
                className="rounded-xl bg-[#e4572e] px-3 py-2 text-sm font-medium text-white disabled:opacity-40"
                disabled={!channelDraft.trim() || !rep}
              >
                Add
              </button>
            </form>
          </aside>

          <section className="flex min-h-0 flex-col">
            <div className="flex items-center gap-3 border-b border-[var(--line)] px-4 py-3 md:px-6">
              <div className="min-w-0">
                <h2 className="display truncate text-xl">
                  {channel ? `# ${channel.name}` : "Syncing the room"}
                </h2>
                <p className="text-xs text-[#6d6258]">{windowLabel}</p>
              </div>
              <div className="ml-auto flex shrink-0 gap-2">
                <button
                  type="button"
                  onClick={() => void toggleWindow()}
                  disabled={!rep}
                  className="rounded-full border border-[var(--line)] bg-[var(--panel)] px-3 py-1.5 text-xs font-medium hover:border-[var(--ink)] disabled:opacity-40"
                >
                  {view.messageLimit === 0 ? "Latest 120" : "Full history"}
                </button>
                <button
                  type="button"
                  onClick={toggleHold}
                  disabled={!rep}
                  className="rounded-full border border-[var(--line)] bg-[var(--panel)] px-3 py-1.5 text-xs font-medium hover:border-[var(--ink)] disabled:opacity-40"
                >
                  {held ? "Reconnect" : "Go offline"}
                </button>
              </div>
            </div>

            {(status.state === "offline" || held) && (
              <div className="border-b border-[#efd3b4] bg-[#fff1e4] px-4 py-2 text-sm text-[#6a3b12] md:px-6">
                {held
                  ? "This tab is paused. Sends stay here and sync when you reconnect."
                  : "The server is unreachable. What you send stays on this device and syncs when it returns."}
                {status.pending > 0 ? ` ${status.pending} waiting.` : ""}
              </div>
            )}

            <div
              ref={scroller}
              onScroll={(e) => {
                const el = e.currentTarget;
                stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 80;
              }}
              className="scroll-thin min-h-0 flex-1 overflow-y-auto px-4 py-4 md:px-6"
            >
              {!rep && !bootError ? (
                <Skeleton />
              ) : visible.length === 0 ? (
                <Empty channel={channel?.name ?? "this channel"} />
              ) : (
                <MessageList
                  messages={visible}
                  author={author.trim()}
                  pendingIDs={pendingIDs}
                  onDelete={(id) => void remove(id)}
                />
              )}
            </div>

            <form
              className="border-t border-[var(--line)] bg-[var(--panel)] px-4 py-3 md:px-6"
              onSubmit={(e) => {
                e.preventDefault();
                void send();
              }}
            >
              <label className="sr-only" htmlFor="composer">
                Message
              </label>
              <div className="flex items-end gap-2">
                <textarea
                  id="composer"
                  rows={1}
                  value={draft}
                  maxLength={4000}
                  placeholder={author.trim() ? `Message ${channel?.name ?? "the room"}` : "Set your name first"}
                  disabled={!rep || !author.trim()}
                  onChange={(e) => setDraft(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !e.shiftKey) {
                      e.preventDefault();
                      void send();
                    }
                  }}
                  className="max-h-32 min-h-11 flex-1 resize-none rounded-2xl border border-[var(--line)] bg-white px-4 py-3 text-[15px] outline-none focus:border-[var(--ink)] disabled:opacity-50"
                />
                <button
                  type="submit"
                  disabled={!rep || !draft.trim() || !author.trim()}
                  className="h-11 rounded-2xl bg-[var(--ink)] px-4 text-sm font-medium text-[#f6f0e6] disabled:opacity-40"
                >
                  Send
                </button>
              </div>
              <p className="mt-2 text-[11px] tracking-wide text-[#8a7b6c]">
                Push, pull, and poke · row versions on PocketBase · Enter sends
              </p>
            </form>
          </section>
        </div>
      )}
    </div>
  );
}

function StatusPill({ status, held }: { status: Status; held: boolean }) {
  const offline = held || status.state === "offline";
  const connecting = !offline && status.state === "connecting";
  const label = held ? "Paused" : connecting ? "Connecting" : offline ? "Offline" : "Live";
  const dot = offline ? "bg-[#e4572e]" : connecting ? "bg-[#d4a017]" : "bg-[#3d9a68]";
  return (
    <span
      role="status"
      className="inline-flex items-center gap-2 rounded-full border border-[var(--line)] bg-[var(--panel)] px-3 py-1.5 text-xs font-medium"
    >
      <span className={`h-2 w-2 rounded-full ${dot}`} />
      {label}
    </span>
  );
}

function MessageList({
  messages,
  author,
  pendingIDs,
  onDelete,
}: {
  messages: Message[];
  author: string;
  pendingIDs: Set<string>;
  onDelete: (id: string) => void;
}) {
  let lastDay = "";
  return (
    <ol className="mx-auto flex max-w-2xl flex-col gap-3">
      {messages.map((m) => {
        const day = dayLabel(m.createdAt);
        const showDay = day !== lastDay;
        lastDay = day;
        const mine = m.author === author;
        return (
          <li key={m.id} className="contents">
            {showDay && (
              <div className="mx-auto my-1 rounded-full bg-[#efe4d4] px-3 py-1 text-[11px] tracking-wide text-[#6d6258]">
                {day}
              </div>
            )}
            <article className={`group flex ${mine ? "justify-end" : "justify-start"}`}>
              <div
                className={`max-w-[85%] rounded-2xl px-3.5 py-2.5 ${
                  mine
                    ? "rounded-br-md bg-[#241c18] text-[#f6f0e6]"
                    : "rounded-bl-md border border-[var(--line)] bg-white"
                }`}
              >
                <div className="mb-1 flex items-baseline gap-2">
                  <span className={`text-xs font-semibold ${mine ? "text-[#f0b8a4]" : "text-[#e4572e]"}`}>
                    {m.author}
                  </span>
                  <time className={`text-[11px] ${mine ? "text-[#c8b8a6]" : "text-[#8a7b6c]"}`} dateTime={new Date(m.createdAt).toISOString()}>
                    {timeLabel(m.createdAt)}
                  </time>
                  {pendingIDs.has(m.id) && (
                    <span className={`text-[11px] ${mine ? "text-[#c8b8a6]" : "text-[#8a7b6c]"}`}>sending</span>
                  )}
                </div>
                <p className="text-[15px] leading-snug whitespace-pre-wrap">{m.body}</p>
                {mine && (
                  <button
                    type="button"
                    onClick={() => onDelete(m.id)}
                    className={`mt-1 text-[11px] underline-offset-2 hover:underline ${mine ? "text-[#c8b8a6]" : "text-[#8a7b6c]"}`}
                  >
                    Delete
                  </button>
                )}
              </div>
            </article>
          </li>
        );
      })}
    </ol>
  );
}

function Empty({ channel }: { channel: string }) {
  return (
    <div className="mx-auto mt-16 max-w-sm text-center">
      <p className="display text-3xl">Quiet in #{channel}.</p>
      <p className="mt-3 text-sm leading-relaxed text-[#6d6258]">
        The first line shows up on this screen before the server answers. Open another tab to watch it arrive.
      </p>
    </div>
  );
}

function Skeleton() {
  return (
    <div className="mx-auto flex max-w-2xl flex-col gap-3" aria-hidden="true">
      <div className="h-14 w-2/3 animate-pulse rounded-2xl bg-[#efe4d4]" />
      <div className="ml-auto h-14 w-1/2 animate-pulse rounded-2xl bg-[#e7d9c6]" />
      <div className="h-20 w-3/4 animate-pulse rounded-2xl bg-[#efe4d4]" />
      <p className="sr-only">Connecting</p>
    </div>
  );
}

function ErrorState({ detail }: { detail: string }) {
  return (
    <div className="mx-auto mt-24 max-w-md px-6 text-center">
      <h2 className="display text-3xl">The local store didn’t open.</h2>
      <p className="mt-3 text-sm text-[#6d6258]">{detail}</p>
      <p className="mt-2 text-sm text-[#6d6258]">Reload the tab. If this is a private window, storage may be blocked.</p>
    </div>
  );
}

function dayLabel(ms: number) {
  const d = new Date(ms);
  const today = new Date();
  if (d.toDateString() === today.toDateString()) return "Today";
  const yday = new Date();
  yday.setDate(today.getDate() - 1);
  if (d.toDateString() === yday.toDateString()) return "Yesterday";
  return d.toLocaleDateString([], { month: "short", day: "numeric" });
}

function timeLabel(ms: number) {
  return new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
}
