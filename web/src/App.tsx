import { Account, Group } from "jazz-tools";
import { JazzReactProvider, useAccount, useCoState, useJazzContextValue, useSyncConnectionStatus } from "jazz-tools/react";
import { useEffect, useRef, useState } from "react";
import { Workspace } from "./schema.mjs";

const STORAGE_KEY = "wharf-workspace";

type Who = "ada" | "basil";

function readWho(): Who | null {
  const value = new URLSearchParams(window.location.search).get("as");
  if (value === "ada" || value === "basil") return value;
  return null;
}

function readWorkspaceId(): string | null {
  const hash = window.location.hash.match(/^#w\/([^/?#]+)/);
  if (hash?.[1]) return decodeURIComponent(hash[1]);
  return localStorage.getItem(STORAGE_KEY);
}

function publishWorkspace(id: string) {
  localStorage.setItem(STORAGE_KEY, id);
  const url = `${window.location.pathname}${window.location.search}#w/${encodeURIComponent(id)}`;
  window.history.replaceState(null, "", url);
}

function displayName(who: Who) {
  return who === "ada" ? "Ada" : "Basil";
}

export function App() {
  const who = readWho();
  if (!who) return <Landing />;
  const peer = `ws://${window.location.host}/sync` as `ws://${string}`;
  return (
    <JazzReactProvider
      sync={{ peer }}
      storage="indexedDB"
      authSecretStorageKey={`wharf-${who}`}
      defaultProfileName={displayName(who)}
      fallback={<p className="boot">Opening the log as {displayName(who)}…</p>}
    >
      <Harbor who={who} />
    </JazzReactProvider>
  );
}

function Landing() {
  return (
    <main className="landing">
      <section className="card">
        <p className="mark">Harbor log</p>
        <h1>Wharf</h1>
        <p className="lede">
          Two watches, one channel. Messages live in Jazz CoMaps on a public writer group,
          and this PocketBase process is only the sync peer: it stores the signed logs and
          does not read them.
        </p>
        <div className="actions">
          <a href="?as=ada">Open as Ada</a>
          <a className="alt" href="?as=basil">Open as Basil</a>
        </div>
        <p className="quiet">
          Use two tabs. The first watch starts the harbor; the second finds it through
          this browser and then syncs through the server. Hold the socket to write offline,
          then resume and let the line catch up.
        </p>
      </section>
    </main>
  );
}

function Harbor({ who }: { who: Who }) {
  const me = useAccount(Account, { resolve: { profile: true } });
  const [workspaceId, setWorkspaceId] = useState<string | null>(() => readWorkspaceId());
  const [starting, setStarting] = useState(false);
  const [startError, setStartError] = useState("");

  useEffect(() => {
    const onStorage = (event: StorageEvent) => {
      if (event.key === STORAGE_KEY && event.newValue) setWorkspaceId(event.newValue);
    };
    window.addEventListener("storage", onStorage);
    return () => window.removeEventListener("storage", onStorage);
  }, []);

  if (!me.$isLoaded) {
    const state = me.$jazz.loadingState;
    return <p className="boot">{state === "loading" ? `Signing the log as ${displayName(who)}…` : `Account ${state}.`}</p>;
  }

  async function startHarbor() {
    setStarting(true);
    setStartError("");
    try {
      const group = Group.create({ owner: me });
      group.makePublic("writer");
      const workspace = Workspace.create(
        {
          name: "Wharf",
          channels: [{ name: "general", messages: [] }],
        },
        { owner: group },
      );
      await workspace.$jazz.waitForSync({ timeout: 20000 });
      publishWorkspace(workspace.$jazz.id);
      setWorkspaceId(workspace.$jazz.id);
    } catch (err) {
      setStartError(err instanceof Error ? err.message : "Could not start the harbor");
    } finally {
      setStarting(false);
    }
  }

  if (!workspaceId) {
    return (
      <main className="landing">
        <section className="card">
          <p className="mark">{displayName(who)}</p>
          <h1>Start the harbor</h1>
          <p className="lede">
            This creates a public writer group, a workspace, and a general channel.
            The other tab picks it up from this browser, then both sync through the server.
          </p>
          <div className="actions">
            <button type="button" onClick={startHarbor} disabled={starting}>
              {starting ? "Starting…" : "Start harbor"}
            </button>
          </div>
          {startError ? <p className="error">{startError}</p> : null}
        </section>
      </main>
    );
  }

  return <Log who={who} me={me} workspaceId={workspaceId} />;
}

function Log({
  who,
  me,
  workspaceId,
}: {
  who: Who;
  me: ReturnType<typeof useAccount<typeof Account>>;
  workspaceId: string;
}) {
  const workspace = useCoState(Workspace, workspaceId, {
    resolve: { channels: { $each: { messages: { $each: true } } } },
  });
  const connected = useSyncConnectionStatus();
  const ctx = useJazzContextValue();
  const holdRef = useRef(false);
  const [holding, setHolding] = useState(false);
  const [channelId, setChannelId] = useState<string | null>(null);
  const [draftChannel, setDraftChannel] = useState("");
  const [draft, setDraft] = useState("");

  useEffect(() => {
    return ctx.addConnectionListener((isUp) => {
      if (isUp && holdRef.current) dropSockets(ctx);
    });
  }, [ctx]);

  if (!workspace.$isLoaded) {
    const state = workspace.$jazz.loadingState;
    return (
      <p className="boot">
        {state === "loading" ? "Loading the harbor…" : `Harbor ${state}. Start it again from the other tab, or clear this browser’s Wharf storage.`}
      </p>
    );
  }

  const channels = [];
  for (let i = 0; i < workspace.channels.length; i++) {
    const channel = workspace.channels[i];
    if (channel?.$isLoaded) channels.push(channel);
  }
  const selected = channels.find((channel) => channel.$jazz.id === channelId) ?? channels[0] ?? null;

  function addChannel() {
    const name = draftChannel.trim();
    if (!name || !workspace.$isLoaded) return;
    workspace.channels.$jazz.push({ name, messages: [] });
    setDraftChannel("");
  }

  function send() {
    const body = draft.trim();
    if (!body || !selected?.$isLoaded || !me.$isLoaded) return;
    const authorName = me.profile?.$isLoaded && me.profile.name ? me.profile.name : displayName(who);
    selected.messages.$jazz.push({
      body,
      authorName,
      authorId: me.$jazz.id,
      createdAt: Date.now(),
    });
    setDraft("");
  }

  return (
    <main className="chat">
      <header className="topbar">
        <div className="who">
          <strong>Wharf</strong>
          <span>{displayName(who)} · {workspace.$jazz.id.slice(0, 18)}</span>
        </div>
        <div className="controls">
          <span className={holding ? "pill held" : connected ? "pill on" : "pill"}>
            {holding ? "Holding offline" : connected ? "Live" : "Reconnecting"}
          </span>
          <button
            type="button"
            className="ghost"
            onClick={() => {
              holdRef.current = false;
              setHolding(false);
            }}
            disabled={!holding}
          >
            Resume
          </button>
          <button
            type="button"
            className="danger"
            onClick={() => {
              holdRef.current = true;
              setHolding(true);
              dropSockets(ctx);
            }}
          >
            Hold offline
          </button>
        </div>
      </header>
      <div className="layout">
        <aside className="channels">
          <h2>Channels</h2>
          <ul>
            {channels.map((channel) => (
              <li key={channel.$jazz.id}>
                <button
                  type="button"
                  className={selected?.$jazz.id === channel.$jazz.id ? "active" : ""}
                  onClick={() => setChannelId(channel.$jazz.id)}
                >
                  {channel.name}
                </button>
              </li>
            ))}
          </ul>
          <form
            className="add"
            onSubmit={(event) => {
              event.preventDefault();
              addChannel();
            }}
          >
            <input
              aria-label="New channel"
              value={draftChannel}
              placeholder="New channel"
              onChange={(event) => setDraftChannel(event.target.value)}
            />
            <button type="submit" className="ghost">Add</button>
          </form>
        </aside>
        <section className="thread">
          <header>
            <h2>{selected?.name ?? "No channel"}</h2>
            {holding ? (
              <p className="quiet">
                The socket is being closed as Jazz tries to reconnect. Lines you post stay on this watch and sync after Resume.
              </p>
            ) : null}
          </header>
          <ul className="log">
            {selected ? (
              Array.from({ length: selected.messages.length }, (_, index) => selected.messages[index])
                .filter((message) => message?.$isLoaded)
                .map((message) => (
                  <li key={message.$jazz.id}>
                    <time dateTime={new Date(message.createdAt).toISOString()}>
                      {new Date(message.createdAt).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}
                    </time>
                    <div>
                      <div className="author">{message.authorName}</div>
                      <p>{message.body}</p>
                    </div>
                  </li>
                ))
            ) : (
              <li><p>The channel list is still arriving.</p></li>
            )}
            {selected && selected.messages.length === 0 ? (
              <li><p>The channel is quiet. The first line is yours.</p></li>
            ) : null}
          </ul>
          <form
            className="composer"
            onSubmit={(event) => {
              event.preventDefault();
              send();
            }}
          >
            <input
              aria-label="Message"
              value={draft}
              placeholder="Write a line"
              onChange={(event) => setDraft(event.target.value)}
            />
            <button type="submit" disabled={!draft.trim() || !selected}>Post</button>
          </form>
        </section>
      </div>
    </main>
  );
}

function dropSockets(ctx: { node: { syncManager: { peers: Record<string, { gracefulShutdown?: () => void }> } } }) {
  for (const peer of Object.values(ctx.node.syncManager.peers)) {
    peer.gracefulShutdown?.();
  }
}
