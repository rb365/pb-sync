import { useEffect, useLayoutEffect, useRef, useState, type FormEvent } from "react";
import { time } from "./format";
import { useAuth, useMethod, usePresence, useQuery } from "./pbsync";

export function Conversation({ id }: { id: string }) {
  const { user } = useAuth();
  const { data, ready, error } = useQuery("conversation", { conversation: id });
  const setStatus = useMethod("conversations.setStatus");
  const conversation = data?.[0];

  // follow new messages
  const list = useRef<HTMLDivElement>(null);
  const newest = conversation?.messages[0]?.id;
  useLayoutEffect(() => {
    list.current?.scrollTo(0, list.current.scrollHeight);
  }, [newest]);

  if (error) return <section className="conversation empty">{error.message}</section>;
  if (!ready) return <section className="conversation empty">Loading…</section>;
  if (!conversation) return <section className="conversation empty">Conversation not found.</section>;
  const open = conversation.status === "open";
  return (
    <section className="conversation">
      <div className="top">
        <h2>{conversation.subject}</h2>
        <span className={"badge " + conversation.status}>{conversation.status}</span>
        <button
          disabled={setStatus.pending}
          onClick={() => setStatus({ conversation: id, status: open ? "closed" : "open" })}
        >
          {open ? "Close" : "Reopen"}
        </button>
        {setStatus.error && <span role="alert">{setStatus.error.message}</span>}
      </div>
      <div className="messages" ref={list}>
        {conversation.messages.toReversed().map((m) => (
          <article key={m.id} className={"message" + (m.internal ? " internal" : "") + (m.author?.id === user?.id ? " mine" : "")}>
            <small>
              {m.author?.name ?? "?"} · {time(m.created)}
              {m.internal && " · internal"}
            </small>
            <p>{m.text}</p>
          </article>
        ))}
      </div>
      <Composer id={id} />
    </section>
  );
}

function Composer({ id }: { id: string }) {
  const send = useMethod("messages.send");
  const { viewers, setTyping } = useViewers(id);
  const [text, setText] = useState("");
  const [internal, setInternal] = useState(false);

  async function submit(ev: FormEvent) {
    ev.preventDefault();
    if (!text.trim() || send.pending) return;
    setTyping(false);
    try {
      await send({ conversation: id, text: text.trim(), internal });
      setText(""); // the message is in the list already
    } catch {
      // shown through send.error; the text stays
    }
  }

  return (
    <>
      <div className="viewers">{viewers && "Also here: " + viewers}</div>
      <form className="composer" onSubmit={submit}>
        <input
          aria-label="Reply"
          placeholder="Write a reply…"
          autoFocus
          value={text}
          readOnly={send.pending}
          onChange={(ev) => {
            setText(ev.target.value);
            // Customers are in the room too and cannot see internal notes, so
            // typing one is not reported.
            setTyping(!internal);
          }}
        />
        <label>
          <input
            type="checkbox"
            checked={internal}
            onChange={(ev) => {
              setInternal(ev.target.checked);
              setTyping(false);
            }}
          />{" "}
          internal
        </label>
        <button className="primary" disabled={send.pending}>
          Send
        </button>
        <span className="pending" role="status">
          {send.pending ? "sending…" : send.error?.message}
        </span>
      </form>
    </>
  );
}

/** Joins the conversation's room: who else is here, and a "typing" that ends by itself. */
function useViewers(conversation: string) {
  const { user } = useAuth();
  const { members, set } = usePresence("conversation", { conversation }, { typing: false });
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);

  function setTyping(typing: boolean) {
    clearTimeout(timer.current);
    set({ typing }); // sends only changes
    if (typing) timer.current = setTimeout(() => set({ typing: false }), 2000);
  }

  // by user: someone can have several tabs open
  const others = new Map<string, { name: string; typing: boolean }>();
  for (const m of members) {
    if (m.user === user?.id) continue;
    others.set(m.user, { name: m.info.name, typing: m.state?.typing || !!others.get(m.user)?.typing });
  }
  const viewers = [...others.values()].map((o) => o.name + (o.typing ? " (typing…)" : "")).join(", ");
  return { viewers, setTyping };
}
