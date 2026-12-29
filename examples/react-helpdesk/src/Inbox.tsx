import { memo, useMemo } from "react";
import type { QueryRow } from "pbsync";
import { time } from "./format";
import { useQuery, type Schema } from "./pbsync";

type Row = QueryRow<Schema, "inbox">;

interface Props {
  workspace: string;
  selected: string | null;
  onSelect: (id: string) => void;
}

const latest = (c: Row) => c.messages[0]?.created ?? "";

export function Inbox({ workspace, selected, onSelect }: Props) {
  const { data, ready, error } = useQuery("inbox", { workspace });
  // newest first; data itself is frozen, so sort a copy
  const rows = useMemo(() => [...(data ?? [])].sort((a, b) => latest(b).localeCompare(latest(a))), [data]);

  if (error) return <nav className="inbox empty">{error.message}</nav>;
  if (!ready) return <nav className="inbox empty">Loading…</nav>;
  return (
    <nav className="inbox" aria-label="Inbox">
      {rows.map((c) => (
        <Item key={c.id} conversation={c} selected={c.id === selected} onSelect={onSelect} />
      ))}
    </nav>
  );
}

// A row that has not changed is the same object as before, so memo skips it.
const Item = memo(function Item(props: { conversation: Row; selected: boolean; onSelect: (id: string) => void }) {
  const { conversation, selected, onSelect } = props;
  const last = conversation.messages[0];
  return (
    <button className="item" aria-current={selected} data-id={conversation.id} onClick={() => onSelect(conversation.id)}>
      <span className="subject">
        {conversation.subject} <small>{time(last?.created)}</small>
      </span>
      <span className="last">{last ? `${last.author?.name ?? "?"}: ${last.text}` : "no messages"}</span>
    </button>
  );
});
