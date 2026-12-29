import { useEffect, useState } from "react";
import { Conversation } from "./Conversation";
import { Inbox } from "./Inbox";
import { Login } from "./Login";
import { useAuth, useStatus } from "./pbsync";

const WORKSPACE = "ws0000000000001";

export function App() {
  const { user, logout } = useAuth();
  const { status, buildChanged } = useStatus();
  const [selected, setSelected] = useState<string | null>(null);

  useEffect(() => {
    if (buildChanged) location.reload(); // the server was rebuilt
  }, [buildChanged]);

  if (!user) return <Login />;
  return (
    <>
      <header>
        <h1>pbsync helpdesk</h1>
        <span>{user.name}</span>
        <span className="status">
          <span className={"dot " + status} /> {status === "open" ? "live" : status}
        </span>
        <button onClick={logout}>Log out</button>
      </header>
      <main>
        <Inbox workspace={WORKSPACE} selected={selected} onSelect={setSelected} />
        {selected ? (
          <Conversation key={selected} id={selected} />
        ) : (
          <section className="conversation empty">Select a conversation.</section>
        )}
      </main>
    </>
  );
}
