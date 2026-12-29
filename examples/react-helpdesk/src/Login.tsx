import type { FormEvent } from "react";
import { useAuth } from "./pbsync";

export function Login() {
  const { login, pending, error } = useAuth();

  function submit(ev: FormEvent<HTMLFormElement>) {
    ev.preventDefault();
    const form = new FormData(ev.currentTarget);
    login(String(form.get("email")), String(form.get("password"))); // a failure shows up in error
  }

  return (
    <form className="login" onSubmit={submit}>
      <strong>Log in as an agent</strong>
      <input name="email" aria-label="Email" defaultValue="agent0001@bench.test" autoComplete="username" />
      <input name="password" aria-label="Password" type="password" defaultValue="benchpass123" autoComplete="current-password" />
      <button className="primary" disabled={pending}>
        {pending ? "Logging in…" : "Log in"}
      </button>
      {error && <p role="alert">{error.message}</p>}
    </form>
  );
}
