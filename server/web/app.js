import { connect } from "./pbsync.js";

const params = new URLSearchParams(location.search);
const WORKSPACE = params.get("ws") || "ws0000000000001";
const $ = (id) => document.getElementById(id);

function el(tag, attrs = {}, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  for (const c of children) if (c != null) e.append(c);
  return e;
}

const time = (s) => (s ? new Date(s.replace(" ", "T")).toLocaleTimeString() : "");

let client = null;
let me = null;
let selected = null;
let stopConv = null;
let inbox = [];

async function login(email, password) {
  const res = await fetch("/api/collections/users/auth-with-password", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ identity: email, password }),
  });
  const body = await res.json();
  if (!res.ok) throw new Error(body.message || "login failed");
  return body;
}

function start(auth) {
  sessionStorage.setItem("pbsync.auth", JSON.stringify(auth));
  me = auth.record;
  $("login").hidden = true;
  $("app").hidden = false;
  $("logout").hidden = false;
  $("me").textContent = me.name;
  const url = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/sync`;
  client = connect({
    url,
    token: auth.token,
    onStatus: (status, info) => {
      $("dot").className = "dot " + status;
      $("statusText").textContent = status === "open" ? "live" : status;
      if (info.buildChanged) location.reload(); // the server was rebuilt
      if (status === "error") logout();
    },
  });
  client.subscribe("inbox", { workspace: WORKSPACE }, ({ data, error }) => {
    if (error) {
      $("inbox").replaceChildren(el("div", { class: "empty" }, error.message));
      return;
    }
    inbox = data || [];
    renderInbox();
  });
}

function latest(c) {
  return c.messages[0] || null;
}

function renderInbox() {
  const rows = [...inbox].sort((a, b) => ((latest(b)?.created || "") > (latest(a)?.created || "") ? 1 : -1));
  $("inbox").replaceChildren(
    ...rows.map((c) => {
      const m = latest(c);
      return el("div", { class: "item" + (c.id === selected ? " sel" : ""), "data-id": c.id, onclick: () => select(c.id) },
        el("div", { class: "subj" }, el("span", {}, c.subject), el("span", { class: "meta" }, time(m?.created))),
        el("div", { class: "last" }, m ? `${m.author?.name ?? "?"}: ${m.text}` : "no messages"));
    }),
  );
}

function select(id) {
  selected = id;
  renderInbox();
  if (stopConv) stopConv();
  const pane = $("conv");
  pane.replaceChildren(el("div", { class: "empty" }, "Loading…"));
  let sending = false;
  const input = el("input", { type: "text", placeholder: "Write a reply…", id: "text" });
  const internal = el("input", { type: "checkbox", id: "internal" });
  const pending = el("span", { class: "pending", id: "pending" });
  const sendBtn = el("button", { class: "primary", id: "send" }, "Send");
  const statusBtn = el("button", { id: "toggle" });
  const title = el("h2");
  const badge = el("span", { class: "badge" });
  const viewers = el("div", { class: "viewers", id: "viewers" });
  const list = el("div", { id: "messages" });
  const form = el("form", { class: "send" }, input, el("label", {}, internal, " internal"), sendBtn, pending);
  const room = client.presence("conversation", { conversation: id }, { typing: false }, (members) => {
    const others = new Map(); // by user: someone can have several tabs open
    for (const m of members.values()) {
      if (m.user === me.id) continue;
      others.set(m.user, { name: m.info.name, typing: m.state?.typing || others.get(m.user)?.typing });
    }
    const names = [...others.values()].map((o) => o.name + (o.typing ? " (typing…)" : ""));
    viewers.textContent = names.length ? "Also here: " + names.join(", ") : "";
  });
  let typing = false;
  let typingTimer = null;
  const setTyping = (on) => {
    clearTimeout(typingTimer);
    if (on) typingTimer = setTimeout(() => setTyping(false), 2000);
    if (on !== typing) room.set({ typing: (typing = on) });
  };
  // Customers are in the room too and cannot see internal notes, so typing
  // one is not reported.
  input.addEventListener("input", () => setTyping(!internal.checked));
  internal.addEventListener("change", () => internal.checked && setTyping(false));
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const text = input.value.trim();
    if (!text || sending) return;
    setTyping(false);
    sending = true;
    sendBtn.disabled = true;
    pending.textContent = "sending…";
    try {
      await client.call("messages.send", { conversation: id, text, internal: internal.checked });
      input.value = "";
      pending.textContent = "";
    } catch (e) {
      pending.textContent = e.message;
    } finally {
      sending = false;
      sendBtn.disabled = false;
    }
  });
  let conv = null;
  statusBtn.addEventListener("click", async () => {
    if (!conv) return;
    statusBtn.disabled = true;
    statusBtn.textContent = "…";
    try {
      await client.call("conversations.setStatus", { conversation: id, status: conv.status === "open" ? "closed" : "open" });
    } catch (e) {
      pending.textContent = e.message;
    }
    statusBtn.disabled = false;
    render();
  });
  const render = () => {
    if (!conv) return;
    title.textContent = conv.subject;
    badge.textContent = conv.status;
    badge.className = "badge " + conv.status;
    if (!statusBtn.disabled) statusBtn.textContent = conv.status === "open" ? "Close" : "Reopen";
    const atBottom = list.scrollHeight - list.scrollTop - list.clientHeight < 40;
    list.replaceChildren(
      ...[...conv.messages].reverse().map((m) =>
        el("div", { class: "msg" + (m.internal ? " internal" : "") + (m.author?.id === me.id ? " mine" : "") },
          el("div", { class: "meta" }, `${m.author?.name ?? "?"} · ${time(m.created)}${m.internal ? " · internal" : ""}`),
          el("div", {}, m.text))),
    );
    if (atBottom) list.scrollTop = list.scrollHeight;
  };
  const unsubscribe = client.subscribe("conversation", { conversation: id }, ({ data, error }) => {
    if (error) {
      pane.replaceChildren(el("div", { class: "empty" }, error.message));
      return;
    }
    const first = !conv;
    conv = data && data[0];
    if (!conv) {
      pane.replaceChildren(el("div", { class: "empty" }, "Conversation not found."));
      return;
    }
    if (first) {
      pane.replaceChildren(el("div", { class: "top" }, title, badge, statusBtn), viewers, list, form);
      input.focus();
    }
    render();
    if (first) list.scrollTop = list.scrollHeight;
  });
  stopConv = () => {
    clearTimeout(typingTimer);
    room.leave();
    unsubscribe();
  };
}

function logout() {
  sessionStorage.removeItem("pbsync.auth");
  location.reload();
}

$("logout").addEventListener("click", () => {
  client?.close();
  logout();
});

$("login").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  $("loginErr").textContent = "";
  try {
    start(await login($("email").value, $("password").value));
  } catch (e) {
    $("loginErr").textContent = e.message;
  }
});

const saved = sessionStorage.getItem("pbsync.auth");
if (saved) start(JSON.parse(saved));
