import { createWebSocketPeer } from "cojson-transport-ws";
import { WasmCrypto } from "cojson/crypto/WasmCrypto";
import { Account, Group } from "jazz-tools";
import WebSocket from "ws";
import { Channel, Message, Workspace } from "./schema.mjs";

export const crypto = await WasmCrypto.create();

export function openSocket(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const timer = setTimeout(() => {
      ws.terminate();
      reject(new Error(`timed out opening ${url}`));
    }, 10000);
    ws.once("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
    ws.once("open", () => {
      clearTimeout(timer);
      const peer = createWebSocketPeer({
        id: "upstream",
        role: "server",
        websocket: ws,
        expectPings: true,
        batchingByDefault: false,
        deletePeerStateOnClose: false,
      });
      resolve({ ws, peer });
    });
  });
}

export async function connectAccount(url, name) {
  const { ws, peer } = await openSocket(url);
  const account = await Account.create({
    creationProps: { name },
    peers: [peer],
    crypto,
  });
  return { ws, peer, account };
}

export async function reconnect(account, oldWs, url) {
  if (oldWs.readyState !== WebSocket.CLOSED) {
    oldWs.terminate();
  }
  if (oldWs.readyState !== WebSocket.CLOSED) {
    await new Promise((resolve) => oldWs.once("close", resolve));
  }
  await new Promise((resolve) => setTimeout(resolve, 50));
  const next = await openSocket(url);
  account.$jazz.localNode.syncManager.addPeer(next.peer);
  return next;
}

export function createHarbor(account) {
  const group = Group.create({ owner: account });
  group.makePublic("writer");
  const workspace = Workspace.create(
    {
      name: "Wharf",
      channels: [{ name: "general", messages: [] }],
    },
    { owner: group },
  );
  return workspace;
}

export function postMessage(channel, account, body) {
  const before = channel.messages.length;
  channel.messages.$jazz.push({
    body,
    authorName: account.profile?.name || account.$jazz.id,
    authorId: account.$jazz.id,
    createdAt: Date.now(),
  });
  if (channel.messages.length !== before + 1) {
    throw new Error(`local append did not land immediately for ${body}`);
  }
}

export function messageBodies(channel) {
  const out = [];
  if (!channel?.$isLoaded) return out;
  const list = channel.messages;
  if (!list?.$isLoaded) return out;
  for (let i = 0; i < list.length; i++) {
    const msg = list[i];
    if (msg?.$isLoaded) out.push(msg.body);
  }
  return out;
}

export function waitForBody(account, channelId, body, timeoutMs = 20000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      unsub();
      reject(new Error(`timed out waiting for "${body}"`));
    }, timeoutMs);
    const unsub = Channel.subscribe(
      channelId,
      {
        loadAs: account,
        resolve: { messages: { $each: true } },
      },
      (value) => {
        if (!value.$isLoaded || !value.messages?.$isLoaded) return;
        for (let i = 0; i < value.messages.length; i++) {
          const msg = value.messages[i];
          if (msg?.$isLoaded && msg.body === body) {
            clearTimeout(timer);
            unsub();
            resolve(value);
            return;
          }
        }
      },
    );
  });
}

export async function loadWorkspace(account, id) {
  const loaded = await Workspace.load(id, {
    loadAs: account,
    resolve: { channels: { $each: { messages: { $each: true } } } },
  });
  if (!loaded.$isLoaded) {
    throw new Error(`workspace ${id} did not load (${loaded.$jazz.loadingState})`);
  }
  return loaded;
}

export { Account, Channel, Group, Message, Workspace };
