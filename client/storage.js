// Persistence for the client view and the pending mutation log.
// The browser uses IndexedDB so a refresh during an outage keeps the queue.
// Node tests and the bench use memory.

export function memoryStorage() {
  let state = null;
  return {
    async load() {
      return state ? structuredClone(state) : null;
    },
    async save(next) {
      state = next;
    },
  };
}

export function idbStorage(name) {
  if (typeof indexedDB === "undefined") {
    throw new Error("indexedDB is not available");
  }

  const opened = new Promise((resolve, reject) => {
    const req = indexedDB.open(name, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains("kv")) db.createObjectStore("kv");
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });

  return {
    async load() {
      const db = await opened;
      return new Promise((resolve, reject) => {
        const tx = db.transaction("kv", "readonly");
        const req = tx.objectStore("kv").get("state");
        req.onsuccess = () => resolve(req.result ?? null);
        req.onerror = () => reject(req.error);
      });
    },
    async save(state) {
      const db = await opened;
      return new Promise((resolve, reject) => {
        const tx = db.transaction("kv", "readwrite");
        tx.objectStore("kv").put(state, "state");
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
      });
    },
  };
}
