import 'fake-indexeddb/auto'

const memory = new Map<string, string>()

const localStorageMock = {
  getItem(key: string) {
    return memory.has(key) ? memory.get(key)! : null
  },
  setItem(key: string, value: string) {
    memory.set(key, String(value))
  },
  removeItem(key: string) {
    memory.delete(key)
  },
  clear() {
    memory.clear()
  },
  key(index: number) {
    return Array.from(memory.keys())[index] ?? null
  },
  get length() {
    return memory.size
  },
}

const g = globalThis as typeof globalThis & {
  window: typeof globalThis
  localStorage: typeof localStorageMock
  document: Record<string, unknown>
  navigator: { onLine: boolean; userAgent: string; language: string }
  location: {
    href: string
    hostname: string
    host: string
    pathname: string
    search: string
    hash: string
    origin: string
  }
  history: { state: unknown; replaceState: () => void; pushState: () => void }
}

g.window = g
g.localStorage = localStorageMock
Object.defineProperty(g, 'navigator', {
  value: {
    onLine: true,
    userAgent: 'instant-pb-e2e',
    language: 'en-US',
  },
  configurable: true,
  writable: true,
})
g.location = {
  href: 'http://127.0.0.1/',
  hostname: '127.0.0.1',
  host: '127.0.0.1',
  pathname: '/',
  search: '',
  hash: '',
  origin: 'http://127.0.0.1',
}
g.document = {
  visibilityState: 'visible',
  hidden: false,
  body: { appendChild() {}, removeChild() {} },
  documentElement: { style: {} },
  createElement() {
    return {
      style: {},
      setAttribute() {},
      appendChild() {},
      addEventListener() {},
      removeEventListener() {},
    }
  },
  addEventListener() {},
  removeEventListener() {},
}
g.history = { state: null, replaceState() {}, pushState() {} }

if (typeof g.addEventListener !== 'function') {
  g.addEventListener = () => {}
}
if (typeof g.removeEventListener !== 'function') {
  g.removeEventListener = () => {}
}
