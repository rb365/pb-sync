import { Zero } from '../web/node_modules/@rocicorp/zero/out/zero/src/zero.js'
import { mutators, queries, schema } from '../web/src/zero.ts'

export { mutators, queries, schema }

export function messageId() {
  return crypto.randomUUID().replace(/-/g, '').slice(0, 15)
}

export function openZero({ cacheURL, userID, storageKey, logLevel = 'error' }) {
  return new Zero({
    schema,
    mutators,
    userID,
    storageKey,
    cacheURL,
    kvStore: 'mem',
    logLevel,
  })
}

export function watch(zero, query) {
  const view = zero.materialize(query)
  let data = view.data
  let type = 'unknown'
  /** @type {Set<() => void>} */
  const listeners = new Set()
  view.addListener((next, resultType) => {
    data = next
    type = resultType
    for (const listener of listeners) listener()
  })
  return {
    get data() {
      return data
    },
    get type() {
      return type
    },
    wait(pred, ms = 20000) {
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          listeners.delete(check)
          const n = Array.isArray(data) ? data.length : 0
          reject(new Error(`timed out after ${ms}ms (type=${type}, rows=${n})`))
        }, ms)
        const check = () => {
          if (pred(data, type)) {
            clearTimeout(timer)
            listeners.delete(check)
            resolve(data)
          }
        }
        listeners.add(check)
        check()
      })
    },
    destroy() {
      view.destroy()
    },
  }
}

export function stateName(zero) {
  return zero.connection.state.current.name
}

export function waitState(zero, names, ms = 20000) {
  const wanted = new Set(names)
  return new Promise((resolve, reject) => {
    if (wanted.has(stateName(zero))) {
      resolve(zero.connection.state.current)
      return
    }
    const timer = setTimeout(() => {
      stop()
      reject(new Error(`state stayed ${stateName(zero)}`))
    }, ms)
    const stop = zero.connection.state.subscribe((state) => {
      if (wanted.has(state.name)) {
        clearTimeout(timer)
        stop()
        resolve(state)
      }
    })
  })
}
