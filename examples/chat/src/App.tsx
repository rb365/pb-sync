import { useEffect, useMemo, useRef, useState } from 'react'
import { i, id, init, tx } from '@instantdb/react'

const APP_ID = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
const PROFILE_KEY = 'night-desk-profile'

const schema = i.schema({
  entities: {
    channels: i.entity({
      name: i.string().unique().indexed(),
    }),
    profiles: i.entity({
      name: i.string(),
    }),
    messages: i.entity({
      body: i.string(),
      createdAt: i.number().indexed(),
    }),
  },
  links: {
    messageChannel: {
      forward: { on: 'messages', has: 'one', label: 'channel' },
      reverse: { on: 'channels', has: 'many', label: 'messages' },
    },
    messageAuthor: {
      forward: { on: 'messages', has: 'one', label: 'author' },
      reverse: { on: 'profiles', has: 'many', label: 'messages' },
    },
  },
})

const host = window.location.hostname
const db = init({
  appId: APP_ID,
  schema,
  apiURI: `http://${host}:8457`,
  websocketURI: `ws://${host}:8457/runtime/session`,
  devtool: false,
})

type Profile = { id: string; name: string }
type Channel = { id: string; name: string }
type Author = { id: string; name?: string }
type Message = {
  id: string
  body: string
  createdAt: number
  author?: Author
}

function loadProfile(): Profile | null {
  try {
    const raw = sessionStorage.getItem(PROFILE_KEY)
    if (!raw) return null
    const parsed = JSON.parse(raw) as Profile
    if (typeof parsed.id === 'string' && typeof parsed.name === 'string' && parsed.name.trim()) {
      return { id: parsed.id, name: parsed.name.trim() }
    }
  } catch {
    return null
  }
  return null
}

function saveProfile(profile: Profile) {
  sessionStorage.setItem(PROFILE_KEY, JSON.stringify(profile))
}

export function App() {
  const [profile, setProfile] = useState<Profile | null>(() => loadProfile())

  if (!profile) {
    return (
      <NameGate
        onReady={(next) => {
          saveProfile(next)
          setProfile(next)
        }}
      />
    )
  }

  return <Room profile={profile} />
}

function NameGate({ onReady }: { onReady: (profile: Profile) => void }) {
  const [name, setName] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  async function submit() {
    const trimmed = name.trim()
    if (!trimmed) {
      setError('The room needs a name to put on your messages.')
      return
    }
    setBusy(true)
    setError('')
    const profile = { id: id(), name: trimmed }
    try {
      await db.transact(tx.profiles[profile.id].update({ name: profile.name }))
      onReady(profile)
    } catch (err) {
      setBusy(false)
      setError(err instanceof Error ? err.message : 'Could not save that name.')
    }
  }

  return (
    <main className="gate">
      <p className="eyebrow">Night desk</p>
      <h1>What should the room call you?</h1>
      <p className="lede">
        This name stays in this tab and is written onto every message you send. Open a second tab, pick another name, and watch the room move.
      </p>
      <form
        onSubmit={(event) => {
          event.preventDefault()
          void submit()
        }}
      >
        <label htmlFor="desk-name">Name</label>
        <input
          id="desk-name"
          autoFocus
          maxLength={40}
          placeholder="Ada"
          value={name}
          onChange={(event) => setName(event.target.value)}
        />
        {error ? <p className="alert">{error}</p> : null}
        <button type="submit" disabled={busy}>
          {busy ? 'Saving…' : 'Take a seat'}
        </button>
      </form>
    </main>
  )
}

function Room({ profile }: { profile: Profile }) {
  const status = db.useConnectionStatus()
  const channelsQuery = db.useQuery({ channels: { $: { order: { name: 'asc' } } } })
  const [channelId, setChannelId] = useState<string | null>(null)
  const [draft, setDraft] = useState('')
  const [channelDraft, setChannelDraft] = useState('')
  const [pending, setPending] = useState<Set<string>>(() => new Set())
  const [ownIds, setOwnIds] = useState<Set<string>>(() => new Set())
  const [sendError, setSendError] = useState('')
  const [channelError, setChannelError] = useState('')
  const logRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    db.transact(tx.profiles[profile.id].update({ name: profile.name })).catch(() => {
      // The profile is already local. A failed rewrite should not block the room.
    })
  }, [profile.id, profile.name])

  const channels = (channelsQuery.data?.channels ?? []) as Channel[]
  const channel = channels.find((item) => item.id === channelId) ?? null

  useEffect(() => {
    if (channelId && channels.some((item) => item.id === channelId)) return
    const general = channels.find((item) => item.name === 'general')
    const next = general ?? channels[0]
    if (next) setChannelId(next.id)
  }, [channels, channelId])

  const messageQuery = useMemo(() => {
    if (!channelId) return null
    return {
      messages: {
        $: {
          where: { channel: channelId },
          order: { createdAt: 'desc' as const },
          limit: 50,
        },
        author: {},
      },
    }
  }, [channelId])

  const messagesQuery = db.useQuery(messageQuery)
  const messages = (messagesQuery.data?.messages ?? []) as Message[]
  const visible = useMemo(() => [...messages].reverse(), [messages])

  useEffect(() => {
    const node = logRef.current
    if (!node) return
    node.scrollTop = node.scrollHeight
  }, [visible.length, channelId])

  async function send() {
    const body = draft.trim()
    if (!body || !channelId) return
    const messageId = id()
    setDraft('')
    setSendError('')
    setOwnIds((current) => new Set(current).add(messageId))
    setPending((current) => new Set(current).add(messageId))
    try {
      await db.transact([
        tx.messages[messageId].update({ body, createdAt: Date.now() }),
        tx.messages[messageId].link({ author: profile.id, channel: channelId }),
      ])
    } catch (err) {
      setDraft(body)
      setSendError(err instanceof Error ? err.message : 'The message did not land.')
    } finally {
      setPending((current) => {
        const next = new Set(current)
        next.delete(messageId)
        return next
      })
    }
  }

  async function createChannel() {
    const name = channelDraft.trim().replace(/^#/, '')
    if (!name) return
    const nextId = id()
    setChannelError('')
    try {
      await db.transact(tx.channels[nextId].update({ name }))
      setChannelDraft('')
      setChannelId(nextId)
    } catch (err) {
      setChannelError(err instanceof Error ? err.message : 'Could not open that channel.')
    }
  }

  const roomLabel = channel ? `#${channel.name}` : 'Night desk'

  return (
    <div className="app">
      <header className="top">
        <div>
          <p className="eyebrow">Night desk</p>
          <h1>{roomLabel}</h1>
        </div>
        <div className="who">
          <span className={`pill status-${status}`}>{statusLabel(status)}</span>
          <span className="you">{profile.name}</span>
        </div>
      </header>
      <div className="workspace">
        <aside className="rail">
          <p className="rail-label">Channels</p>
          <nav>
            {channelsQuery.isLoading ? <p className="muted">Tuning in…</p> : null}
            {channelsQuery.error ? <p className="alert">{channelsQuery.error.message}</p> : null}
            {!channelsQuery.isLoading && channels.length === 0 ? (
              <p className="muted">No channels yet.</p>
            ) : null}
            {channels.map((item) => (
              <button
                key={item.id}
                type="button"
                className={item.id === channelId ? 'channel active' : 'channel'}
                onClick={() => setChannelId(item.id)}
              >
                #{item.name}
              </button>
            ))}
          </nav>
          <form
            className="new-channel"
            onSubmit={(event) => {
              event.preventDefault()
              void createChannel()
            }}
          >
            <label htmlFor="new-channel">New channel</label>
            <div className="row">
              <input
                id="new-channel"
                placeholder="late-shift"
                value={channelDraft}
                maxLength={40}
                onChange={(event) => setChannelDraft(event.target.value)}
              />
              <button type="submit">Add</button>
            </div>
            {channelError ? <p className="alert">{channelError}</p> : null}
          </form>
        </aside>
        <main className="thread">
          <div className="log" ref={logRef}>
            {!channelId || messagesQuery.isLoading ? <p className="muted pad">Tuning in…</p> : null}
            {messagesQuery.error ? (
              <p className="alert pad">The room could not be loaded. {messagesQuery.error.message}</p>
            ) : null}
            {channel && !messagesQuery.isLoading && !messagesQuery.error && visible.length === 0 ? (
              <p className="empty">
                Nothing in #{channel.name} yet. The night is still young.
              </p>
            ) : null}
            {visible.map((message) => {
              const mine = ownIds.has(message.id) || message.author?.id === profile.id
              const author = message.author?.name || (mine ? profile.name : 'someone')
              return (
                <article key={message.id} className={pending.has(message.id) ? 'msg pending' : 'msg'}>
                  <header>
                    <strong>{mine ? `${author} · you` : author}</strong>
                    <time dateTime={new Date(message.createdAt).toISOString()}>
                      {formatTime(message.createdAt)}
                    </time>
                    {pending.has(message.id) ? <span className="sending">sending</span> : null}
                  </header>
                  <p>{message.body}</p>
                </article>
              )
            })}
          </div>
          <form
            className="composer"
            onSubmit={(event) => {
              event.preventDefault()
              void send()
            }}
          >
            <label htmlFor="composer">Message</label>
            <div className="row">
              <input
                id="composer"
                placeholder={channel ? `Write to #${channel.name}` : 'Choose a channel'}
                value={draft}
                disabled={!channelId}
                onChange={(event) => setDraft(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key === 'Enter' && !event.shiftKey) {
                    event.preventDefault()
                    void send()
                  }
                }}
              />
              <button type="submit" disabled={!channelId || !draft.trim()}>
                Send
              </button>
            </div>
            {sendError ? <p className="alert">{sendError}</p> : null}
          </form>
        </main>
      </div>
    </div>
  )
}

function statusLabel(status: string) {
  switch (status) {
    case 'authenticated':
      return 'Live'
    case 'opened':
    case 'connecting':
      return 'Connecting'
    case 'closed':
      return 'Reconnecting'
    case 'errored':
      return 'Connection error'
    default:
      return status
  }
}

function formatTime(ms: number) {
  if (!Number.isFinite(ms)) return ''
  return new Intl.DateTimeFormat(undefined, {
    hour: 'numeric',
    minute: '2-digit',
  }).format(ms)
}
