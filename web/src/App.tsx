import { useConnectionState, useQuery, useZero, ZeroProvider } from '@rocicorp/zero/react'
import { useEffect, useMemo, useRef, useState } from 'react'
import { Button } from './components/ui/button.tsx'
import { Input } from './components/ui/input.tsx'
import { ScrollArea } from './components/ui/scroll-area.tsx'
import { mutators, queries, schema } from './zero.ts'

type Author = { id: string; name: string }

const channelCopy: Record<string, string> = {
  general: 'The room. Drop the note everyone should see.',
  design: 'How the product should feel when someone is in a hurry.',
  incidents: 'What broke, when you saw it, and whether it recovered.',
}

function tabStorageKey() {
  const key = 'relay-tab'
  let id = sessionStorage.getItem(key)
  if (!id) {
    id = crypto.randomUUID().replace(/-/g, '').slice(0, 12)
    sessionStorage.setItem(key, id)
  }
  return `relay-${id}`
}

function loadAuthor(): Author | null {
  const id = localStorage.getItem('relay-author-id')
  const name = localStorage.getItem('relay-author-name')
  if (!id || !name) return null
  return { id, name }
}

function slugId(name: string) {
  const slug = name.toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 20) || 'anon'
  const suffix = crypto.randomUUID().replace(/-/g, '').slice(0, 6)
  return `${slug}${suffix}`
}

function messageId() {
  return crypto.randomUUID().replace(/-/g, '').slice(0, 15)
}

function formatWhen(ms: number) {
  return new Date(ms).toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  })
}

const tones = ['#8c3e1e', '#2f6b45', '#2f4f6b', '#6b4a2f', '#5c3d55']

function toneFor(id: string) {
  let n = 0
  for (const ch of id) n = (n + ch.charCodeAt(0)) % tones.length
  return tones[n]
}

export default function App() {
  const [author, setAuthor] = useState<Author | null>(() => loadAuthor())
  const storageKey = useMemo(() => tabStorageKey(), [])

  if (!author) {
    return (
      <NameGate
        onJoin={(name) => {
          const next = { id: slugId(name), name }
          localStorage.setItem('relay-author-id', next.id)
          localStorage.setItem('relay-author-name', next.name)
          setAuthor(next)
        }}
      />
    )
  }

  return (
    <ZeroProvider
      schema={schema}
      mutators={mutators}
      userID={author.id}
      storageKey={storageKey}
      cacheURL={window.location.origin}
      kvStore="idb"
      logLevel="warn"
    >
      <Chat author={author} />
    </ZeroProvider>
  )
}

function NameGate({ onJoin }: { onJoin: (name: string) => void }) {
  const [name, setName] = useState('')
  const trimmed = name.trim()
  return (
    <main className="mx-auto flex min-h-dvh max-w-lg flex-col justify-center px-6 py-16">
      <p className="text-xs font-medium tracking-[0.18em] text-copper uppercase">Relay</p>
      <h1 className="mt-3 font-display text-4xl leading-tight text-ink sm:text-5xl">
        What should people see next to your notes?
      </h1>
      <p className="mt-4 text-base leading-relaxed text-ink-soft">
        This is a standup channel, not an account. The name stays on this browser.
        Each tab keeps its own sync connection so you can watch a note travel.
      </p>
      <form
        className="mt-8 flex flex-col gap-3 sm:flex-row"
        onSubmit={(event) => {
          event.preventDefault()
          if (trimmed) onJoin(trimmed.slice(0, 80))
        }}
      >
        <label className="sr-only" htmlFor="author-name">
          Name
        </label>
        <Input
          id="author-name"
          autoFocus
          autoComplete="nickname"
          placeholder="Ada, or whatever the room calls you"
          value={name}
          maxLength={80}
          onChange={(event) => setName(event.target.value)}
        />
        <Button type="submit" disabled={!trimmed}>
          Join the standup
        </Button>
      </form>
    </main>
  )
}

function Chat({ author }: { author: Author }) {
  const zero = useZero()
  const connection = useConnectionState()
  const [channels] = useQuery(queries.channel.list())
  const [channelID, setChannelID] = useState('general')
  const [messages, messageResult] = useQuery(queries.message.byChannel({ channelID }))
  const [authors] = useQuery(queries.author.all())
  const [draft, setDraft] = useState('')
  const [sendError, setSendError] = useState('')
  const [cutNote, setCutNote] = useState('')
  const [ensureError, setEnsureError] = useState('')
  const bottomRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    if (connection.name === 'connected') setCutNote('')
  }, [connection.name])

  useEffect(() => {
    let cancel = false
    void zero.mutate(mutators.author.ensure({ id: author.id, name: author.name })).client.then((result) => {
      if (cancel) return
      if (result.type === 'error') setEnsureError(result.error.message)
    })
    return () => {
      cancel = true
    }
  }, [zero, author.id, author.name])

  const newest = messages.at(0)?.id
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ block: 'end' })
  }, [newest, channelID])

  const names = useMemo(() => {
    const map = new Map<string, string>()
    for (const row of authors) map.set(row.id, row.name)
    return map
  }, [authors])

  const active = channels.find((row) => row.id === channelID)
  const title = active?.name ?? (channelID === 'general' ? 'General' : channelID)
  const notes = [...messages].reverse()

  async function send() {
    const body = draft.trim()
    if (!body) return
    setDraft('')
    setSendError('')
    const result = await zero.mutate(
      mutators.message.send({
        id: messageId(),
        channelID,
        authorID: author.id,
        body: body.slice(0, 4000),
        createdAt: Date.now(),
      }),
    ).client
    if (result.type === 'error') {
      setDraft(body)
      setSendError(result.error.message)
    }
  }

  async function cutSocket() {
    setCutNote('')
    try {
      const response = await fetch('/api/pause-sockets', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ ms: 8000 }),
      })
      if (!response.ok) throw new Error(`pause failed (${response.status})`)
      setCutNote('Socket cut for a few seconds. Notes you send until it returns stay on this device.')
    } catch (error) {
      setCutNote(error instanceof Error ? error.message : 'Could not cut the socket')
    }
  }

  return (
    <div className="flex h-dvh flex-col">
      <header className="flex shrink-0 items-center gap-3 border-b border-line px-4 py-3 sm:px-6">
        <div className="min-w-0 flex-1">
          <p className="font-display text-2xl leading-none text-ink">Relay</p>
          <p className="mt-1 truncate text-sm text-ink-soft">Standup notes for the room. {author.name}</p>
        </div>
        <StatusPill name={connection.name} />
        <Button type="button" variant="outline" size="sm" onClick={() => void cutSocket()}>
          Cut socket
        </Button>
      </header>

      <div className="flex min-h-0 flex-1">
        <aside className="hidden w-60 shrink-0 flex-col border-r border-line bg-paper-deep/40 md:flex">
          <p className="px-4 pt-4 text-xs font-medium tracking-[0.16em] text-ink-soft uppercase">Channels</p>
          <nav className="flex flex-col gap-1 p-3">
            <ChannelList channels={channels} channelID={channelID} onPick={setChannelID} />
          </nav>
        </aside>

        <section className="flex min-h-0 min-w-0 flex-1 flex-col">
          <div className="flex gap-2 overflow-x-auto border-b border-line px-3 py-2 md:hidden">
            <ChannelList channels={channels} channelID={channelID} onPick={setChannelID} compact />
          </div>

          <div className="shrink-0 border-b border-line px-4 py-3 sm:px-6">
            <h1 className="font-display text-3xl leading-none">{title}</h1>
            <p className="mt-2 text-sm text-ink-soft">
              {channelCopy[channelID] ?? 'A channel on this relay.'}
            </p>
            {connection.name === 'disconnected' || connection.name === 'connecting' ? (
              <p className="mt-2 text-sm text-copper-deep">
                Reconnecting — notes you send stay on this device until the socket returns.
              </p>
            ) : null}
            {cutNote ? <p className="mt-2 text-sm text-ink-soft">{cutNote}</p> : null}
            {ensureError ? <p className="mt-2 text-sm text-copper-deep">{ensureError}</p> : null}
          </div>

          <ScrollArea className="min-h-0 flex-1">
            <div className="mx-auto flex max-w-3xl flex-col gap-3 px-4 py-4 sm:px-6">
              <MessageState
                channel={title}
                count={notes.length}
                result={messageResult}
              />
              {notes.map((note) => {
                const related = note.author
                const name =
                  (related && 'name' in related ? related.name : undefined) ??
                  names.get(note.authorID) ??
                  note.authorID
                const mine = note.authorID === author.id
                return (
                  <article key={note.id} className="rounded-2xl border border-line bg-paper px-4 py-3">
                    <div className="flex items-baseline justify-between gap-3">
                      <p className="text-sm font-semibold" style={{ color: toneFor(note.authorID) }}>
                        {name}
                        {mine ? <span className="ml-2 font-medium text-ink-soft">you</span> : null}
                      </p>
                      <time className="shrink-0 text-xs text-ink-soft" dateTime={new Date(note.createdAt).toISOString()}>
                        {formatWhen(note.createdAt)}
                      </time>
                    </div>
                    <p className="mt-1 text-base leading-relaxed whitespace-pre-wrap">{note.body}</p>
                  </article>
                )
              })}
              <div ref={bottomRef} />
            </div>
          </ScrollArea>

          <form
            className="shrink-0 border-t border-line px-4 py-3 sm:px-6"
            onSubmit={(event) => {
              event.preventDefault()
              void send()
            }}
          >
            <div className="mx-auto flex max-w-3xl items-end gap-2">
              <label className="sr-only" htmlFor="composer">
                Note
              </label>
              <textarea
                id="composer"
                rows={2}
                value={draft}
                maxLength={4000}
                placeholder={`Note in ${title}`}
                className="min-h-11 flex-1 resize-none rounded-xl border border-line bg-paper px-3 py-2 text-base text-ink outline-none placeholder:text-ink-soft/70 focus-visible:border-copper focus-visible:ring-2 focus-visible:ring-copper/30"
                onChange={(event) => setDraft(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key === 'Enter' && !event.shiftKey) {
                    event.preventDefault()
                    void send()
                  }
                }}
              />
              <Button type="submit" disabled={!draft.trim()}>
                Send
              </Button>
            </div>
            {sendError ? <p className="mx-auto mt-2 max-w-3xl text-sm text-copper-deep">{sendError}</p> : null}
          </form>
        </section>
      </div>
    </div>
  )
}

function ChannelList({
  channels,
  channelID,
  onPick,
  compact = false,
}: {
  channels: readonly { id: string; name: string }[]
  channelID: string
  onPick: (id: string) => void
  compact?: boolean
}) {
  if (channels.length === 0) {
    return <p className="px-2 text-sm text-ink-soft">Channels appear once the first sync lands.</p>
  }
  return (
    <>
      {channels.map((channel) => {
        const selected = channel.id === channelID
        return (
          <button
            key={channel.id}
            type="button"
            onClick={() => onPick(channel.id)}
            className={
              compact
                ? `shrink-0 rounded-full px-3 py-2 text-sm ${selected ? 'bg-copper text-paper' : 'bg-paper-deep text-ink'}`
                : `rounded-xl px-3 py-2 text-left text-sm ${selected ? 'bg-copper text-paper' : 'text-ink hover:bg-paper'}`
            }
          >
            {channel.name}
          </button>
        )
      })}
    </>
  )
}

function StatusPill({ name }: { name: string }) {
  const live = name === 'connected'
  const label =
    name === 'connected'
      ? 'Live'
      : name === 'connecting' || name === 'initializing'
        ? 'Connecting'
        : name === 'disconnected'
          ? 'Offline'
          : name === 'closed'
            ? 'Closed'
            : name === 'needs-auth'
              ? 'Needs auth'
              : 'Error'
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium ${
        live ? 'bg-moss-soft text-moss' : 'bg-paper-deep text-ink-soft'
      }`}
    >
      <span className={`size-1.5 rounded-full ${live ? 'bg-moss' : 'bg-copper'}`} />
      {label}
    </span>
  )
}

function MessageState({
  channel,
  count,
  result,
}: {
  channel: string
  count: number
  result: { type: string; error?: { message: string }; retry?: () => void }
}) {
  if (result.type === 'error') {
    return (
      <div className="rounded-2xl border border-line bg-paper-deep px-4 py-6 text-center">
        <p className="font-display text-2xl">The query failed</p>
        <p className="mt-2 text-sm text-ink-soft">{result.error?.message ?? 'The server rejected this query.'}</p>
        {result.retry ? (
          <Button type="button" className="mt-4" variant="outline" onClick={result.retry}>
            Try again
          </Button>
        ) : null}
      </div>
    )
  }
  if (count === 0 && (result.type === 'unknown' || result.type === 'complete')) {
    if (result.type === 'unknown') {
      return <p className="py-10 text-center text-sm text-ink-soft">Pulling the latest notes…</p>
    }
    return (
      <div className="py-10 text-center">
        <p className="font-display text-2xl">Nothing in {channel} yet.</p>
        <p className="mt-2 text-sm text-ink-soft">The first note sets the tone.</p>
      </div>
    )
  }
  if (result.type === 'cached') {
    return <p className="text-center text-xs text-ink-soft">Showing the last copy on this device.</p>
  }
  return null
}
