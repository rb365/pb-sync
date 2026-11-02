import { useShape } from '@electric-sql/react'
import { useEffect, useMemo, useRef, useState, type FormEvent } from 'react'

import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'

type Author = { id: string; name: string }
type Channel = { id: string; name: string; topic: string | null }
type Message = {
  id: string
  body: string
  channel: string
  author: string
  created: string
}

const shapeUrl = `${window.location.origin}/v1/shape`
const lobbyId = 'filamentlobby01'

function pbNow(date = new Date()) {
  const iso = date.toISOString()
  return `${iso.slice(0, 10)} ${iso.slice(11, 23)}Z`
}

function formatWhen(created: string) {
  const parsed = new Date(created.replace(' ', 'T'))
  if (Number.isNaN(parsed.getTime())) return created
  return parsed.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })
}

function byCreated(a: Message, b: Message) {
  if (a.created === b.created) return a.id < b.id ? -1 : 1
  return a.created < b.created ? -1 : 1
}

export default function App() {
  const [authorId, setAuthorId] = useState(() => localStorage.getItem('filament.authorId') ?? '')
  const [authorName, setAuthorName] = useState(() => localStorage.getItem('filament.authorName') ?? '')
  const [channelId, setChannelId] = useState(() => localStorage.getItem('filament.channelId') || lobbyId)
  const [draftName, setDraftName] = useState('')
  const [draft, setDraft] = useState('')
  const [pending, setPending] = useState<Message[]>([])
  const [sendError, setSendError] = useState('')
  const [joining, setJoining] = useState(false)
  const [tick, setTick] = useState(0)
  const endRef = useRef<HTMLDivElement>(null)

  const channels = useShape<Channel>({
    url: shapeUrl,
    params: { table: 'channels' },
  })
  const authors = useShape<Author>({
    url: shapeUrl,
    params: { table: 'authors' },
  })
  const messageParams = useMemo(
    () => ({
      table: 'messages',
      where: 'channel = $1',
      params: { '1': channelId },
    }),
    [channelId],
  )
  const messages = useShape<Message>({
    url: shapeUrl,
    params: messageParams,
  })

  useEffect(() => {
    const timer = window.setInterval(() => setTick((n) => n + 1), 1000)
    return () => window.clearInterval(timer)
  }, [])

  useEffect(() => {
    localStorage.setItem('filament.channelId', channelId)
  }, [channelId])

  useEffect(() => {
    if (pending.length === 0) return
    const seen = new Set(messages.data.map((row) => row.id))
    if (!pending.some((row) => seen.has(row.id))) return
    setPending((current) => current.filter((row) => !seen.has(row.id)))
  }, [messages.data, pending])

  const names = useMemo(() => {
    const map = new Map<string, string>()
    for (const author of authors.data) map.set(author.id, author.name)
    if (authorId && authorName) map.set(authorId, authorName)
    return map
  }, [authors.data, authorId, authorName])

  const rows = useMemo(() => {
    const seen = new Set(messages.data.map((row) => row.id))
    return [...messages.data, ...pending.filter((row) => row.channel === channelId && !seen.has(row.id))].sort(byCreated)
  }, [messages.data, pending, channelId])

  useEffect(() => {
    endRef.current?.scrollIntoView({ block: 'end' })
  }, [rows.length, channelId])

  const channel = channels.data.find((item) => item.id === channelId) ?? channels.data[0]
  const syncedAt = messages.lastSyncedAt
  const connected = messages.shape.isConnected() || (syncedAt !== undefined && Date.now() - syncedAt < 25_000)
  void tick

  async function join(event: FormEvent) {
    event.preventDefault()
    const name = draftName.trim()
    if (!name || joining) return
    setJoining(true)
    setSendError('')
    const id = crypto.randomUUID()
    try {
      const res = await fetch('/api/collections/authors/records', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ id, name }),
      })
      if (!res.ok) {
        const text = await res.text()
        throw new Error(text || `Could not save your name (${res.status}).`)
      }
      localStorage.setItem('filament.authorId', id)
      localStorage.setItem('filament.authorName', name)
      setAuthorId(id)
      setAuthorName(name)
    } catch (err) {
      setSendError(err instanceof Error ? err.message : 'Could not save your name.')
    } finally {
      setJoining(false)
    }
  }

  async function send(event: FormEvent) {
    event.preventDefault()
    const body = draft.trim()
    if (!body || !authorId || !channelId) return
    const row: Message = {
      id: crypto.randomUUID(),
      body,
      channel: channelId,
      author: authorId,
      created: pbNow(),
    }
    setDraft('')
    setSendError('')
    setPending((current) => [...current, row])
    try {
      const res = await fetch('/api/collections/messages/records', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(row),
      })
      if (!res.ok) {
        const text = await res.text()
        throw new Error(readableError(text, res.status))
      }
      // The pending row stays until the shape echoes this id. Electric pauses
      // the stream while the tab is hidden, so a timer here would report a
      // successful POST as a failure.
    } catch (err) {
      setPending((current) => current.filter((item) => item.id !== row.id))
      setSendError(err instanceof Error ? err.message : 'Send failed.')
      setDraft(body)
    }
  }

  return (
    <div className="flex h-full min-h-0 bg-background text-foreground">
      <aside className="hidden w-64 shrink-0 flex-col bg-[#1c1712] text-[#f4efe4] md:flex">
        <div className="border-b border-white/10 px-4 py-5">
          <p className="text-xs tracking-[0.18em] text-[#e2b657] uppercase">PocketBase</p>
          <h1 className="mt-1 text-2xl font-semibold tracking-tight">Filament</h1>
          <p className="mt-2 text-sm text-[#d9d0c3]">A small chat on an Electric shape.</p>
        </div>
        <ChannelList
          channels={channels.data}
          activeId={channel?.id ?? channelId}
          loading={channels.isLoading}
          error={channels.isError}
          onPick={setChannelId}
          dark
        />
      </aside>

      <main className="flex min-w-0 flex-1 flex-col">
        <header className="flex items-center justify-between gap-3 border-b px-4 py-3">
          <div className="min-w-0">
            <h2 className="truncate text-lg font-semibold">{channel?.name ?? 'Channels'}</h2>
            <p className="truncate text-sm text-muted-foreground">
              {channel?.topic || 'Pick a channel to follow its message shape.'}
            </p>
          </div>
          <StatusPill
            loading={messages.isLoading}
            error={messages.isError}
            connected={connected}
            name={authorName}
          />
        </header>

        <div className="border-b px-3 py-2 md:hidden">
          <ChannelList
            channels={channels.data}
            activeId={channel?.id ?? channelId}
            loading={channels.isLoading}
            error={channels.isError}
            onPick={setChannelId}
          />
        </div>

        <ScrollArea className="min-h-0 flex-1">
          <div className="mx-auto flex w-full max-w-2xl flex-col gap-3 px-4 py-4">
            {messages.isLoading && rows.length === 0 && (
              <p className="rounded-lg border border-dashed px-3 py-6 text-center text-sm text-muted-foreground">
                Catching the shape log…
              </p>
            )}
            {messages.isError && (
              <p className="rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-3 text-sm text-destructive">
                The message shape failed. {String(messages.error || 'Check that the server is running.')}
              </p>
            )}
            {!messages.isLoading && !messages.isError && rows.length === 0 && (
              <p className="rounded-lg border border-dashed px-3 py-6 text-center text-sm text-muted-foreground">
                No messages in this channel yet. Say something — a second tab should see it live.
              </p>
            )}
            {rows.map((row) => (
              <article key={row.id} className="rounded-xl border bg-card px-3 py-2 shadow-sm">
                <div className="flex items-baseline justify-between gap-3">
                  <p className="text-sm font-medium">{names.get(row.author) || 'Someone'}</p>
                  <time className="text-xs text-muted-foreground">{formatWhen(row.created)}</time>
                </div>
                <p className="mt-1 text-[15px] leading-relaxed whitespace-pre-wrap">{row.body}</p>
              </article>
            ))}
            <div ref={endRef} />
          </div>
        </ScrollArea>

        <div className="border-t px-4 py-3">
          <div className="mx-auto w-full max-w-2xl">
            {!authorId ? (
              <form onSubmit={join} className="flex flex-col gap-2 sm:flex-row">
                <Input
                  value={draftName}
                  onChange={(event) => setDraftName(event.target.value)}
                  placeholder="Your name"
                  aria-label="Your name"
                  maxLength={80}
                  autoFocus
                />
                <Button type="submit" disabled={joining || draftName.trim() === ''}>
                  {joining ? 'Saving…' : 'Join the room'}
                </Button>
              </form>
            ) : (
              <form onSubmit={send} className="flex flex-col gap-2 sm:flex-row">
                <Input
                  value={draft}
                  onChange={(event) => setDraft(event.target.value)}
                  placeholder={`Message ${channel?.name ?? 'the channel'}`}
                  aria-label="Message"
                  maxLength={4000}
                  disabled={messages.isLoading && rows.length === 0}
                  onKeyDown={(event) => {
                    if (event.key === 'Enter' && !event.shiftKey) {
                      event.preventDefault()
                      event.currentTarget.form?.requestSubmit()
                    }
                  }}
                />
                <Button type="submit" disabled={draft.trim() === ''}>
                  Send
                </Button>
              </form>
            )}
            {sendError && <p className="mt-2 text-sm text-destructive">{sendError}</p>}
            <p className="mt-2 text-xs text-muted-foreground">
              Sends are written through PocketBase and shown immediately. There is no offline queue — if the server is down, the send fails and stays on screen as an error.
            </p>
          </div>
        </div>
      </main>
    </div>
  )
}

function ChannelList({
  channels,
  activeId,
  loading,
  error,
  onPick,
  dark = false,
}: {
  channels: Channel[]
  activeId: string
  loading: boolean
  error: boolean
  onPick: (id: string) => void
  dark?: boolean
}) {
  if (loading && channels.length === 0) {
    return <p className={`px-4 py-3 text-sm ${dark ? 'text-[#d9d0c3]' : 'text-muted-foreground'}`}>Loading channels…</p>
  }
  if (error) {
    return <p className="px-4 py-3 text-sm text-red-300">Could not load channels.</p>
  }
  if (channels.length === 0) {
    return <p className={`px-4 py-3 text-sm ${dark ? 'text-[#d9d0c3]' : 'text-muted-foreground'}`}>No channels yet.</p>
  }
  return (
    <div className={dark ? 'flex flex-1 flex-col gap-1 overflow-y-auto p-2' : 'flex gap-2 overflow-x-auto'}>
      {channels.map((channel) => {
        const active = channel.id === activeId
        return (
          <button
            key={channel.id}
            type="button"
            onClick={() => onPick(channel.id)}
            className={
              dark
                ? `rounded-lg px-3 py-2 text-left text-sm ${active ? 'bg-[#e2b657] text-[#1c1712]' : 'text-[#f4efe4] hover:bg-white/5'}`
                : `shrink-0 rounded-full border px-3 py-1 text-sm ${active ? 'border-[#e2b657] bg-[#e2b657] text-[#1c1712]' : 'bg-card'}`
            }
          >
            {channel.name}
          </button>
        )
      })}
    </div>
  )
}

function StatusPill({
  loading,
  error,
  connected,
  name,
}: {
  loading: boolean
  error: boolean
  connected: boolean
  name: string
}) {
  let label = 'reconnecting'
  let tone = 'bg-amber-100 text-amber-900'
  if (error) {
    label = 'shape error'
    tone = 'bg-red-100 text-red-800'
  } else if (loading) {
    label = 'syncing'
    tone = 'bg-stone-200 text-stone-700'
  } else if (connected) {
    label = 'live'
    tone = 'bg-[#e2b657] text-[#1c1712]'
  }
  return (
    <div className="flex shrink-0 items-center gap-2">
      {name && <span className="hidden text-sm text-muted-foreground sm:inline">{name}</span>}
      <span className={`rounded-full px-2.5 py-1 text-xs font-medium ${tone}`}>{label}</span>
    </div>
  )
}

function readableError(body: string, status: number) {
  if (status === 0 || body === '') return 'The server is not reachable. This chat does not keep an offline queue.'
  try {
    const parsed = JSON.parse(body) as { message?: string }
    if (parsed.message) return parsed.message
  } catch {
    // PocketBase sometimes returns plain text.
  }
  return body.slice(0, 240)
}
