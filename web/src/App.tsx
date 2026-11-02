import { useEffect, useMemo, useRef, useState } from 'react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Textarea } from '@/components/ui/textarea'
import { cutWire, nextStamp, randomId, reason, wire } from './wire'

type Link = 'connecting' | 'live' | 'reconnecting'

interface Channel {
  id: string
  name: string
  created: string
}

interface Note {
  id: string
  channelId: string
  author: string
  body: string
  created: string
  pending?: boolean
  held?: boolean
  error?: string
}

const BYLINE_KEY = 'citydesk.byline'
const INKS = ['#6e1e1e', '#1e4d38', '#1e3a5f', '#5c3b1e', '#4a3058', '#243028']

function inkFor(name: string): string {
  let hash = 0
  for (let i = 0; i < name.length; i++) hash = (hash * 33 + name.charCodeAt(i)) >>> 0
  return INKS[hash % INKS.length] ?? INKS[0]
}

function readByline(): string {
  try {
    return localStorage.getItem(BYLINE_KEY) ?? ''
  } catch {
    return ''
  }
}

function storeByline(value: string) {
  try {
    localStorage.setItem(BYLINE_KEY, value)
  } catch {
    // Private mode can reject storage. The byline still rides on this note.
  }
}

function asChannel(doc: { id: string; [key: string]: unknown }): Channel | null {
  if (typeof doc.name !== 'string' || typeof doc.created !== 'string') return null
  return { id: doc.id, name: doc.name, created: doc.created }
}

function asNote(doc: { id: string; [key: string]: unknown }): Note | null {
  if (
    typeof doc.channelId !== 'string' ||
    typeof doc.author !== 'string' ||
    typeof doc.body !== 'string' ||
    typeof doc.created !== 'string'
  ) {
    return null
  }
  return {
    id: doc.id,
    channelId: doc.channelId,
    author: doc.author,
    body: doc.body,
    created: doc.created,
  }
}

function byCreated(a: { created: string; id: string }, b: { created: string; id: string }): number {
  if (a.created !== b.created) return a.created < b.created ? -1 : 1
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0
}

function formatWhen(iso: string): string {
  const date = new Date(iso)
  if (Number.isNaN(date.getTime())) return iso
  return date.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  })
}

export default function App() {
  const server = useMemo(() => wire(), [])
  const [link, setLink] = useState<Link>(server.connected ? 'live' : 'connecting')
  const [channels, setChannels] = useState<Channel[]>([])
  const [channelsReady, setChannelsReady] = useState(false)
  const [channelId, setChannelId] = useState('')
  const [liveNotes, setLiveNotes] = useState<Note[]>([])
  const [notesReady, setNotesReady] = useState(false)
  const [pending, setPending] = useState<Note[]>([])
  const [byline, setByline] = useState(readByline)
  const [draft, setDraft] = useState('')
  const [deskName, setDeskName] = useState('')
  const [deskError, setDeskError] = useState('')
  const [openingDesk, setOpeningDesk] = useState(false)
  const holdChannels = useRef(false)
  const holdNotes = useRef(false)
  const stick = useRef(true)
  const scroller = useRef<HTMLDivElement>(null)
  const composer = useRef<HTMLTextAreaElement>(null)

  useEffect(() => {
    const onConnect = server.on('connected', () => setLink('live'))
    const onDisconnect = server.on('disconnected', () => {
      holdChannels.current = true
      holdNotes.current = true
      setLink((current) => (current === 'connecting' ? 'connecting' : 'reconnecting'))
    })
    return () => {
      onConnect.stop()
      onDisconnect.stop()
    }
  }, [server])

  useEffect(() => {
    const sub = server.subscribe('channels')
    let stopped = false
    const pull = () => {
      if (holdChannels.current) return
      const next = server
        .collection('channels')
        .fetch()
        .map(asChannel)
        .filter((row): row is Channel => row !== null)
        .sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id))
      setChannels(next)
    }
    const changes = server.collection('channels').onChange(pull)
    const markReady = () => {
      if (stopped || !sub.isReady()) return
      holdChannels.current = false
      setChannelsReady(true)
      pull()
    }
    markReady()
    const ready = server.on('ready', () => {
      queueMicrotask(markReady)
    })
    return () => {
      stopped = true
      changes.stop()
      ready.stop()
      void sub.stop()
    }
  }, [server])

  useEffect(() => {
    if (!channelsReady) return
    if (channelId && channels.some((row) => row.id === channelId)) return
    if (channels[0]) setChannelId(channels[0].id)
  }, [channelsReady, channels, channelId])

  useEffect(() => {
    if (!channelId) return
    const sub = server.subscribe('messages', channelId, 120)
    let stopped = false
    setNotesReady(false)
    if (!holdNotes.current) setLiveNotes([])
    const pull = () => {
      if (holdNotes.current) return
      const next = server
        .collection('messages')
        .fetch()
        .map(asNote)
        .filter((row): row is Note => row !== null && row.channelId === channelId)
        .sort(byCreated)
      setLiveNotes(next)
    }
    const changes = server.collection('messages').onChange(() => {
      if (!holdNotes.current) pull()
    })
    const markReady = () => {
      // After a reconnect, simpleddp appends its ready listener after ours,
      // so isReady() is still false until that listener returns.
      if (stopped || !sub.isReady()) return
      holdNotes.current = false
      setNotesReady(true)
      pull()
    }
    markReady()
    const ready = server.on('ready', () => {
      queueMicrotask(markReady)
    })
    return () => {
      stopped = true
      changes.stop()
      ready.stop()
      void sub.stop()
    }
  }, [server, channelId])

  const notes = useMemo(() => {
    const seen = new Set(liveNotes.map((note) => note.id))
    const extras = pending.filter((note) => note.channelId === channelId && !seen.has(note.id))
    return [...liveNotes, ...extras].sort(byCreated)
  }, [liveNotes, pending, channelId])

  useEffect(() => {
    const seen = new Set(liveNotes.map((note) => note.id))
    setPending((current) => current.filter((note) => !seen.has(note.id)))
  }, [liveNotes])

  useEffect(() => {
    const el = scroller.current
    if (!el || !stick.current) return
    el.scrollTop = el.scrollHeight
  }, [notes, channelId])

  const channel = channels.find((row) => row.id === channelId) ?? null

  function fileNote(body: string, id = randomId()) {
    const author = byline.trim()
    const text = body.trim()
    if (!channelId || !author || !text) return
    const note: Note = {
      id,
      channelId,
      author,
      body: text,
      created: nextStamp(),
      pending: true,
      held: link !== 'live',
    }
    setPending((current) => [...current.filter((row) => row.id !== id), note])
    setDraft('')
    stick.current = true
    void server
      .call('sendMessage', {
        id: note.id,
        channelId: note.channelId,
        author: note.author,
        body: note.body,
        created: note.created,
      })
      .catch((err: unknown) => {
        const duplicate = typeof err === 'object' && err !== null && (err as { error?: unknown }).error === 'duplicate'
        if (duplicate) return
        setPending((current) =>
          current.map((row) => (row.id === note.id ? { ...row, pending: false, error: reason(err) } : row)),
        )
        setDraft((current) => (current.trim() === '' ? text : current))
      })
  }

  async function openDesk() {
    const name = deskName.trim()
    if (!name || openingDesk) return
    setOpeningDesk(true)
    setDeskError('')
    try {
      const result = (await server.call('createChannel', { name })) as { id?: string }
      if (result?.id) setChannelId(result.id)
      setDeskName('')
    } catch (err) {
      setDeskError(reason(err))
    } finally {
      setOpeningDesk(false)
    }
  }

  const statusLabel = link === 'live' ? 'Live' : link === 'reconnecting' ? 'Reconnecting' : 'Connecting'
  const quiet = notesReady && notes.length === 0

  return (
    <div className="flex h-dvh flex-col">
      <header className="border-b border-primary bg-card">
        <div className="mx-auto flex w-full max-w-6xl flex-col gap-4 px-4 py-4 md:flex-row md:items-end md:justify-between md:px-6">
          <div>
            <p className="font-mono text-[11px] tracking-[0.22em] text-primary uppercase">Afternoon wire</p>
            <h1 className="font-heading text-4xl leading-none font-semibold tracking-tight text-foreground md:text-5xl">
              The City Desk
            </h1>
            <p className="mt-2 hidden max-w-xl text-sm text-muted-foreground md:block">
              Notes move over Meteor DDP. A second tab sees them as they are filed. If the wire drops, the note stays on your spike until the link returns.
            </p>
          </div>
          <div className="flex flex-col gap-2 sm:flex-row sm:items-end">
            <label className="flex min-w-48 flex-col gap-1 text-sm">
              <span className="font-mono text-[11px] tracking-wide text-muted-foreground uppercase">Byline</span>
              <Input
                value={byline}
                maxLength={80}
                placeholder="Your name"
                autoComplete="nickname"
                onChange={(event) => {
                  setByline(event.target.value)
                  storeByline(event.target.value)
                }}
              />
            </label>
            <div className="flex items-center gap-2">
              <Badge variant={link === 'live' ? 'default' : 'outline'} aria-live="polite">
                {statusLabel}
              </Badge>
              <Button type="button" variant="outline" disabled={link !== 'live'} onClick={() => cutWire()}>
                Cut the wire
              </Button>
            </div>
          </div>
        </div>
      </header>

      <div className="mx-auto flex min-h-0 w-full max-w-6xl flex-1 flex-col md:flex-row">
        <aside className="flex flex-col border-b bg-card md:min-h-0 md:w-72 md:shrink-0 md:border-r md:border-b-0">
          <div className="px-4 pt-4 md:px-4">
            <h2 className="font-heading text-lg font-semibold">Desks</h2>
          </div>
          <div className="flex gap-2 overflow-x-auto px-4 py-3 md:hidden">
            {channels.map((row) => (
              <Button
                key={row.id}
                type="button"
                size="sm"
                variant={row.id === channelId ? 'default' : 'outline'}
                aria-pressed={row.id === channelId}
                onClick={() => {
                  stick.current = true
                  setChannelId(row.id)
                }}
              >
                {row.name}
              </Button>
            ))}
            {!channelsReady && <span className="text-sm text-muted-foreground">Opening the book…</span>}
          </div>
          <ScrollArea className="hidden min-h-0 flex-1 md:block">
            <ul className="flex flex-col gap-1 px-2 pb-3">
              {channels.map((row) => (
                <li key={row.id}>
                  <button
                    type="button"
                    aria-pressed={row.id === channelId}
                    className={`w-full rounded-md px-3 py-2 text-left text-sm transition-colors ${
                      row.id === channelId ? 'bg-primary text-primary-foreground' : 'hover:bg-accent'
                    }`}
                    onClick={() => {
                      stick.current = true
                      setChannelId(row.id)
                    }}
                  >
                    {row.name}
                  </button>
                </li>
              ))}
              {channelsReady && channels.length === 0 && (
                <li className="px-3 py-2 text-sm text-muted-foreground">No desks yet. Open the first one.</li>
              )}
              {!channelsReady && <li className="px-3 py-2 text-sm text-muted-foreground">Opening the book…</li>}
            </ul>
          </ScrollArea>
          <form
            className="mt-auto flex flex-col gap-2 border-t px-4 py-2 md:py-3"
            onSubmit={(event) => {
              event.preventDefault()
              void openDesk()
            }}
          >
            <label className="flex flex-col gap-1 text-sm">
              <span className="hidden font-mono text-[11px] tracking-wide text-muted-foreground uppercase md:inline">
                New desk
              </span>
              <span className="flex gap-2">
                <Input
                  value={deskName}
                  maxLength={80}
                  placeholder="New desk"
                  onChange={(event) => setDeskName(event.target.value)}
                />
                <Button type="submit" variant="secondary" size="sm" className="md:hidden" disabled={!deskName.trim() || openingDesk}>
                  {openingDesk ? '…' : 'Open'}
                </Button>
              </span>
            </label>
            <Button type="submit" variant="secondary" className="hidden md:inline-flex" disabled={!deskName.trim() || openingDesk}>
              {openingDesk ? 'Filing…' : 'Open desk'}
            </Button>
            {deskError && <p className="text-sm text-destructive">{deskError}</p>}
          </form>
        </aside>

        <main className="flex min-h-0 min-w-0 flex-1 flex-col">
          <div className="flex items-baseline justify-between gap-3 border-b px-4 py-3 md:px-6">
            <h2 className="font-heading truncate text-2xl font-semibold">{channel?.name ?? 'Choose a desk'}</h2>
            <p className="font-mono text-[11px] tracking-wide text-muted-foreground uppercase">
              {channel ? `${notes.length} on the spike` : 'Waiting'}
            </p>
          </div>

          <div
            ref={scroller}
            className="ruled min-h-48 flex-1 overflow-y-auto px-4 py-4 md:min-h-0 md:px-8"
            onScroll={(event) => {
              const el = event.currentTarget
              stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 96
            }}
          >
            {!channel && (
              <p className="text-muted-foreground">The book is still closed. Pick a desk, or open one.</p>
            )}
            {channel && !notesReady && notes.length === 0 && (
              <p className="text-muted-foreground">Pulling the latest notes…</p>
            )}
            {quiet && (
              <p className="text-muted-foreground">
                {channel?.name} is quiet. File the first note — it will show up in every open tab.
              </p>
            )}
            <ol className="mx-auto flex max-w-2xl flex-col gap-5">
              {notes.map((note) => (
                <li key={note.id} className="border-b border-primary/15 pb-4">
                  <div className="flex flex-wrap items-baseline justify-between gap-2">
                    <span className="text-sm font-semibold" style={{ color: inkFor(note.author) }}>
                      {note.author}
                    </span>
                    <time className="font-mono text-[11px] text-muted-foreground" dateTime={note.created}>
                      {formatWhen(note.created)}
                    </time>
                  </div>
                  <p className="mt-1 text-[17px] leading-7 whitespace-pre-wrap">{note.body}</p>
                  {note.pending && (
                    <p className="mt-1 font-mono text-[11px] tracking-wide text-primary uppercase">
                      {note.held || link !== 'live' ? 'Holding until the wire returns' : 'Filing'}
                    </p>
                  )}
                  {note.error && (
                    <div className="mt-2 flex flex-wrap items-center gap-2">
                      <p className="text-sm text-destructive">{note.error}</p>
                      <Button type="button" size="sm" variant="outline" onClick={() => fileNote(note.body, note.id)}>
                        Try again
                      </Button>
                    </div>
                  )}
                </li>
              ))}
            </ol>
          </div>

          <form
            className="border-t bg-card px-4 py-3 md:px-6"
            onSubmit={(event) => {
              event.preventDefault()
              if (!byline.trim()) return
              fileNote(draft)
              composer.current?.focus()
            }}
          >
            <label className="flex flex-col gap-2">
              <span className="font-mono text-[11px] tracking-wide text-muted-foreground uppercase">
                Note {channel ? `for ${channel.name}` : ''}
              </span>
              <Textarea
                ref={composer}
                value={draft}
                rows={3}
                maxLength={4000}
                placeholder={byline.trim() ? 'What does the desk need to know?' : 'Add a byline first, then file the note.'}
                disabled={!channel}
                onChange={(event) => setDraft(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key === 'Enter' && !event.shiftKey) {
                    event.preventDefault()
                    if (byline.trim()) fileNote(draft)
                  }
                }}
              />
            </label>
            <div className="mt-2 flex items-center justify-between gap-3">
              <p className="text-sm text-muted-foreground">
                {link === 'live'
                  ? 'Enter files it. Shift+Enter starts a new line.'
                  : 'The wire is down. Enter keeps the note on your spike and files it when the link returns.'}
              </p>
              <Button type="submit" disabled={!channel || !byline.trim() || !draft.trim()}>
                File note
              </Button>
            </div>
          </form>
        </main>
      </div>
    </div>
  )
}
