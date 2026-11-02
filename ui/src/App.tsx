import { useEffect, useMemo, useRef, useState, type FormEvent, type ReactNode, type Ref } from 'react'
import { BookOpen, Lock, MessagesSquare, Plus, Unplug, Wifi } from 'lucide-react'
import * as Y from 'yjs'

import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Separator } from '@/components/ui/separator'
import { Textarea } from '@/components/ui/textarea'
import { cn } from 'cn'
import {
  addChannel,
  colorFor,
  readChannels,
  seedDirectory,
  seedWelcome,
  slugRoom,
  useYRoom,
  type Channel,
  type Peer,
} from '@/docs'
import { createPrivateDoc, pb, signIn, signUp } from '@/pb'

type Msg = { id?: string; author?: string; text?: string; ts?: number }

export default function App() {
  const [pen, setPen] = useState(() => localStorage.getItem('sable.pen') || 'Anonymous')
  const color = useMemo(() => {
    const saved = localStorage.getItem('sable.color')
    if (saved) return saved
    const next = colorFor(pen + crypto.randomUUID())
    localStorage.setItem('sable.color', next)
    return next
  }, [pen])
  const [, setAuthTick] = useState(0)
  const [navOpen, setNavOpen] = useState(false)
  const [selected, setSelected] = useState('general')
  const [creating, setCreating] = useState(false)
  const [accountOpen, setAccountOpen] = useState(false)

  useEffect(() => pb.authStore.onChange(() => setAuthTick((n) => n + 1), true), [])
  const token = pb.authStore.token
  const email = pb.authStore.record?.email ?? ''
  const signedIn = pb.authStore.isValid

  const directory = useYRoom('directory', token)
  const channels = readChannels(directory.doc)
  useEffect(() => {
    if (directory.doc && directory.idbSynced) seedDirectory(directory.doc)
  }, [directory.doc, directory.idbSynced, directory.rev])

  const active = channels.find((c) => c.id === selected) ?? channels[0]
  const room = useYRoom(active?.doc ?? null, token)

  useEffect(() => {
    if (!room.provider) return
    room.provider.awareness.setLocalStateField('user', {
      name: pen || 'Anonymous',
      color,
    })
    if (active?.kind !== 'wiki') room.provider.awareness.setLocalStateField('cursor', null)
  }, [room.provider, pen, color, active?.kind])

  function publishCursor(cursor: { field: 'title' | 'body'; index: number }) {
    room.provider?.awareness.setLocalStateField('cursor', cursor)
  }

  useEffect(() => {
    if (active?.doc === 'wiki/welcome' && room.doc && room.idbSynced) seedWelcome(room.doc)
  }, [active?.doc, room.doc, room.idbSynced, room.rev])

  function choose(id: string) {
    setSelected(id)
    setNavOpen(false)
  }

  return (
    <div className="flex h-svh bg-background text-foreground">
      {navOpen && (
        <button
          className="fixed inset-0 z-20 bg-[#1c1915]/30 md:hidden"
          aria-label="Close channel list"
          onClick={() => setNavOpen(false)}
        />
      )}
      <aside
        className={cn(
          'z-30 w-[280px] shrink-0 flex-col border-r border-border bg-card md:static md:flex',
          navOpen ? 'fixed inset-y-0 left-0 flex shadow-xl' : 'hidden',
        )}
      >
        <div className="px-4 pt-5 pb-3">
          <div className="font-heading text-[1.7rem] leading-none tracking-tight text-[#c24b2c]">
            Sable
          </div>
          <p className="mt-2 text-xs leading-relaxed text-muted-foreground">
            Yjs documents on a PocketBase socket. Two tabs meet through the server, not BroadcastChannel.
          </p>
        </div>
        <div className="px-4 pb-3">
          <Label htmlFor="pen" className="text-xs text-muted-foreground">
            Pen name
          </Label>
          <Input
            id="pen"
            className="mt-1.5 bg-background"
            value={pen}
            maxLength={40}
            onChange={(e) => {
              setPen(e.target.value)
              localStorage.setItem('sable.pen', e.target.value)
            }}
          />
        </div>
        <Separator />
        <ScrollArea className="min-h-0 flex-1">
          <ChannelList
            channels={channels}
            activeId={active?.id}
            onChoose={choose}
          />
        </ScrollArea>
        <div className="space-y-2 border-t border-border p-3">
          <Button variant="outline" className="w-full" onClick={() => setCreating(true)}>
            <Plus />
            New room
          </Button>
          {signedIn ? (
            <div className="flex items-center justify-between gap-2 px-1 text-xs text-muted-foreground">
              <span className="truncate">{email}</span>
              <button className="shrink-0 underline-offset-2 hover:underline" onClick={() => pb.authStore.clear()}>
                Sign out
              </button>
            </div>
          ) : (
            <Button variant="secondary" className="w-full" onClick={() => setAccountOpen(true)}>
              Sign in
            </Button>
          )}
        </div>
      </aside>

      <main className="flex min-w-0 flex-1 flex-col">
        <header className="flex items-center gap-2 border-b border-border px-3 py-2 md:px-5">
          <Button variant="outline" size="sm" className="md:hidden" onClick={() => setNavOpen(true)}>
            Rooms
          </Button>
          <div className="min-w-0 flex-1">
            <div className="flex items-center gap-2">
              <h1 className="truncate font-heading text-xl leading-none">{active?.name ?? 'Opening…'}</h1>
              {active?.private && (
                <Badge variant="outline">
                  <Lock />
                  Private
                </Badge>
              )}
            </div>
            <p className="mt-1 truncate text-xs text-muted-foreground">
              {active ? active.doc : 'directory'} · {statusLabel(room)}
            </p>
          </div>
          <Peers peers={room.peers} />
          {room.held || room.status !== 'connected' ? (
            <Button size="sm" onClick={room.reconnect} disabled={!room.provider || Boolean(room.closed)}>
              <Wifi />
              Reconnect
            </Button>
          ) : (
            <Button size="sm" variant="outline" onClick={room.drop}>
              <Unplug />
              Drop socket
            </Button>
          )}
        </header>

        {room.closed && (
          <Banner>
            The server closed this room ({room.closed}). Private rooms need the PocketBase account that owns them.
            {signedIn ? '' : ' Sign in, then reopen the room.'}
          </Banner>
        )}
        {!room.closed && room.held && (
          <Banner>
            Socket dropped. What you type now stays in this tab and in IndexedDB. The other tab will not see it until you reconnect.
          </Banner>
        )}

        {active?.kind === 'wiki' && room.doc ? (
          <Wiki doc={room.doc} peers={room.peers} rev={room.rev} onCursor={publishCursor} />
        ) : active?.kind === 'chat' && room.doc ? (
          <Chat doc={room.doc} pen={pen || 'Anonymous'} rev={room.rev} ready={room.idbSynced} />
        ) : (
          <div className="grid flex-1 place-items-center text-sm text-muted-foreground">Opening the document…</div>
        )}
        <StorageLine docName={active?.doc ?? null} rev={room.rev} />
      </main>

      <CreateDialog
        open={creating}
        signedIn={signedIn}
        onClose={() => setCreating(false)}
        onNeedAuth={() => {
          setCreating(false)
          setAccountOpen(true)
        }}
        onCreate={async (name, kind, isPrivate) => {
          if (!directory.doc) return 'The directory is not open yet.'
          const { id, doc } = slugRoom(kind, name)
          if (isPrivate) {
            const saved = await createPrivateDoc(doc)
            if (!saved.ok) return saved.message
          }
          const channel: Channel = {
            id,
            name,
            kind,
            doc,
            created: Date.now(),
            private: isPrivate,
          }
          addChannel(directory.doc, channel)
          setSelected(id)
          setCreating(false)
          setNavOpen(false)
          return null
        }}
      />
      <AccountDialog open={accountOpen} onClose={() => setAccountOpen(false)} />
    </div>
  )
}

function statusLabel(room: ReturnType<typeof useYRoom>): string {
  if (room.closed) return 'closed'
  if (room.held) return 'offline, local document only'
  if (room.status === 'connecting') return 'connecting'
  if (!room.synced) return 'catching up'
  return room.idbSynced ? 'live' : 'live, loading local cache'
}

function ChannelList({
  channels,
  activeId,
  onChoose,
}: {
  channels: Channel[]
  activeId?: string
  onChoose: (id: string) => void
}) {
  const chats = channels.filter((c) => c.kind === 'chat')
  const pages = channels.filter((c) => c.kind === 'wiki')
  return (
    <div className="px-2 py-3">
      <Group label="Chats" channels={chats} activeId={activeId} onChoose={onChoose} />
      <Group label="Pages" channels={pages} activeId={activeId} onChoose={onChoose} />
      {channels.length === 0 && (
        <p className="px-2 text-sm text-muted-foreground">Waiting for the directory document.</p>
      )}
    </div>
  )
}

function Group({
  label,
  channels,
  activeId,
  onChoose,
}: {
  label: string
  channels: Channel[]
  activeId?: string
  onChoose: (id: string) => void
}) {
  if (channels.length === 0) return null
  return (
    <div className="mb-3">
      <div className="px-2 pb-1 text-[11px] font-medium tracking-wide text-muted-foreground uppercase">{label}</div>
      {channels.map((channel) => (
        <button
          key={channel.id}
          onClick={() => onChoose(channel.id)}
          className={cn(
            'flex w-full items-center gap-2 rounded-lg px-2 py-1.5 text-left text-sm',
            channel.id === activeId ? 'bg-[#f3e6d4] text-foreground' : 'hover:bg-muted',
          )}
        >
          {channel.kind === 'wiki' ? <BookOpen className="size-3.5 opacity-70" /> : <MessagesSquare className="size-3.5 opacity-70" />}
          <span className="min-w-0 flex-1 truncate">{channel.name}</span>
          {channel.private && <Lock className="size-3 opacity-60" />}
        </button>
      ))}
    </div>
  )
}

function Peers({ peers }: { peers: Peer[] }) {
  const others = peers.filter((p) => !p.self)
  if (others.length === 0) return null
  return (
    <div className="hidden items-center gap-1 sm:flex">
      {others.slice(0, 4).map((peer) => (
        <span
          key={peer.clientID}
          title={peer.cursor ? `${peer.name} · cursor ${peer.cursor.index}` : peer.name}
          className="rounded-full px-2 py-0.5 text-xs text-white"
          style={{ background: peer.color }}
        >
          {peer.name}
        </span>
      ))}
    </div>
  )
}

function Banner({ children }: { children: ReactNode }) {
  return <div className="border-b border-[#e7c7b6] bg-[#fde8df] px-4 py-2 text-sm text-[#6a2c1c]">{children}</div>
}

function Chat({ doc, pen, rev, ready }: { doc: Y.Doc; pen: string; rev: number; ready: boolean }) {
  const messages = doc.getArray<Msg>('messages')
  const all = messages.toJSON() as Msg[]
  const [limit, setLimit] = useState(200)
  const [draft, setDraft] = useState('')
  const scroller = useRef<HTMLDivElement>(null)
  const stick = useRef(true)
  const hidden = Math.max(0, all.length - limit)
  const visible = all.slice(hidden)

  useEffect(() => {
    const el = scroller.current
    if (!el || !stick.current) return
    el.scrollTop = el.scrollHeight
  }, [visible.length, rev])

  function send() {
    const text = draft.trim()
    if (!text) return
    messages.push([{ id: crypto.randomUUID(), author: pen, text, ts: Date.now() }])
    setDraft('')
    stick.current = true
  }

  return (
    <>
      <div
        ref={scroller}
        className="min-h-0 flex-1 overflow-y-auto px-4 py-4 md:px-8"
        onScroll={() => {
          const el = scroller.current
          if (!el) return
          stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 80
        }}
      >
        <div className="mx-auto flex max-w-2xl flex-col gap-4">
          {hidden > 0 && (
            <Button
              variant="outline"
              size="sm"
              className="self-center"
              onClick={() => {
                stick.current = false
                setLimit((n) => n + 200)
              }}
            >
              Show earlier ({hidden} more)
            </Button>
          )}
          {visible.length === 0 && ready && (
            <div className="rounded-xl border border-dashed border-border bg-card px-4 py-6 text-sm leading-relaxed text-muted-foreground">
              General is a Y.Array on <code className="text-foreground">chat/general</code>. Open another tab, send a line,
              and it should appear there at once. Yjs ships the whole document, so this list paints the latest {limit} messages
              and leaves the rest one click away.
            </div>
          )}
          {visible.map((msg, i) => (
            <article key={msg.id || `${hidden + i}`} className="text-sm">
              <div className="flex items-baseline gap-2">
                <span className="font-medium" style={{ color: colorFor(msg.author || 'Anonymous') }}>
                  {msg.author || 'Anonymous'}
                </span>
                <time className="text-[11px] text-muted-foreground">{formatTs(msg.ts)}</time>
              </div>
              <p className="mt-0.5 whitespace-pre-wrap text-[15px] leading-relaxed">{msg.text}</p>
            </article>
          ))}
        </div>
      </div>
      <form
        className="border-t border-border px-4 py-3 md:px-8"
        onSubmit={(e) => {
          e.preventDefault()
          send()
        }}
      >
        <div className="mx-auto flex max-w-2xl items-end gap-2">
          <Textarea
            value={draft}
            rows={2}
            placeholder="Write something. It is in the document before the socket even acknowledges it."
            className="field-sizing-fixed min-h-16 bg-card"
            onChange={(e) => setDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' && !e.shiftKey) {
                e.preventDefault()
                send()
              }
            }}
          />
          <Button type="submit" disabled={!draft.trim()}>
            Send
          </Button>
        </div>
      </form>
    </>
  )
}

function Wiki({
  doc,
  peers,
  rev,
  onCursor,
}: {
  doc: Y.Doc
  peers: Peer[]
  rev: number
  onCursor: (cursor: { field: 'title' | 'body'; index: number }) => void
}) {
  const title = doc.getText('title')
  const body = doc.getText('body')
  const remote = peers.filter((p) => !p.self && p.cursor)
  return (
    <div className="min-h-0 flex-1 overflow-y-auto px-4 py-6 md:px-10">
      <div className="mx-auto max-w-2xl">
        {remote.length > 0 && (
          <div className="mb-4 flex flex-wrap gap-2 text-xs">
            {remote.map((peer) => (
              <span key={peer.clientID} className="rounded-full bg-card px-2 py-1 ring-1 ring-border">
                <span className="mr-1 inline-block size-2 rounded-full" style={{ background: peer.color }} />
                {peer.name}
                {peer.cursor ? ` · ${peer.cursor.field} ${peer.cursor.index}` : ''}
              </span>
            ))}
          </div>
        )}
        <YTextField
          text={title}
          rev={rev}
          field="title"
          onCursor={onCursor}
          className="font-heading w-full border-0 bg-transparent px-0 text-4xl leading-tight shadow-none focus-visible:ring-0"
          placeholder="Untitled page"
          singleLine
        />
        <YTextField
          text={body}
          rev={rev}
          field="body"
          onCursor={onCursor}
          className="field-sizing-fixed mt-4 min-h-[55vh] bg-card text-[15px] leading-7"
          placeholder="Start the page."
        />
      </div>
    </div>
  )
}

function YTextField({
  text,
  rev,
  field,
  onCursor,
  className,
  placeholder,
  singleLine,
}: {
  text: Y.Text
  rev: number
  field: 'title' | 'body'
  onCursor: (cursor: { field: 'title' | 'body'; index: number }) => void
  className?: string
  placeholder?: string
  singleLine?: boolean
}) {
  const ref = useRef<HTMLTextAreaElement | HTMLInputElement>(null)
  const writing = useRef(false)

  useEffect(() => {
    const el = ref.current
    if (!el || writing.current) return
    const next = text.toString()
    if (el.value === next) return
    const start = el.selectionStart ?? next.length
    const end = el.selectionEnd ?? start
    const prev = el.value
    el.value = next
    const delta = next.length - prev.length
    const caret = start <= commonPrefix(prev, next) ? start : Math.max(0, Math.min(next.length, start + delta))
    const caretEnd = end <= commonPrefix(prev, next) ? end : Math.max(0, Math.min(next.length, end + delta))
    try {
      el.setSelectionRange(caret, caretEnd)
    } catch {
      /* input types that reject a range */
    }
  }, [text, rev])

  function publishCursor() {
    const el = ref.current
    if (!el) return
    onCursor({ field, index: el.selectionStart ?? 0 })
  }

  function applyInput(value: string) {
    const current = text.toString()
    if (value === current) return
    let i = 0
    while (i < value.length && i < current.length && value[i] === current[i]) i++
    let j = 0
    while (
      j < value.length - i &&
      j < current.length - i &&
      value[value.length - 1 - j] === current[current.length - 1 - j]
    ) {
      j++
    }
    writing.current = true
    text.doc?.transact(() => {
      const remove = current.length - i - j
      if (remove > 0) text.delete(i, remove)
      const insert = value.slice(i, value.length - j)
      if (insert) text.insert(i, insert)
    })
    writing.current = false
  }

  const shared = {
    ref: ref as Ref<HTMLTextAreaElement & HTMLInputElement>,
    className,
    placeholder,
    defaultValue: text.toString(),
    onInput: (e: FormEvent<HTMLTextAreaElement | HTMLInputElement>) => {
      applyInput(e.currentTarget.value)
      onCursor({ field, index: e.currentTarget.selectionStart ?? e.currentTarget.value.length })
    },
    onKeyUp: publishCursor,
    onClick: publishCursor,
    onSelect: publishCursor,
  }

  return singleLine ? <Input {...shared} /> : <Textarea {...shared} />
}

function commonPrefix(a: string, b: string): number {
  let i = 0
  const n = Math.min(a.length, b.length)
  while (i < n && a[i] === b[i]) i++
  return i
}

function StorageLine({ docName, rev }: { docName: string | null; rev: number }) {
  const [line, setLine] = useState('')
  useEffect(() => {
    if (!docName) return
    let stop = false
    const load = async () => {
      try {
        const res = await fetch(`/api/yjs/storage?doc=${encodeURIComponent(docName)}`)
        if (!res.ok || stop) return
        const body = (await res.json()) as { updates: number; bytes: number }
        const noun = body.updates === 1 ? 'stored update' : 'stored updates'
        setLine(`${formatBytes(body.bytes)} · ${body.updates} ${noun}`)
      } catch {
        /* the document view still works if stats are unreachable */
      }
    }
    void load()
    const timer = setInterval(load, 3000)
    return () => {
      stop = true
      clearInterval(timer)
    }
  }, [docName, rev])
  if (!line) return null
  return (
    <div className="border-t border-border px-4 py-1.5 text-[11px] text-muted-foreground md:px-5">
      SQLite {line}. Compaction folds the log into one snapshot every 32 updates.
    </div>
  )
}

function CreateDialog({
  open,
  signedIn,
  onClose,
  onNeedAuth,
  onCreate,
}: {
  open: boolean
  signedIn: boolean
  onClose: () => void
  onNeedAuth: () => void
  onCreate: (name: string, kind: 'chat' | 'wiki', isPrivate: boolean) => Promise<string | null>
}) {
  const [name, setName] = useState('')
  const [kind, setKind] = useState<'chat' | 'wiki'>('chat')
  const [isPrivate, setIsPrivate] = useState(false)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  async function submit() {
    if (!name.trim()) {
      setError('Give the room a name.')
      return
    }
    if (isPrivate && !signedIn) {
      onNeedAuth()
      return
    }
    setBusy(true)
    setError('')
    const message = await onCreate(name.trim(), kind, isPrivate)
    setBusy(false)
    if (message) setError(message)
    else setName('')
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !next && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>New room</DialogTitle>
          <DialogDescription>
            A chat is a Y.Array of messages. A page is a Y.Text. Private rooms get a PocketBase membership row; everyone else is refused before any bytes are sent.
          </DialogDescription>
        </DialogHeader>
        <div className="space-y-3">
          <div>
            <Label htmlFor="room-name">Name</Label>
            <Input id="room-name" className="mt-1.5" value={name} onChange={(e) => setName(e.target.value)} />
          </div>
          <div className="flex gap-2">
            <Button type="button" variant={kind === 'chat' ? 'default' : 'outline'} onClick={() => setKind('chat')}>
              Chat
            </Button>
            <Button type="button" variant={kind === 'wiki' ? 'default' : 'outline'} onClick={() => setKind('wiki')}>
              Page
            </Button>
          </div>
          <label className="flex items-center gap-2 text-sm">
            <input type="checkbox" checked={isPrivate} onChange={(e) => setIsPrivate(e.target.checked)} />
            Private, owner only
          </label>
          {error && <p className="text-sm text-destructive">{error}</p>}
        </div>
        <DialogFooter>
          <Button onClick={() => void submit()} disabled={busy}>
            {busy ? 'Creating…' : 'Create'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

function AccountDialog({ open, onClose }: { open: boolean; onClose: () => void }) {
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  async function run(mode: 'in' | 'up') {
    setBusy(true)
    setError('')
    const result = mode === 'in' ? await signIn(email, password) : await signUp(email, password)
    setBusy(false)
    if (!result.ok) setError(result.message)
    else onClose()
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !next && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>PocketBase account</DialogTitle>
          <DialogDescription>
            Public rooms stay open. A private room checks this token before the sync handshake.
          </DialogDescription>
        </DialogHeader>
        <div className="space-y-3">
          <div>
            <Label htmlFor="email">Email</Label>
            <Input id="email" type="email" className="mt-1.5" value={email} onChange={(e) => setEmail(e.target.value)} />
          </div>
          <div>
            <Label htmlFor="password">Password</Label>
            <Input
              id="password"
              type="password"
              className="mt-1.5"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          </div>
          {error && <p className="text-sm text-destructive">{error}</p>}
        </div>
        <DialogFooter>
          <Button variant="outline" disabled={busy} onClick={() => void run('up')}>
            Create account
          </Button>
          <Button disabled={busy} onClick={() => void run('in')}>
            Sign in
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

function formatTs(ts?: number): string {
  if (!ts) return ''
  return new Date(ts).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })
}

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`
  return `${(n / 1024 / 1024).toFixed(1)} MB`
}
