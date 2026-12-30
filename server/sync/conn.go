package sync

import (
	"encoding/json"
	"strconv"
	gosync "sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/pocketbase/core"
)

// maxMessage is the largest message a client may send, in bytes; a connection
// that sends more is closed. The hello names it, so that the client does not send one.
const maxMessage = 1 << 20

// conn is one WebSocket connection. login, subs and closed are owned by the loop,
// joins by presence.mu. The loop and presence put frames into send; only the
// loop closes it.
type conn struct {
	id     uint64
	user   string // the user and auth collection never change; login can
	coll   string
	login  *login
	ws     *websocket.Conn
	send   *sendQueue
	subs   map[string]*connSub
	closed bool
	joins  map[string]*member // presence joins by client id; nil until the first
	ping   *time.Timer        // heartbeat; nil with Options.Ping < 0

	slots chan struct{} // Options.QueueCalls: one element for each of its calls in the writer's queue; nil without

	expelled atomic.Bool // the login has ended: the reader ignores what still arrives
}

// message is one outgoing WebSocket message, in pieces. Several messages may share a piece.
type message [][]byte

func (m message) len() (n int) {
	for _, p := range m {
		n += len(p)
	}
	return n
}

func (m message) write(ws *websocket.Conn) error {
	if len(m) == 1 {
		return ws.WriteMessage(websocket.TextMessage, m[0])
	}
	w, err := ws.NextWriter(websocket.TextMessage)
	if err != nil {
		return err
	}
	for _, p := range m {
		if _, err := w.Write(p); err != nil {
			return err
		}
	}
	return w.Close()
}

// sendQueue holds a connection's outgoing frames: filled by the loop and by
// presence, emptied by the connection's writer. It grows with the backlog; a channel sized for
// the largest allowed backlog costs 24 KB per connection at the default of
// 1024 frames, most of the memory of an idle connection.
type sendQueue struct {
	mu     gosync.Mutex
	q      []message
	closed bool
	unsent *unsent
	wake   chan struct{} // capacity 1: something to take, or closed
}

func newSendQueue(u *unsent) *sendQueue { return &sendQueue{unsent: u, wake: make(chan struct{}, 1)} }

// unsent counts the frames that wait for a connection's writer or are being
// written (Options.SendWait). While most of the last iteration's are, another
// iteration would only put more frames in front of the same sockets. One that starts
// a little later has the changes of more writes in one frame per connection.
type unsent struct {
	n     atomic.Int64
	few   atomic.Int64  // go on when no more than this are left
	fewer chan struct{} // capacity 1
}

func (u *unsent) add(d int) {
	if n := u.n.Add(int64(d)); d < 0 && n <= u.few.Load() {
		select {
		case u.fewer <- struct{}{}:
		default:
		}
	}
}

// mark is called before an iteration sends its frames.
func (u *unsent) mark(frames int) { u.few.Store(int64(frames / 8)) }

func (u *unsent) wait(most time.Duration) {
	if most <= 0 || u.n.Load() <= u.few.Load() {
		return
	}
	t := time.NewTimer(most) // clients that do not read must not stop the loop
	defer t.Stop()
	for u.n.Load() > u.few.Load() {
		select {
		case <-u.fewer:
		case <-t.C:
			return
		}
	}
}

func (s *sendQueue) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// put queues a frame; false when max frames are already waiting. A closed
// queue discards it (presence can send while the loop drops the connection).
func (s *sendQueue) put(msg message, max int) bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return true
	}
	if len(s.q) >= max {
		s.mu.Unlock()
		return false
	}
	s.q = append(s.q, msg)
	s.unsent.add(1)
	s.mu.Unlock()
	s.signal()
	return true
}

func (s *sendQueue) close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.signal()
}

// take waits for frames and returns all that are queued; ok is false once
// the queue is closed and empty.
func (s *sendQueue) take() (msgs []message, ok bool) {
	for {
		s.mu.Lock()
		msgs, s.q = s.q, nil
		closed := s.closed
		s.mu.Unlock()
		if len(msgs) > 0 {
			return msgs, true
		}
		if closed {
			return nil, false
		}
		<-s.wake
	}
}

func (c *conn) closeNow() { _ = c.ws.Close() }

var upgrader = websocket.Upgrader{
	ReadBufferSize:    4096,
	WriteBufferSize:   16384,
	WriteBufferPool:   &gosync.Pool{}, // a write buffer only while a frame is being written
	EnableCompression: false,          // no permessage-deflate
}

type inMsg struct {
	T     string          `json:"t"`
	Token string          `json:"token"`
	ID    string          `json:"id"`
	Q     string          `json:"q"`
	M     string          `json:"m"`
	Args  json.RawMessage `json:"args"` // decoded by the registration (typed.go)
	Since *uint64         `json:"since"`

	P     string          `json:"p"`     // pjoin
	State json.RawMessage `json:"state"` // pjoin, pset
}

func protoErr(code, msg string) []byte {
	return []byte(`{"t":"err","code":` + jq(code) + `,"message":` + jq(msg) + `}`)
}

// HandleWS serves the sync protocol on a WebSocket.
func (e *Engine) HandleWS(re *core.RequestEvent) error {
	ws, err := e.upgrader.Upgrade(re.Response, re.Request, nil)
	if err != nil {
		return nil // the upgrader has answered
	}
	if !e.guard("a connection's start", func() { e.accept(ws) }) {
		ws.Close()
	}
	return nil
}

// accept authenticates a new connection and starts it.
func (e *Engine) accept(ws *websocket.Conn) {
	// The HTTP server's read/write deadlines stay on a hijacked connection.
	_ = ws.NetConn().SetDeadline(time.Time{})
	ws.SetReadLimit(maxMessage)

	// The first message must authenticate.
	_ = ws.SetReadDeadline(time.Now().Add(30 * time.Second))
	var m inMsg
	_, data, err := ws.ReadMessage()
	if err == nil {
		err = json.Unmarshal(data, &m)
	}
	if err != nil || m.T != "auth" {
		_ = ws.WriteMessage(websocket.TextMessage, protoErr("proto", "expected auth"))
		ws.Close()
		return
	}
	l, err := e.login(m.Token)
	if err != nil {
		_ = ws.WriteMessage(websocket.TextMessage, protoErr("auth", err.Error()))
		ws.Close()
		return
	}
	_ = ws.SetReadDeadline(time.Time{})
	c := &conn{id: e.connSeq.Add(1), user: l.user, coll: l.coll, login: l, ws: ws,
		send: newSendQueue(&e.unsent), subs: map[string]*connSub{}}
	if e.writer != nil && e.opts.QueueCalls > 0 {
		c.slots = make(chan struct{}, e.opts.QueueCalls)
	}
	hello := `{"t":"hello","user":` + jq(c.user) + `,"build":` + jq(e.opts.Build) + `,"max":` + strconv.Itoa(maxMessage) + `}`
	if err := ws.WriteMessage(websocket.TextMessage, []byte(hello)); err != nil {
		ws.Close()
		return
	}
	go e.write(c)
	e.push(request{kind: reqConn, c: c})
	e.startHeartbeat(c)
	// The connection is hijacked, so the handler can return: reading on a
	// new goroutine frees this one's stack (the HTTP server and PocketBase's
	// middleware chain, tens of KB per connection) for the connection's life.
	go e.read(c)
}

// startHeartbeat pings the connection every Options.Ping. A connection that
// is alive answers; one that has sent nothing for 2*Ping+5s runs into its read
// deadline, which ends the reader and so drops it like any closed connection.
func (e *Engine) startHeartbeat(c *conn) {
	if e.opts.Ping < 0 {
		return
	}
	c.ws.SetPongHandler(func(string) error { e.alive(c); return nil })
	pong := c.ws.PingHandler()
	c.ws.SetPingHandler(func(s string) error { e.alive(c); return pong(s) })
	// Created stopped, so that c.ping is set before the function can run.
	c.ping = time.AfterFunc(time.Hour, func() {
		ok := e.guard("a heartbeat", func() {
			// WriteControl may run concurrently with the writer. An error means
			// the connection is closed or stuck: the reader or the writer ends it.
			if c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second)) == nil {
				c.ping.Reset(e.opts.Ping)
			}
		})
		if !ok {
			c.closeNow()
		}
	})
	c.ping.Reset(e.opts.Ping)
}

// alive extends the read deadline (called on the reader goroutine only).
func (e *Engine) alive(c *conn) {
	if e.opts.Ping > 0 {
		_ = c.ws.SetReadDeadline(time.Now().Add(2*e.opts.Ping + 5*time.Second))
	}
}

// read handles a connection's messages until it closes, then cleans up after it.
func (e *Engine) read(c *conn) {
	e.guard("a connection's reader", func() { e.readAll(c) })
	c.closeNow()
	if c.ping != nil {
		c.ping.Stop()
	}
	e.guard("presence", func() { e.presence.drop(c) })
	e.push(request{kind: reqGone, c: c})
}

func (e *Engine) readAll(c *conn) {
	exp := c.login.exp // the reader's copy: a call must not wait for the sweep to be refused
	for {
		e.alive(c)
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		if c.expelled.Load() {
			continue // until the writer has sent the error and closed the socket
		}
		var m inMsg
		if err := json.Unmarshal(data, &m); err != nil {
			e.push(request{kind: reqRaw, c: c, msg: protoErr("proto", "bad json")})
			continue
		}
		if m.T != "auth" && !exp.IsZero() && !time.Now().Before(exp) {
			e.refuse(c, msgExpired)
			continue
		}
		switch m.T {
		case "auth":
			exp = e.reauth(c, m.Token)
		case "sub":
			e.push(request{kind: reqSub, c: c, id: m.ID, query: m.Q, args: m.Args, since: m.Since})
		case "unsub":
			e.push(request{kind: reqUnsub, c: c, id: m.ID})
		case "call":
			// Inline, not in a goroutine: calls from one connection run in the
			// order they were sent (as Meteor does), at the cost of not reading
			// that connection's next message until the method returns, or with
			// Options.QueueCalls until few enough of them are waiting.
			e.call(c, m.ID, m.M, m.Args)
		case "pjoin": // inline as well: a pset after it finds the join
			e.presence.join(c, m.ID, m.P, m.Args, m.State)
		case "pset":
			e.presence.set(c, m.ID, m.State)
		case "pleave":
			e.presence.leave(c, m.ID)
		default:
			e.push(request{kind: reqRaw, c: c, msg: protoErr("proto", "unknown message type "+jq(m.T))})
		}
	}
}

// write sends queued frames until the loop closes the queue. If it ends
// earlier, closing the socket ends the reader, and that the connection.
func (e *Engine) write(c *conn) {
	ok := e.guard("a connection's writer", c.writeAll)
	c.closeNow()
	if !ok && c.send != nil {
		e.guard("the end of a connection's writer", c.discard)
	}
}

// discard empties the queue until the loop drops the connection.
func (c *conn) discard() {
	for {
		msgs, ok := c.send.take()
		if !ok {
			return
		}
		c.send.unsent.add(-len(msgs))
	}
}

func (c *conn) writeAll() {
	for open := true; ; {
		msgs, ok := c.send.take()
		if !ok {
			return
		}
		open = c.writeSome(msgs, open)
	}
}

// writeSome sends messages, or discards them once the socket is closed.
func (c *conn) writeSome(msgs []message, open bool) bool {
	defer c.send.unsent.add(-len(msgs))
	for _, msg := range msgs {
		if !open {
			break
		}
		_ = c.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if err := msg.write(c.ws); err != nil {
			c.ws.Close()
			open = false
		}
	}
	return open
}
