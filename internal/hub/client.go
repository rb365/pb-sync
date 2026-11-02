package hub

import (
	"context"
	"sync"
	"time"

	"github.com/coder/websocket"

	"sable/internal/wire"
)

// originRemote marks updates applied from a socket so a future OnUpdate
// hook can tell them from server-local edits. Peers receive the original
// client bytes, not a re-encode, so JS key order is preserved.
var originRemote = struct{}{}

const sendQueue = 64

type sub struct {
	raw      string
	readOnly bool
	owned    map[uint64]struct{}
}

type client struct {
	ws        *websocket.Conn
	send      chan []byte
	hocus     bool
	forceRead bool
	primary   string

	mu        sync.Mutex
	closed    bool
	token     string
	tokenSeen bool
	subs      map[string]*sub
	queue     map[string][][]byte

	writeMu sync.Mutex
}

func newClient(ws *websocket.Conn, hocus bool, token string, forceRead bool) *client {
	return &client{
		ws:        ws,
		send:      make(chan []byte, sendQueue),
		hocus:     hocus,
		forceRead: forceRead,
		token:     token,
		subs:      map[string]*sub{},
		queue:     map[string][][]byte{},
	}
}

func (c *client) writeLoop() {
	defer c.shutdown(websocket.StatusGoingAway, "")
	for msg := range c.send {
		if err := c.writeRaw(msg); err != nil {
			return
		}
	}
}

func (c *client) writeRaw(b []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return c.ws.Write(ctx, websocket.MessageBinary, b)
}

func (c *client) enqueue(b []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	select {
	case c.send <- b:
		return true
	default:
		return false
	}
}

func (c *client) shutdown(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	close(c.send)
	c.mu.Unlock()
	// Close waits for the peer's handshake and for the read goroutine.
	// The read goroutine is often the caller, or it is blocked in Read
	// holding the read lock, so a synchronous Close stalls disconnect
	// for the library's 5s+15s timeouts. Write the code in the background
	// and force the socket shut if the handshake doesn't finish.
	go func() {
		done := make(chan struct{})
		go func() {
			_ = c.ws.Close(code, reason)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			_ = c.ws.CloseNow()
		}
	}()
}

func (c *client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *client) setToken(tok string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tokenSeen = true
	if tok != "" {
		c.token = tok
	}
}

func (c *client) authState() (token string, seen bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.token, c.tokenSeen
}

func (c *client) hasSub(doc string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.subs[doc]
	return ok
}

func (c *client) rawOf(doc string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.subs[doc]
	if !ok {
		return "", false
	}
	return s.raw, true
}

func (c *client) readOnly(doc string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.subs[doc]
	return s != nil && s.readOnly
}

func (c *client) addSub(doc, raw string, readOnly bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.subs[doc]; ok {
		if raw != "" {
			c.subs[doc].raw = raw
		}
		return false
	}
	c.subs[doc] = &sub{raw: raw, readOnly: readOnly, owned: map[uint64]struct{}{}}
	return true
}

func (c *client) addOwned(doc string, ids []uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.subs[doc]
	if s == nil {
		return
	}
	for _, id := range ids {
		s.owned[id] = struct{}{}
	}
}

func (c *client) takeSub(doc string) map[uint64]struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.subs[doc]
	delete(c.subs, doc)
	if s == nil {
		return nil
	}
	return s.owned
}

func (c *client) docNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.subs))
	for name := range c.subs {
		out = append(out, name)
	}
	return out
}

func (c *client) queueFrame(doc string, frame []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queue[doc]) >= 8 {
		return
	}
	c.queue[doc] = append(c.queue[doc], frame)
}

func (c *client) drainQueue(doc string) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	q := c.queue[doc]
	delete(c.queue, doc)
	return q
}

func prefix(raw string, msg []byte) []byte { return wire.Prefix(raw, msg) }

func encodeAwareness(update []byte) []byte { return wire.EncodeAwareness(update) }

func encodeAwarenessNone() []byte { return wire.EncodeAwarenessNone() }

func encodePing() []byte { return wire.EncodePing() }
