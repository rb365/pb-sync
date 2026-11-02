package hub

import (
	"bytes"
	"context"
	"log"
	"net/http"
	"time"

	"github.com/Deln0r/ygo"
	"github.com/coder/websocket"

	"sable/internal/wire"
)

func clearDeadlines(w http.ResponseWriter) {
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})
}

func (h *Hub) accept(w http.ResponseWriter, r *http.Request) (*websocket.Conn, error) {
	clearDeadlines(w)
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns:  h.origins,
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(h.readLimit)
	clearDeadlines(w)
	return conn, nil
}

// ServeYWebsocket speaks stock y-websocket 3.x. The document name is the
// path under /yjs/, and the PocketBase auth token is ?token= or a bearer
// header. Authorization finishes before any document byte is written.
func (h *Hub) ServeYWebsocket(w http.ResponseWriter, r *http.Request) {
	doc, err := ywsDocName(r)
	if err != nil {
		http.Error(w, "bad document name", http.StatusBadRequest)
		return
	}
	conn, err := h.accept(w, r)
	if err != nil {
		return
	}
	c := newClient(conn, false, tokenFromRequest(r), forceReadFromRequest(r))
	c.primary = doc
	go c.writeLoop()
	acc, aerr := h.authorize(doc, c.token, c.forceRead)
	if aerr != nil {
		log.Printf("sable: auth %s: %v", doc, aerr)
		c.shutdown(websocket.StatusInternalError, "auth failed")
		return
	}
	if !acc.Allow {
		h.deny(c, "", acc)
		return
	}
	if err := h.join(c, doc, "", acc); err != nil {
		log.Printf("sable: load %s: %v", doc, err)
		c.shutdown(websocket.StatusInternalError, "load failed")
		return
	}
	h.serveConn(c)
}

// ServeHocuspocus speaks @hocuspocus/provider 4.x. The URL is not the
// document name; each frame carries it. Auth is an in-band token message.
func (h *Hub) ServeHocuspocus(w http.ResponseWriter, r *http.Request) {
	conn, err := h.accept(w, r)
	if err != nil {
		return
	}
	c := newClient(conn, true, tokenFromRequest(r), forceReadFromRequest(r))
	go c.writeLoop()
	h.serveConn(c)
}

func (h *Hub) serveConn(c *client) {
	defer h.detachAll(c)
	defer c.shutdown(websocket.StatusNormalClosure, "")
	for {
		_, data, err := c.ws.Read(context.Background())
		if err != nil {
			return
		}
		frame := append([]byte(nil), data...)
		if c.hocus {
			h.handleHocus(c, frame)
		} else {
			h.handleYWS(c, frame)
		}
		if c.isClosed() {
			return
		}
	}
}

func (h *Hub) handleYWS(c *client, frame []byte) {
	rest := frame
	for len(rest) > 0 {
		msg, tail, err := wire.Decode(rest)
		if err != nil {
			c.shutdown(websocket.StatusProtocolError, "bad frame")
			return
		}
		h.onDocMessage(c, c.primary, "", msg)
		if c.isClosed() {
			return
		}
		if len(tail) == len(rest) {
			c.shutdown(websocket.StatusProtocolError, "bad frame")
			return
		}
		rest = tail
	}
}

func (h *Hub) handleHocus(c *client, frame []byte) {
	if pong, ok := wire.IsControl(frame); ok {
		if !pong {
			c.enqueue(wire.EncodePong())
		}
		return
	}
	raw, rest, err := wire.SplitPrefix(frame)
	if err != nil {
		c.shutdown(websocket.StatusProtocolError, "bad frame")
		return
	}
	doc, err := documentFromAddress(raw)
	if err != nil {
		c.shutdown(websocket.StatusPolicyViolation, "bad document name")
		return
	}
	msg, _, err := wire.Decode(rest)
	if err != nil {
		c.shutdown(websocket.StatusProtocolError, "bad frame")
		return
	}
	if msg.Type == wire.MsgAuth {
		h.onAuth(c, doc, raw, msg)
		return
	}
	if !c.hasSub(doc) {
		token, seen := c.authState()
		acc, aerr := h.authorize(doc, token, c.forceRead)
		if aerr != nil {
			log.Printf("sable: auth %s: %v", doc, aerr)
			c.shutdown(websocket.StatusInternalError, "auth failed")
			return
		}
		if !acc.Allow && acc.Code == 4401 && !seen {
			c.queueFrame(doc, frame)
			return
		}
		if !acc.Allow {
			h.deny(c, raw, acc)
			return
		}
		if err := h.join(c, doc, raw, acc); err != nil {
			log.Printf("sable: load %s: %v", doc, err)
			c.shutdown(websocket.StatusInternalError, "load failed")
			return
		}
	}
	h.onDocMessage(c, doc, raw, msg)
}

func (h *Hub) onAuth(c *client, doc, raw string, msg wire.Message) {
	if msg.AuthSub != wire.AuthToken {
		return
	}
	c.setToken(msg.Text)
	token, _ := c.authState()
	acc, err := h.authorize(doc, token, c.forceRead)
	if err != nil {
		log.Printf("sable: auth %s: %v", doc, err)
		c.shutdown(websocket.StatusInternalError, "auth failed")
		return
	}
	if !acc.Allow {
		h.deny(c, raw, acc)
		return
	}
	scope := wire.ScopeReadWrite
	if acc.ReadOnly {
		scope = wire.ScopeReadOnly
	}
	if err := c.writeRaw(wire.Prefix(raw, wire.EncodeAuth(wire.AuthAuthenticated, scope))); err != nil {
		c.shutdown(websocket.StatusGoingAway, "")
		return
	}
	if !c.hasSub(doc) {
		if err := h.join(c, doc, raw, acc); err != nil {
			log.Printf("sable: load %s: %v", doc, err)
			c.shutdown(websocket.StatusInternalError, "load failed")
			return
		}
	}
	for _, frame := range c.drainQueue(doc) {
		h.handleHocus(c, frame)
		if c.isClosed() {
			return
		}
	}
}

func (h *Hub) deny(c *client, raw string, acc Access) {
	code := acc.Code
	if code == 0 {
		code = 4401
	}
	reason := acc.Reason
	if reason == "" {
		reason = "unauthorized"
	}
	var frame []byte
	if c.hocus {
		frame = wire.Prefix(raw, wire.EncodeAuth(wire.AuthPermissionDenied, reason))
	} else {
		// y-protocols auth only defines permission-denied as subtype 0.
		frame = wire.EncodeAuth(0, reason)
	}
	_ = c.writeRaw(frame)
	c.shutdown(websocket.StatusCode(code), reason)
}

func (h *Hub) join(c *client, doc, raw string, acc Access) error {
	for attempt := 0; attempt < 3; attempt++ {
		r, err := h.getRoom(doc)
		if err != nil {
			return err
		}
		if !c.addSub(doc, raw, acc.ReadOnly) {
			return nil
		}
		r.mu.Lock()
		if r.evicted {
			r.mu.Unlock()
			c.takeSub(doc)
			continue
		}
		r.conns[c] = struct{}{}
		r.lastEmpty = time.Time{}
		step1 := wire.EncodeSync(wire.SyncStep1, ygo.EncodeStateVector(r.doc))
		aw := awarenessSnapshot(r)
		r.mu.Unlock()
		if !c.enqueue(wire.Prefix(raw, step1)) {
			go c.shutdown(1013, "slow consumer")
			return nil
		}
		if aw != nil && !c.enqueue(wire.Prefix(raw, aw)) {
			go c.shutdown(1013, "slow consumer")
		}
		return nil
	}
	return errBadName
}

func awarenessSnapshot(r *room) []byte {
	states := r.aw.States()
	if len(states) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	return wire.EncodeAwareness(r.aw.Encode(ids))
}

func (h *Hub) onDocMessage(c *client, doc, raw string, msg wire.Message) {
	switch msg.Type {
	case wire.MsgSync, wire.MsgSyncReply:
		h.onSync(c, doc, msg)
	case wire.MsgAwareness:
		h.onAwareness(c, doc, msg)
	case wire.MsgQueryAwareness:
		h.replyAwareness(c, doc)
	case wire.MsgStateless, wire.MsgBroadcastStateless:
		h.onStateless(c, doc, msg.Text)
	case wire.MsgPing:
		if raw, ok := c.rawOf(doc); ok {
			c.enqueue(wire.Prefix(raw, wire.EncodePong()))
		}
	case wire.MsgClose:
		h.leave(c, doc)
	default:
	}
}

func (h *Hub) onSync(c *client, doc string, msg wire.Message) {
	r := h.roomIf(doc)
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.evicted {
		return
	}
	raw, ok := c.rawOf(doc)
	if !ok {
		return
	}
	switch msg.SyncSub {
	case wire.SyncStep1:
		diff, err := ygo.EncodeDiff(r.doc, msg.Data)
		if err != nil {
			go c.shutdown(websocket.StatusUnsupportedData, "bad state vector")
			return
		}
		if !c.enqueue(wire.Prefix(raw, wire.EncodeSync(wire.SyncStep2, diff))) {
			go c.shutdown(1013, "slow consumer")
		}
	case wire.SyncStep2, wire.SyncUpdate:
		if c.readOnly(doc) {
			if c.hocus {
				c.enqueue(wire.Prefix(raw, wire.EncodeSyncStatus(true)))
			}
			return
		}
		before := ygo.EncodeStateVector(r.doc)
		if err := ygo.ApplyUpdateWithOrigin(r.doc, msg.Data, originRemote); err != nil {
			log.Printf("sable: apply %s: %v", doc, err)
			go c.shutdown(websocket.StatusUnsupportedData, "bad update")
			return
		}
		after := ygo.EncodeStateVector(r.doc)
		if !bytes.Equal(before, after) {
			h.persistLocked(r, msg.Data)
			h.fanout(r, c, wire.EncodeSync(wire.SyncUpdate, msg.Data), false)
		}
		if c.hocus {
			if !c.enqueue(wire.Prefix(raw, wire.EncodeSyncStatus(true))) {
				go c.shutdown(1013, "slow consumer")
			}
		}
	default:
		go c.shutdown(websocket.StatusProtocolError, "bad sync")
	}
}

func (h *Hub) persistLocked(r *room, update []byte) {
	if h.store == nil || len(update) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.store.StoreUpdate(ctx, r.name, update); err != nil {
		log.Printf("sable: store %s: %v", r.name, err)
		return
	}
	r.pending++
	h.maybeFlush(r)
}

func (h *Hub) onAwareness(c *client, doc string, msg wire.Message) {
	r := h.roomIf(doc)
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.evicted || !c.hasSub(doc) {
		return
	}
	summary, err := r.aw.Apply(msg.Data, originRemote)
	if err != nil {
		return
	}
	if len(summary.Added) > 0 {
		c.addOwned(doc, summary.Added)
	}
	h.fanout(r, nil, wire.EncodeAwareness(msg.Data), true)
}

func (h *Hub) replyAwareness(c *client, doc string) {
	r := h.roomIf(doc)
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.evicted {
		return
	}
	raw, ok := c.rawOf(doc)
	if !ok {
		return
	}
	snap := awarenessSnapshot(r)
	if snap == nil {
		snap = wire.EncodeAwarenessNone()
	}
	c.enqueue(wire.Prefix(raw, snap))
}

func (h *Hub) onStateless(c *client, doc, text string) {
	r := h.roomIf(doc)
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.evicted {
		return
	}
	h.fanout(r, c, wire.EncodeStateless(text), false)
}

func (h *Hub) leave(c *client, doc string) {
	owned := c.takeSub(doc)
	r := h.roomIf(doc)
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.conns, c)
	if len(r.conns) == 0 {
		r.lastEmpty = time.Now()
	}
	if len(owned) == 0 {
		return
	}
	ids := make([]uint64, 0, len(owned))
	for id := range owned {
		r.aw.RemoveState(id)
		ids = append(ids, id)
	}
	h.fanout(r, nil, wire.EncodeAwareness(r.aw.Encode(ids)), true)
}

func (h *Hub) detachAll(c *client) {
	for _, doc := range c.docNames() {
		h.leave(c, doc)
	}
}
