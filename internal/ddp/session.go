package ddp

import (
	"context"
	"encoding/json"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/pocketbase/pocketbase/core"
)

type inboundKind int

const (
	inSub inboundKind = iota
	inUnsub
	inMethod
	inQuit
)

type inbound struct {
	kind inboundKind
	msg  clientMsg
}

type subscription struct {
	id     string
	name   string
	params []any
	state  any
	docs   Snapshot
	order  map[string][]string
}

// Publication is a named set of documents. Open builds the initial view.
// Apply folds one record event into that view. A false changed value means
// the event does not affect the subscription. If Apply is nil, every event
// reopens the publication.
type Publication struct {
	Name        string
	Collections []string
	Open        func(app core.App, params []any) (state any, view View, err error)
	Apply       func(app core.App, state any, ev Event) (next any, view View, changed bool, err error)
}

// MethodFunc is a DDP method. Writes it makes through PocketBase record hooks
// are delivered before the server sends updated for this call.
type MethodFunc func(ctx context.Context, app core.App, params []any) (any, error)

// Event is a record change observed from a PocketBase hook.
type Event struct {
	Action     string
	Collection string
	ID         string
	Fields     map[string]any
}

type Session struct {
	id     string
	server *Server
	conn   *websocket.Conn

	closed     atomic.Bool
	done       chan struct{}
	writerDone chan struct{}
	inbox      chan inbound
	out        chan []byte

	lastRecv atomic.Int64

	applyMu     sync.Mutex
	established atomic.Bool

	subOrder []string
	subs     map[string]*subscription

	// known is the mergebox: fields the client has already been told about.
	known   Snapshot
	order   map[string][]string
	ordered map[string]bool
}

func (s *Server) newSession(conn *websocket.Conn) *Session {
	sess := &Session{
		id:         randomID(),
		server:     s,
		conn:       conn,
		done:       make(chan struct{}),
		writerDone: make(chan struct{}),
		inbox:      make(chan inbound, 8192),
		out:        make(chan []byte, 4096),
		subs:       map[string]*subscription{},
		known:      Snapshot{},
		order:      map[string][]string{},
		ordered:    map[string]bool{},
	}
	sess.lastRecv.Store(time.Now().UnixNano())
	s.add(sess)
	go sess.actor()
	go sess.writer()
	go sess.heartbeat()
	return sess
}

func (s *Session) touch() {
	s.lastRecv.Store(time.Now().UnixNano())
}

func (s *Session) enqueue(p []byte) {
	if len(p) == 0 || s.closed.Load() {
		return
	}
	select {
	case <-s.done:
	case s.out <- p:
	}
}

func (s *Session) enqueueMsg(v map[string]any) {
	if s.server.trace {
		log.Printf("ddp > %s %v", s.id[:8], v["msg"])
	}
	s.enqueue(marshal(v))
}

func (s *Session) push(msg inbound) {
	if s.closed.Load() {
		return
	}
	select {
	case <-s.done:
	case s.inbox <- msg:
	}
}

// close asks the writer to flush queued messages, then drops the socket.
// It is safe to call from any goroutine except the writer itself.
func (s *Session) close() {
	if !s.closed.CompareAndSwap(false, true) {
		return
	}
	close(s.done)
	<-s.writerDone
	_ = s.conn.CloseNow()
	s.server.drop(s)
	select {
	case s.inbox <- inbound{kind: inQuit}:
	default:
	}
}

// closeFromWriter ends the session when a write fails. The writer must not
// wait on writerDone, because it is the goroutine that closes that channel.
func (s *Session) closeFromWriter() {
	if !s.closed.CompareAndSwap(false, true) {
		return
	}
	close(s.done)
	_ = s.conn.CloseNow()
	s.server.drop(s)
	select {
	case s.inbox <- inbound{kind: inQuit}:
	default:
	}
}

func (s *Session) writer() {
	defer close(s.writerDone)
	for {
		select {
		case p := <-s.out:
			if !s.writeRaw(p) {
				return
			}
		case <-s.done:
			for {
				select {
				case p := <-s.out:
					if !s.writeRaw(p) {
						return
					}
				default:
					return
				}
			}
		}
	}
}

func (s *Session) writeRaw(p []byte) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.conn.Write(ctx, websocket.MessageText, p); err != nil {
		s.closeFromWriter()
		return false
	}
	return true
}

func (s *Session) heartbeat() {
	tick := time.NewTicker(25 * time.Second)
	defer tick.Stop()
	var ping int
	for {
		select {
		case <-s.done:
			return
		case <-tick.C:
			idle := time.Since(time.Unix(0, s.lastRecv.Load()))
			if idle > 70*time.Second {
				s.close()
				return
			}
			ping++
			s.enqueueMsg(map[string]any{"msg": "ping", "id": "h" + itoa(ping)})
		}
	}
}

func (s *Session) readLoop() {
	defer s.close()
	for {
		_, data, err := s.conn.Read(context.Background())
		if err != nil {
			return
		}
		s.touch()
		if !s.deliver(data) {
			return
		}
	}
}

func (s *Session) deliver(data []byte) bool {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil {
		s.enqueueMsg(protocolError("message must be a JSON object", nil))
		return true
	}
	msg := parseClient(raw)
	if s.server.trace {
		log.Printf("ddp < %s %s", s.id[:8], msg.Msg)
	}
	if !s.established.Load() {
		if msg.Msg != "connect" {
			s.enqueueMsg(protocolError("expected connect", raw))
			return false
		}
		return s.acceptConnect(msg)
	}
	switch msg.Msg {
	case "connect":
		s.enqueueMsg(protocolError("connect is only valid as the first message", raw))
		return false
	case "ping":
		pong := map[string]any{"msg": "pong"}
		if msg.HasID {
			pong["id"] = msg.ID
		}
		s.enqueueMsg(pong)
	case "pong":
	case "sub":
		if msg.ID == "" || msg.Name == "" {
			s.enqueueMsg(protocolError("sub requires id and name", raw))
			return true
		}
		s.push(inbound{kind: inSub, msg: msg})
	case "unsub":
		if msg.ID == "" {
			s.enqueueMsg(protocolError("unsub requires id", raw))
			return true
		}
		s.push(inbound{kind: inUnsub, msg: msg})
	case "method":
		if msg.ID == "" || msg.Method == "" {
			s.enqueueMsg(protocolError("method requires id and method", raw))
			return true
		}
		s.push(inbound{kind: inMethod, msg: msg})
	default:
		s.enqueueMsg(protocolError("unknown message type", raw))
	}
	return true
}

func (s *Session) acceptConnect(msg clientMsg) bool {
	// A stored session id is accepted as a hint and then discarded.
	// Reconnect always starts a fresh session so the client resubscribes.
	// Meteor does the same when the server no longer has the old session,
	// and simpleddp resubscribes either way.
	_ = msg.Session
	ok, suggest := Negotiate(msg.Version, msg.Support)
	if !ok {
		s.enqueueMsg(map[string]any{"msg": "failed", "version": suggest})
		return false
	}
	s.established.Store(true)
	s.enqueueMsg(map[string]any{"msg": "connected", "session": s.id})
	return true
}

func (s *Session) actor() {
	for {
		select {
		case <-s.done:
			return
		case msg := <-s.inbox:
			if msg.kind == inQuit || s.closed.Load() {
				return
			}
			switch msg.kind {
			case inSub:
				s.doSub(msg.msg)
			case inUnsub:
				s.doUnsub(msg.msg)
			case inMethod:
				s.doMethod(msg.msg)
			}
		}
	}
}

func (s *Session) doSub(msg clientMsg) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if s.closed.Load() {
		return
	}
	if prev, ok := s.subs[msg.ID]; ok {
		s.applyView(prev, View{})
		s.removeSub(msg.ID)
	}
	pub, ok := s.server.publication(msg.Name)
	if !ok {
		s.enqueueMsg(nosub(msg.ID, Fail("sub-not-found", "Subscription '"+msg.Name+"' not found")))
		return
	}
	state, view, err := pub.Open(s.server.app, msg.Params)
	if err != nil {
		s.enqueueMsg(nosub(msg.ID, err))
		return
	}
	sub := &subscription{
		id:     msg.ID,
		name:   msg.Name,
		params: msg.Params,
		state:  state,
		docs:   Snapshot{},
	}
	s.subs[msg.ID] = sub
	s.subOrder = append(s.subOrder, msg.ID)
	s.sendAll(s.applyView(sub, view))
	s.enqueueMsg(map[string]any{"msg": "ready", "subs": []string{msg.ID}})
}

func (s *Session) doUnsub(msg clientMsg) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if s.closed.Load() {
		return
	}
	if sub, ok := s.subs[msg.ID]; ok {
		s.sendAll(s.applyView(sub, View{}))
		s.removeSub(msg.ID)
	}
	s.enqueueMsg(nosub(msg.ID, nil))
}

func (s *Session) doMethod(msg clientMsg) {
	if s.closed.Load() {
		return
	}
	fn, ok := s.server.method(msg.Method)
	var (
		result any
		err    error
	)
	if !ok {
		err = Fail("method-not-found", "Method '"+msg.Method+"' not found")
	} else {
		func() {
			defer func() {
				if rec := recover(); rec != nil {
					err = Fail("internal", "method panicked")
					log.Printf("ddp method %s panic: %v", msg.Method, rec)
				}
			}()
			result, err = fn(context.Background(), s.server.app, msg.Params)
		}()
	}
	// Record hooks run inside the method, on this goroutine, and enqueue the
	// added/changed/removed messages before we get here. result then updated
	// is the order Meteor's latency compensation expects to observe.
	s.enqueueMsg(resultMessage(msg.ID, result, err))
	s.enqueueMsg(updatedMessage(msg.ID))
}

func (s *Session) handleEvent(ev Event) {
	if s.closed.Load() {
		return
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if s.closed.Load() {
		return
	}
	var packets []map[string]any
	for _, id := range s.subOrder {
		sub := s.subs[id]
		if sub == nil {
			continue
		}
		pub, ok := s.server.publication(sub.name)
		if !ok {
			continue
		}
		if len(pub.Collections) > 0 && !slices.Contains(pub.Collections, ev.Collection) {
			continue
		}
		var (
			state   any
			view    View
			changed bool
			err     error
		)
		if pub.Apply == nil {
			state, view, err = pub.Open(s.server.app, sub.params)
			changed = err == nil
		} else {
			state, view, changed, err = pub.Apply(s.server.app, sub.state, ev)
		}
		if err != nil || !changed {
			continue
		}
		sub.state = state
		packets = append(packets, s.applyView(sub, view)...)
	}
	s.sendAll(packets)
}

func (s *Session) removeSub(id string) {
	delete(s.subs, id)
	s.subOrder = slices.DeleteFunc(s.subOrder, func(v string) bool { return v == id })
}

func (s *Session) sendAll(msgs []map[string]any) {
	for _, msg := range msgs {
		s.enqueueMsg(msg)
	}
}

func (s *Session) applyView(sub *subscription, view View) []map[string]any {
	prevDocs := sub.docs
	sub.docs = cloneSnapshot(view.Docs)
	sub.order = view.Order

	cols := map[string]struct{}{}
	for col := range prevDocs {
		cols[col] = struct{}{}
	}
	for col := range view.Docs {
		cols[col] = struct{}{}
	}
	for col, order := range view.Order {
		if order != nil {
			cols[col] = struct{}{}
		}
	}
	names := make([]string, 0, len(cols))
	for col := range cols {
		names = append(names, col)
	}
	slices.Sort(names)

	var msgs []map[string]any
	for _, col := range names {
		orderedNow := view.Order != nil && view.Order[col] != nil
		if orderedNow || s.ordered[col] {
			var nextIDs []string
			var nextFields map[string]map[string]any
			if orderedNow {
				nextIDs = view.Order[col]
				nextFields = view.Docs[col]
			}
			orderedMsgs, ids, fields := diffOrdered(col, s.order[col], s.known[col], nextIDs, nextFields)
			msgs = append(msgs, orderedMsgs...)
			if orderedNow {
				s.order[col] = ids
				s.known[col] = fields
				s.ordered[col] = true
			} else {
				delete(s.order, col)
				delete(s.known, col)
				delete(s.ordered, col)
			}
			continue
		}
		ids := map[string]struct{}{}
		for id := range prevDocs[col] {
			ids[id] = struct{}{}
		}
		for id := range view.Docs[col] {
			ids[id] = struct{}{}
		}
		idList := make([]string, 0, len(ids))
		for id := range ids {
			idList = append(idList, id)
		}
		slices.Sort(idList)
		for _, id := range idList {
			if msg := s.recompute(col, id); msg != nil {
				msgs = append(msgs, msg)
			}
		}
	}
	return msgs
}

func (s *Session) recompute(collection, id string) map[string]any {
	if s.ordered[collection] {
		// An ordered collection is owned by addedBefore. Unordered overlap is
		// not representable on one DDP collection; the ordered sub wins.
		return nil
	}
	merged, found := s.union(collection, id)
	if s.known[collection] == nil {
		s.known[collection] = map[string]map[string]any{}
	}
	old, had := s.known[collection][id]
	if !found {
		if !had {
			return nil
		}
		delete(s.known[collection], id)
		return map[string]any{"msg": "removed", "collection": collection, "id": id}
	}
	if !had {
		s.known[collection][id] = cloneMap(merged)
		msg := map[string]any{"msg": "added", "collection": collection, "id": id}
		putFields(msg, merged)
		return msg
	}
	changed, cleared := diffFields(old, merged)
	if len(changed) == 0 && len(cleared) == 0 {
		return nil
	}
	s.known[collection][id] = cloneMap(merged)
	return changedMessage(collection, id, changed, cleared)
}

func (s *Session) union(collection, id string) (map[string]any, bool) {
	var merged map[string]any
	found := false
	for _, sid := range s.subOrder {
		sub := s.subs[sid]
		if sub == nil || sub.docs == nil || sub.docs[collection] == nil {
			continue
		}
		fields, ok := sub.docs[collection][id]
		if !ok {
			continue
		}
		found = true
		if merged == nil {
			merged = map[string]any{}
		}
		for k, v := range fields {
			merged[k] = v
		}
	}
	return merged, found
}

func nosub(id string, err error) map[string]any {
	msg := map[string]any{"msg": "nosub", "id": id}
	if err != nil {
		msg["error"] = errorObject(err)
	}
	return msg
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
