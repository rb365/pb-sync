package main

// The client of the real-life scenarios (real.go): like client/pbsync.js it
// keeps a store per query, comes back by itself after a lost connection
// (the same backoff), resumes its queries and sends unanswered calls again.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type rerr struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *rerr) Error() string { return e.Code + ": " + e.Message }

// netStats counts what happens to connections, over all clients of a run.
type netStats struct {
	open       atomic.Int64 // connected and greeted now
	drops      atomic.Int64 // connections lost without having asked for it
	dialErrors atomic.Int64
	protoErrs  atomic.Int64 // "err" messages, unreadable frames
	bytes      atomic.Int64
	foreign    atomic.Int64 // rows of another workspace

	mu     sync.Mutex
	sample []string
}

func (s *netStats) note(format string, a ...any) {
	s.mu.Lock()
	if len(s.sample) < 12 {
		s.sample = append(s.sample, fmt.Sprintf(format, a...))
	}
	s.mu.Unlock()
}

type rsub struct {
	id, query string
	args      map[string]any
	light     bool // count the changes but keep no store
	onReady   func(at time.Time, reset bool, err error)
	onChange  func(op byte, level int, id string, row []byte, at time.Time)

	ready  bool                // answered on this connection
	had    bool                // has data to resume from
	levels []map[string]uint64 // id -> hash of its parent and row
	bytes  int64
	gone   bool // unsubscribed; the tracker's (rws.mu)
}

type rcall struct {
	msg  []byte
	done func(at time.Time, result json.RawMessage, err error)
}

type rroom struct {
	msg    []byte
	onFull func(at time.Time)
}

type rclient struct {
	url, token, user string
	tag              string // the text of every row must start with it; "": not checked
	st               *netStats
	onDrop           func()             // the connection is gone, wanted or not
	onOpen           func(at time.Time) // greeted

	mu      sync.Mutex
	ws      *websocket.Conn
	ready   bool
	online  bool // wants to be connected
	closed  bool
	wake    chan struct{}
	seq     int64
	subs    map[string]*rsub
	calls   map[string]*rcall
	rooms   map[string]*rroom
	nextID  int
	attempt int
}

func newRclient(base, token, user string, st *netStats) *rclient {
	return &rclient{url: "ws" + strings.TrimPrefix(base, "http") + "/sync", token: token, user: user, st: st,
		wake: make(chan struct{}, 1), subs: map[string]*rsub{}, calls: map[string]*rcall{}, rooms: map[string]*rroom{}}
}

func (c *rclient) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// connect starts the client; it stays connected until disconnect or close.
func (c *rclient) connect() {
	c.online = true
	go c.run()
}

func (c *rclient) setOnline(online bool) {
	c.mu.Lock()
	c.online, c.attempt = online, 0
	ws := c.ws
	c.mu.Unlock()
	if !online && ws != nil {
		ws.NetConn().Close()
	}
	c.signal()
}

// disconnect drops the connection abruptly; reconnect comes back with what is subscribed.
func (c *rclient) disconnect() { c.setOnline(false) }
func (c *rclient) reconnect()  { c.setOnline(true) }

func (c *rclient) close() {
	c.mu.Lock()
	c.closed = true
	left := c.calls
	c.calls = map[string]*rcall{}
	c.mu.Unlock()
	c.setOnline(false)
	for _, x := range left {
		x.done(time.Now(), nil, errClosed)
	}
}

func (c *rclient) run() {
	for {
		c.mu.Lock()
		closed, online := c.closed, c.online
		c.mu.Unlock()
		if closed {
			return
		}
		if !online {
			<-c.wake
			continue
		}
		c.session()
		c.mu.Lock()
		online, n := c.online, c.attempt
		c.attempt++
		c.mu.Unlock()
		if !online {
			continue
		}
		// as client/pbsync.js
		delay := time.Duration(float64(min(10_000, 250<<min(n, 10))) * (0.75 + rand.Float64()/2) * float64(time.Millisecond))
		select {
		case <-time.After(delay):
		case <-c.wake:
		}
	}
}

// session is one connection from dialling to its end.
func (c *rclient) session() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	d := wsDialer()
	d.HandshakeTimeout = 60 * time.Second
	ws, _, err := d.DialContext(ctx, c.url, nil)
	cancel()
	if err != nil {
		c.st.dialErrors.Add(1)
		c.st.note("dial: %v", err)
		return
	}
	c.mu.Lock()
	if !c.online {
		c.mu.Unlock()
		ws.Close()
		return
	}
	c.ws = ws
	c.mu.Unlock()
	auth, _ := json.Marshal(map[string]string{"t": "auth", "token": c.token})
	err = ws.WriteMessage(websocket.TextMessage, auth)
	greeted := false
	for err == nil {
		var data []byte
		if _, data, err = ws.ReadMessage(); err != nil {
			break
		}
		at := time.Now()
		c.st.bytes.Add(int64(len(data)))
		if c.receive(data, at) {
			greeted = true
		}
	}
	ws.Close()
	c.mu.Lock()
	wanted := c.online
	c.ws, c.ready = nil, false
	for _, s := range c.subs {
		s.ready = false
	}
	c.mu.Unlock()
	if greeted {
		c.st.open.Add(-1)
	}
	if wanted {
		c.st.drops.Add(1)
		c.st.note("dropped: %v", err)
	}
	if c.onDrop != nil {
		c.onDrop()
	}
}

type rframe struct {
	T       string `json:"t"`
	User    string `json:"user"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Seq     int64  `json:"seq"`
	Subs    []struct {
		ID    string          `json:"id"`
		Reset bool            `json:"reset"`
		Ch    json.RawMessage `json:"ch"`
		Error *rerr           `json:"error"`
	} `json:"subs"`
	Acks []struct {
		ID     string          `json:"id"`
		Result json.RawMessage `json:"result"`
		Error  *rerr           `json:"error"`
	} `json:"acks"`
	ID   string          `json:"id"` // presence
	Full json.RawMessage `json:"full"`
}

// write sends; called with the lock held and a connection.
func (c *rclient) write(msg []byte) {
	_ = c.ws.SetWriteDeadline(time.Now().Add(120 * time.Second))
	_ = c.ws.WriteMessage(websocket.TextMessage, msg) // a failure shows as the end of the reader
}

func (c *rclient) writeJSON(v any) {
	if c.ready {
		b, _ := json.Marshal(v)
		c.write(b)
	}
}

// receive handles one message; true for the greeting.
func (c *rclient) receive(data []byte, at time.Time) bool {
	var f rframe
	if err := json.Unmarshal(data, &f); err != nil {
		c.st.protoErrs.Add(1)
		c.st.note("bad json from the server: %v", err)
		return false
	}
	switch f.T {
	case "hello":
		c.st.open.Add(1)
		if f.User != c.user {
			c.st.note("greeted as %s, not %s", f.User, c.user)
			c.st.foreign.Add(1)
		}
		c.mu.Lock()
		c.ready, c.attempt = true, 0
		for _, s := range c.subs {
			c.sendSub(s)
		}
		for _, k := range c.calls {
			c.write(k.msg)
		}
		for _, r := range c.rooms {
			c.write(r.msg)
		}
		c.mu.Unlock()
		if c.onOpen != nil {
			c.onOpen(at)
		}
		return true
	case "sync":
		var after []func()
		for _, e := range f.Subs {
			c.mu.Lock()
			s := c.subs[e.ID]
			if s != nil && e.Error != nil {
				delete(c.subs, e.ID)
			}
			c.mu.Unlock()
			if s == nil {
				continue
			}
			if e.Error != nil {
				if s.onReady != nil {
					s.onReady(at, false, e.Error)
				}
				continue
			}
			s.bytes += int64(len(e.Ch))
			c.apply(s, e.Ch, e.Reset, at)
			c.mu.Lock()
			first := !s.ready
			s.ready, s.had = true, true
			c.mu.Unlock()
			if (first || e.Reset) && s.onReady != nil {
				reset := e.Reset
				after = append(after, func() { s.onReady(at, reset, nil) })
			}
		}
		c.mu.Lock()
		c.seq = f.Seq
		c.mu.Unlock()
		for _, fn := range after {
			fn()
		}
		for _, a := range f.Acks {
			c.mu.Lock()
			k := c.calls[a.ID]
			delete(c.calls, a.ID)
			c.mu.Unlock()
			if k == nil {
				continue
			}
			if a.Error != nil {
				k.done(at, nil, a.Error)
			} else {
				k.done(at, a.Result, nil)
			}
		}
	case "err":
		c.st.protoErrs.Add(1)
		c.st.note("err %s: %s", f.Code, f.Message)
	case "presence":
		if len(f.Full) > 0 {
			c.mu.Lock()
			r := c.rooms[f.ID]
			c.mu.Unlock()
			if r != nil && r.onFull != nil {
				r.onFull(at)
			}
		}
	}
	return false
}

var (
	hashSeed   = maphash.MakeSeed()
	rootParent = maphash.Bytes(hashSeed, []byte(`""`))
	textKey    = []byte(`"text":"`)
)

func (c *rclient) apply(s *rsub, raw json.RawMessage, reset bool, at time.Time) {
	if s.light {
		return
	}
	var chs [][]json.RawMessage
	if err := json.Unmarshal(raw, &chs); err != nil {
		c.st.note("bad changes: %v", err)
		c.st.protoErrs.Add(1)
		return
	}
	if reset {
		s.levels = nil
	}
	for _, ch := range chs {
		op := ch[0][1]
		level := int(ch[1][0] - '0')
		id := string(ch[2][1 : len(ch[2])-1])
		for len(s.levels) <= level {
			s.levels = append(s.levels, map[string]uint64{})
		}
		var row []byte
		m := s.levels[level]
		switch op {
		case 'a':
			row = ch[4]
			m[id] = maphash.Bytes(hashSeed, row) ^ maphash.Bytes(hashSeed, ch[3])
		case 'c': // in these scenarios only rows of the root change, whose parent is ""
			row = ch[3]
			m[id] = maphash.Bytes(hashSeed, row) ^ rootParent
		case 'd':
			delete(m, id)
		}
		if row != nil && c.tag != "" {
			if t := textOf(row); t != "" && !strings.HasPrefix(t, c.tag+" ") {
				c.st.foreign.Add(1)
				c.st.note("user %s (%s) got a row with the text %.60q in %s", c.user, c.tag, t, s.query)
			}
		}
		if s.onChange != nil {
			s.onChange(op, level, id, row, at)
		}
	}
}

// textOf cuts the text field out of a row without decoding it.
func textOf(row []byte) string {
	i := bytes.Index(row, textKey)
	if i < 0 {
		return ""
	}
	row = row[i+len(textKey):]
	j := bytes.IndexByte(row, '"')
	if j < 0 {
		return ""
	}
	return string(row[:j])
}

// sendSub asks for a query's data, or for what was missed; with the lock held and a connection.
func (c *rclient) sendSub(s *rsub) {
	m := map[string]any{"t": "sub", "id": s.id, "q": s.query, "args": s.args}
	if s.had {
		m["since"] = c.seq
	}
	c.writeJSON(m)
}

func (c *rclient) subscribe(s *rsub) *rsub {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	s.id = fmt.Sprint("s", c.nextID)
	c.subs[s.id] = s
	c.sendSub(s)
	return s
}

func (c *rclient) unsubscribe(s *rsub) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subs[s.id] == s {
		delete(c.subs, s.id)
		c.writeJSON(map[string]string{"t": "unsub", "id": s.id})
	}
}

// call sends a method call; done runs on the reader when it is answered, also
// if that takes several connections. It returns the call's id.
func (c *rclient) call(method string, args map[string]any, done func(at time.Time, result json.RawMessage, err error)) string {
	id := randomID()
	msg, _ := json.Marshal(map[string]any{"t": "call", "id": id, "m": method, "args": args})
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls[id] = &rcall{msg, done}
	if c.ready {
		c.write(msg)
	}
	return id
}

func (c *rclient) forgetCall(id string) {
	c.mu.Lock()
	delete(c.calls, id)
	c.mu.Unlock()
}

var errTimeout = errors.New("timeout")

// callWait is call for a goroutine that waits.
func (c *rclient) callWait(method string, args map[string]any, timeout time.Duration) (json.RawMessage, time.Time, error) {
	type ans struct {
		r   json.RawMessage
		at  time.Time
		err error
	}
	ch := make(chan ans, 1)
	id := c.call(method, args, func(at time.Time, r json.RawMessage, err error) { ch <- ans{r, at, err} })
	select {
	case a := <-ch:
		return a.r, a.at, a.err
	case <-time.After(timeout):
		c.forgetCall(id)
		return nil, time.Now(), errTimeout
	}
}

// subWait subscribes and waits for the first data.
func (c *rclient) subWait(s *rsub, timeout time.Duration) (time.Time, error) {
	type ans struct {
		at  time.Time
		err error
	}
	ch := make(chan ans, 1)
	next := s.onReady
	s.onReady = func(at time.Time, reset bool, err error) {
		if next != nil {
			next(at, reset, err)
		}
		select {
		case ch <- ans{at, err}:
		default:
		}
	}
	c.subscribe(s)
	select {
	case a := <-ch:
		return a.at, a.err
	case <-time.After(timeout):
		return time.Now(), errTimeout
	}
}

func (c *rclient) join(name string, args map[string]any, state any, onFull func(at time.Time)) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	id := fmt.Sprint("p", c.nextID)
	msg, _ := json.Marshal(map[string]any{"t": "pjoin", "id": id, "p": name, "args": args, "state": state})
	c.rooms[id] = &rroom{msg, onFull}
	if c.ready {
		c.write(msg)
	}
	return id
}

func (c *rclient) setState(id string, state any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeJSON(map[string]any{"t": "pset", "id": id, "state": state})
}

func (c *rclient) leave(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.rooms, id)
	c.writeJSON(map[string]any{"t": "pleave", "id": id})
}

// waitOpen waits until the client is greeted.
func (c *rclient) waitOpen(timeout time.Duration) error {
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		c.mu.Lock()
		ok := c.ready
		c.mu.Unlock()
		if ok {
			return nil
		}
	}
	return errTimeout
}

// sameStore compares what two subscriptions to a query hold; "" when they agree.
func sameStore(a, fresh *rsub) string {
	at := func(s *rsub, i int) map[string]uint64 {
		if i < len(s.levels) {
			return s.levels[i]
		}
		return nil
	}
	for i := 0; i < max(len(a.levels), len(fresh.levels)); i++ {
		x, y := at(a, i), at(fresh, i)
		for id, h := range x {
			if g, ok := y[id]; !ok {
				return fmt.Sprintf("%s level %d: row %s is held, a fresh load does not have it", a.query, i, id)
			} else if g != h {
				return fmt.Sprintf("%s level %d: row %s differs from a fresh load", a.query, i, id)
			}
		}
		for id := range y {
			if _, ok := x[id]; !ok {
				return fmt.Sprintf("%s level %d: row %s is missing", a.query, i, id)
			}
		}
	}
	return ""
}
