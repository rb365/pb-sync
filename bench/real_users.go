package main

// Virtual users: each has its workspace's inbox and list open, thinks, does
// something, and is owed everything the others in its workspace do.

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

// seer is a user's subscription that is live: "inbox", "items" or "detail".
type seer struct {
	u   *vuser
	sub string
}

// rwrite is a write on its way to everyone who should see it.
type rwrite struct {
	kind  string
	start time.Time
	want  map[seer]struct{}
	acked bool
	busy  string // what nobody else changes until it has arrived
}

// rws is the tracker's view of a workspace.
type rws struct {
	r      *realRun
	idx    int
	id     string
	tag    string
	stable []string // conversations that stay open: messages go there
	toggle []string // conversations whose status changes

	mu      sync.Mutex
	seers   map[seer]string // detail: which conversation
	pending map[string]*rwrite
	busy    map[string]bool
	open    map[string]bool // of toggle
	items   []string
}

func (r *realRun) workspace(i int) *rws {
	l := realLayout
	w := &rws{r: r, idx: i, id: wsID(i), tag: wsTag(i), seers: map[seer]string{}, pending: map[string]*rwrite{}, busy: map[string]bool{}, open: map[string]bool{}}
	for c := 0; c < l.Convs; c++ {
		if c < l.Convs-toggled {
			w.stable = append(w.stable, convID(i, c))
		} else {
			w.toggle = append(w.toggle, convID(i, c))
			w.open[convID(i, c)] = true
		}
	}
	for k := 0; k < l.Items; k++ {
		w.items = append(w.items, itemID(i, k))
	}
	return w
}

// begin registers a write before it is sent, with everyone who is to see it.
func (w *rws) begin(kind, key, busy string, sees func(s seer, conv string) bool) *rwrite {
	x := &rwrite{kind: kind, start: time.Now(), want: map[seer]struct{}{}, busy: busy}
	for s, conv := range w.seers {
		if sees(s, conv) {
			x.want[s] = struct{}{}
		}
	}
	w.r.expected.Add(int64(len(x.want)))
	w.pending[key] = x
	if busy != "" {
		w.busy[busy] = true
	}
	return x
}

// done ends a write that everyone has and the server has acknowledged.
func (w *rws) done(key string, x *rwrite) {
	if len(x.want) == 0 && x.acked {
		w.finish(key, x)
	}
}

func (w *rws) finish(key string, x *rwrite) {
	if w.pending[key] == x {
		delete(w.pending, key)
	}
	delete(w.busy, x.busy)
}

// cancel forgets a write that was refused.
func (w *rws) cancel(key string, x *rwrite) {
	w.mu.Lock()
	w.r.expected.Add(-int64(len(x.want)))
	w.finish(key, x)
	w.mu.Unlock()
}

func (w *rws) delivered(s seer, key string, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	x := w.pending[key]
	if x == nil {
		return
	}
	if _, ok := x.want[s]; !ok {
		return
	}
	delete(x.want, s)
	w.r.lat.add("deliver "+x.kind, at, at.Sub(x.start))
	w.done(key, x)
}

// see and unsee: a subscription is live from now on, or not any more. A write
// that is on its way to one that ends is no longer owed to it: when it comes
// back it gets its data anew, which the check at the end compares.
func (w *rws) see(s seer, sub *rsub, conv string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.drop(s)
	if !sub.gone {
		w.seers[s] = conv
	}
}

func (w *rws) unsee(s seer, ended *rsub) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ended != nil {
		ended.gone = true
	}
	delete(w.seers, s)
	w.drop(s)
}

func (w *rws) drop(s seer) {
	for key, x := range w.pending {
		if _, ok := x.want[s]; ok {
			delete(x.want, s)
			w.r.expected.Add(-1)
			w.r.interrupted.Add(1)
			w.done(key, x)
		}
	}
}

// overdue counts and forgets what has not arrived for longer than age.
func (w *rws) overdue(age time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, x := range w.pending {
		if time.Since(x.start) < age {
			continue
		}
		for s := range x.want {
			w.r.missing.Add(1)
			if x.kind == "send" && s.sub == "inbox" {
				w.r.mu.Lock()
				w.r.unseen[strings.TrimPrefix(key, "m:")]++
				w.r.mu.Unlock()
			}
			w.r.net.note("missing: %s %s to user %s (%s) after %v", x.kind, key, s.u.c.user, s.sub, time.Since(x.start).Round(time.Millisecond))
		}
		w.finish(key, x)
	}
}

// pick returns one of ids that is not busy, "" if there is none.
func (w *rws) pick(ids []string) string {
	if len(ids) == 0 {
		return ""
	}
	at := rand.IntN(len(ids))
	for i := range ids {
		if id := ids[(at+i)%len(ids)]; !w.busy[id] {
			return id
		}
	}
	return ""
}

type vuser struct {
	r     *realRun
	n     int
	w     *rws
	c     *rclient
	inbox *rsub
	items *rsub
	stop  chan struct{}
	ended chan struct{}
}

func (r *realRun) user(n int) *vuser {
	w := r.ws[(n-1)/realLayout.UsersPer]
	u := &vuser{r: r, n: n, w: w, c: newRclient(r.base(), r.tokens[n], userID(n), r.net), stop: make(chan struct{}), ended: make(chan struct{})}
	u.c.tag = w.tag
	u.c.onDrop = func() {
		for _, k := range []string{"inbox", "items", "detail"} {
			w.unsee(seer{u, k}, nil)
		}
	}
	return u
}

// marker cuts "m12" out of "w3 m12 some words".
func marker(row []byte) string {
	_, rest, _ := strings.Cut(textOf(row), " ")
	m, _, _ := strings.Cut(rest, " ")
	return m
}

// sub describes one of the user's subscriptions. ttd: the name its time to data is recorded under.
func (u *vuser) sub(kind string, args map[string]any, conv, ttd string) *rsub {
	s := seer{u, kind}
	query := map[string]string{"inbox": "inbox", "items": "items.list", "detail": "conversation"}[kind]
	began := time.Now()
	rs := &rsub{query: query, args: args}
	rs.onReady =
		func(at time.Time, reset bool, err error) {
			if err != nil {
				u.r.fail("subscribe "+query, err)
				return
			}
			if ttd != "" {
				u.r.lat.add("data "+ttd, at, at.Sub(began))
				ttd = ""
			}
			u.w.see(s, rs, conv)
			if u.r.onLive != nil {
				u.r.onLive(u, kind, at, reset)
			}
		}
	rs.onChange =
		func(op byte, level int, id string, row []byte, at time.Time) {
			switch {
			case kind == "items":
				if op == 'a' {
					u.w.delivered(s, "a:"+marker(row), at)
				}
				u.w.delivered(s, "i:"+id, at)
			case level == 0:
				u.w.delivered(s, "s:"+id, at)
			case level == 1 && op == 'a':
				u.w.delivered(s, "m:"+marker(row), at)
			}
		}
	return rs
}

// open connects and subscribes to the two lists.
func (u *vuser) open() {
	u.inbox = u.sub("inbox", map[string]any{"workspace": u.w.id}, "", "first load")
	u.items = u.sub("items", map[string]any{"workspace": u.w.id}, "", "first load")
	if u.r.cfg.subs < 2 {
		u.items = nil
	}
	if u.r.cfg.subs < 1 {
		u.inbox = nil
	}
	for _, s := range []*rsub{u.inbox, u.items} {
		if s != nil {
			u.c.subscribe(s)
		}
	}
	u.c.connect()
}

// live reports whether both lists have data.
func (u *vuser) live() bool {
	u.c.mu.Lock()
	defer u.c.mu.Unlock()
	return u.c.ready && (u.inbox == nil || u.inbox.ready) && (u.items == nil || u.items.ready)
}

func (u *vuser) sleep(d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-u.stop:
		return false
	}
}

// run is the life of the user until stop is closed.
func (u *vuser) run(think time.Duration) {
	defer close(u.ended)
	pause := func() bool { return u.sleep(time.Duration(rand.ExpFloat64() * float64(think))) }
	for pause() {
		u.act()
	}
}

func (u *vuser) end() { close(u.stop) }

var actions = []struct {
	name   string
	weight int
}{
	{"send", 30}, {"edit", 25}, {"add", 8}, {"remove", 8}, {"status", 4}, {"conversation", 12}, {"navigate", 8}, {"reconnect", 5},
}

func (u *vuser) act() {
	n := rand.IntN(100)
	for _, a := range actions {
		if n -= a.weight; n < 0 {
			u.r.actions.Add(1)
			switch a.name {
			case "conversation":
				u.conversation()
			case "navigate": // to another page and back
				u.w.unsee(seer{u, "items"}, u.items)
				u.c.unsubscribe(u.items)
				u.sleep(time.Duration(500+rand.IntN(2500)) * time.Millisecond)
				u.items = u.sub("items", map[string]any{"workspace": u.w.id}, "", "navigate")
				u.c.subscribe(u.items)
			case "reconnect":
				u.c.disconnect()
				u.sleep(time.Duration(200+rand.IntN(2000)) * time.Millisecond)
				u.c.reconnect()
			default:
				u.write(a.name, true)
			}
			return
		}
	}
}

// conversation opens one, reads, types, answers sometimes, and leaves.
func (u *vuser) conversation() {
	conv := u.w.stable[rand.IntN(len(u.w.stable))]
	args := map[string]any{"conversation": conv}
	s := u.c.subscribe(u.sub("detail", args, conv, "conversation"))
	began := time.Now()
	var once sync.Once
	room := u.c.join("conversation", args, map[string]bool{"typing": false}, func(at time.Time) {
		once.Do(func() { u.r.lat.add("data presence", at, at.Sub(began)) })
	})
	u.sleep(time.Duration(500+rand.IntN(1500)) * time.Millisecond)
	u.c.setState(room, map[string]bool{"typing": true})
	u.sleep(time.Duration(300+rand.IntN(1200)) * time.Millisecond)
	u.c.setState(room, map[string]bool{"typing": false})
	u.c.leave(room)
	u.w.unsee(seer{u, "detail"}, s)
	u.c.unsubscribe(s)
}

var filler = strings.Repeat("words of a usual length ", 200)

// write does one write; wait: until it is acknowledged. It returns false when
// everything there is to change is being changed.
func (u *vuser) write(kind string, wait bool) bool {
	w, r := u.w, u.r
	id := r.nextWrite.Add(1)
	var method, key, busy string
	var args map[string]any
	var x *rwrite
	onOK := func(json.RawMessage) {}
	all := func(sub string) func(seer, string) bool { return func(s seer, _ string) bool { return s.sub == sub } }
	inConv := func(c string) func(seer, string) bool {
		return func(s seer, conv string) bool { return s.sub == "inbox" || s.sub == "detail" && conv == c }
	}
	w.mu.Lock()
	text := func(m string, words int) string { return fmt.Sprintf("%s %s%d %s", w.tag, m, id, filler[:words]) }
	switch kind {
	case "send":
		if busy = w.pick(w.stable); busy == "" {
			break
		}
		method, key = "messages.send", fmt.Sprint("m:m", id)
		args = map[string]any{"conversation": busy, "text": text("m", 20+rand.IntN(200))}
		x = w.begin("send", key, busy, inConv(busy))
	case "edit":
		if busy = w.pick(w.items); busy == "" {
			break
		}
		method, key = "items.update", "i:"+busy
		args = map[string]any{"id": busy}
		switch n := rand.IntN(100); {
		case n < 55:
			// with the text, so that a second "done" in a row is a change too
			args["done"], args["text"] = rand.IntN(2) == 0, text("e", 10)
		case n < 85:
			args["text"] = text("e", 10+rand.IntN(80))
		case n < 95:
			args["pos"], args["text"] = rand.Float64()*float64(realLayout.Items), text("e", 10)
		default:
			args["note"], args["text"] = filler[:4000], text("e", 10)
		}
		x = w.begin("edit", key, busy, all("items"))
	case "add":
		method, key = "items.add", fmt.Sprint("a:n", id)
		args = map[string]any{"workspace": w.id, "text": text("n", 10+rand.IntN(60))}
		x = w.begin("add", key, "", all("items"))
		onOK = func(res json.RawMessage) {
			var v struct{ ID string }
			_ = json.Unmarshal(res, &v)
			w.mu.Lock()
			w.items = append(w.items, v.ID)
			w.mu.Unlock()
		}
	case "remove":
		if busy = w.pick(w.items); busy == "" || len(w.items) < 10 {
			busy = ""
			break
		}
		method, key = "items.remove", "i:"+busy
		args = map[string]any{"id": busy}
		for i, it := range w.items {
			if it == busy {
				w.items = append(w.items[:i:i], w.items[i+1:]...)
				break
			}
		}
		x = w.begin("remove", key, busy, all("items"))
	case "status":
		if busy = w.pick(w.toggle); busy == "" {
			break
		}
		method, key = "conversations.setStatus", "s:"+busy
		status := "closed"
		if !w.open[busy] {
			status = "open"
		}
		w.open[busy] = !w.open[busy]
		args = map[string]any{"conversation": busy, "status": status}
		x = w.begin("status", key, busy, inConv(busy))
	}
	w.mu.Unlock()
	if x == nil {
		return false
	}
	led := r.ledger.begin(kind, id)
	answered := make(chan struct{})
	u.c.call(method, args, func(at time.Time, res json.RawMessage, err error) {
		defer close(answered)
		if err != nil {
			w.cancel(key, x)
			if err != errClosed {
				r.fail(method, err)
			}
			return
		}
		r.acked.Add(1)
		r.ackedAll.Add(1)
		led.acked(at)
		r.lat.add("ack "+kind, at, at.Sub(x.start))
		onOK(res)
		w.mu.Lock()
		x.acked = true
		w.done(key, x)
		w.mu.Unlock()
	})
	if wait {
		select {
		case <-answered:
		case <-time.After(60 * time.Second):
			r.fail(method, errTimeout)
		}
	}
	return true
}
