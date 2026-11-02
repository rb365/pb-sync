// Package hub is the Yjs document server: one in-memory room per document,
// an append-only SQLite update log, and both websocket dialects the
// bake-off cares about.
//
// y-websocket 3.x is served at /yjs/{doc...}. Each socket is one document
// and frames are unprefixed y-protocols messages (sync step 1, step 2,
// update, awareness, query awareness).
//
// Hocuspocus provider 4.x is served at /hocuspocus. Every data frame starts
// with the document address, one socket can carry several documents, and
// auth uses the 4.8 subtypes (token 0, permission denied 1, authenticated 2).
// The two clients are not wire-compatible with each other; putting them on
// one endpoint would break one of them. See docs/GAPS.md.
package hub

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/Deln0r/ygo"
	"github.com/Deln0r/ygo/persist"
	"golang.org/x/sync/singleflight"
)

const (
	defaultFlushEvery       = 32
	defaultIdle             = 2 * time.Minute
	defaultAwarenessTimeout = 30 * time.Second
	defaultReadLimit        = 64 << 20
	defaultMaxRooms         = 8192
	defaultMaxAwareness     = 4096
	keepaliveEvery          = 15 * time.Second
	sweepEvery              = 10 * time.Second
)

// Access is what an Authorizer returns. Code is a websocket close code in
// the 4400-4499 range so y-websocket stops reconnecting.
type Access struct {
	Allow    bool
	ReadOnly bool
	Code     int
	Reason   string
}

// Authorizer gates a document before any of its bytes are written to the
// socket. A nil Authorizer allows every document.
type Authorizer func(docName, token string, forceRead bool) (Access, error)

// Options configures a Hub. Zero values select the defaults.
type Options struct {
	Store            persist.Store
	Authorize        Authorizer
	FlushEvery       int
	IdleTimeout      time.Duration
	AwarenessTimeout time.Duration
	OriginPatterns   []string
	ReadLimit        int64
	MaxRooms         int
}

// Hub is safe for concurrent use.
type Hub struct {
	store      persist.Store
	auth       Authorizer
	flushEvery int
	idle       time.Duration
	awareFor   time.Duration
	origins    []string
	readLimit  int64
	maxRooms   int

	mu    sync.Mutex
	rooms map[string]*room
	sf    singleflight.Group

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

type room struct {
	name      string
	doc       *ygo.Doc
	aw        *ygo.Awareness
	mu        sync.Mutex
	conns     map[*client]struct{}
	pending   int
	flushing  bool
	evicted   bool
	lastEmpty time.Time
}

// New starts the idle, awareness, and keepalive loops.
func New(opts Options) *Hub {
	if opts.FlushEvery == 0 {
		opts.FlushEvery = defaultFlushEvery
	}
	if opts.FlushEvery < 0 {
		opts.FlushEvery = 0
	}
	if opts.IdleTimeout == 0 {
		opts.IdleTimeout = defaultIdle
	}
	if opts.AwarenessTimeout == 0 {
		opts.AwarenessTimeout = defaultAwarenessTimeout
	}
	if opts.ReadLimit == 0 {
		opts.ReadLimit = defaultReadLimit
	}
	if opts.MaxRooms == 0 {
		opts.MaxRooms = defaultMaxRooms
	}
	if len(opts.OriginPatterns) == 0 {
		opts.OriginPatterns = []string{"*"}
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &Hub{
		store:      opts.Store,
		auth:       opts.Authorize,
		flushEvery: opts.FlushEvery,
		idle:       opts.IdleTimeout,
		awareFor:   opts.AwarenessTimeout,
		origins:    opts.OriginPatterns,
		readLimit:  opts.ReadLimit,
		maxRooms:   opts.MaxRooms,
		rooms:      map[string]*room{},
		ctx:        ctx,
		cancel:     cancel,
	}
	h.wg.Add(1)
	go h.loop()
	return h
}

// Close stops background work, compacts every document, and closes the store.
// It is safe to call more than once.
func (h *Hub) Close() error {
	h.closeOnce.Do(func() {
		h.closeErr = h.close()
	})
	return h.closeErr
}

func (h *Hub) close() error {
	h.cancel()
	h.wg.Wait()
	h.mu.Lock()
	names := make([]string, 0, len(h.rooms))
	for name := range h.rooms {
		names = append(names, name)
	}
	h.mu.Unlock()
	var err error
	if h.store != nil {
		for _, name := range names {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			if ferr := h.store.Flush(ctx, name); ferr != nil && err == nil {
				err = ferr
			}
			cancel()
		}
		if cerr := h.store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// Stats reports the persisted update log for a document.
func (h *Hub) Stats(docName string) (updates int, nbytes int, err error) {
	if _, err = cleanDocName(docName); err != nil {
		return 0, 0, err
	}
	if h.store == nil {
		return 0, 0, errors.New("hub: no store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ups, err := h.store.GetUpdates(ctx, docName)
	if err != nil {
		return 0, 0, err
	}
	for _, u := range ups {
		nbytes += len(u)
	}
	return len(ups), nbytes, nil
}

// FlushDoc compacts one document immediately.
func (h *Hub) FlushDoc(docName string) error {
	if h.store == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := h.store.Flush(ctx, docName); err != nil {
		return err
	}
	if r := h.roomIf(docName); r != nil {
		r.mu.Lock()
		r.pending = 1
		r.mu.Unlock()
	}
	return nil
}

func (h *Hub) authorize(doc, token string, forceRead bool) (Access, error) {
	if h.auth == nil {
		return Access{Allow: true, ReadOnly: forceRead}, nil
	}
	return h.auth(doc, token, forceRead)
}

func (h *Hub) loop() {
	defer h.wg.Done()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	var lastSweep, lastKeep time.Time
	for {
		select {
		case <-h.ctx.Done():
			return
		case now := <-tick.C:
			h.evictIdle(now)
			if lastSweep.IsZero() || now.Sub(lastSweep) >= sweepEvery {
				lastSweep = now
				h.sweepAwareness()
			}
			if lastKeep.IsZero() || now.Sub(lastKeep) >= keepaliveEvery {
				lastKeep = now
				h.keepalive()
			}
		}
	}
}

func (h *Hub) roomIf(name string) *room {
	h.mu.Lock()
	r := h.rooms[name]
	h.mu.Unlock()
	if r == nil {
		return nil
	}
	r.mu.Lock()
	ev := r.evicted
	r.mu.Unlock()
	if ev {
		return nil
	}
	return r
}

func (h *Hub) getRoom(name string) (*room, error) {
	if r := h.roomIf(name); r != nil {
		return r, nil
	}
	v, err, _ := h.sf.Do(name, func() (any, error) {
		if r := h.roomIf(name); r != nil {
			return r, nil
		}
		r, err := h.loadRoom(name)
		if err != nil {
			return nil, err
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if cur := h.rooms[name]; cur != nil {
			cur.mu.Lock()
			ev := cur.evicted
			cur.mu.Unlock()
			if !ev {
				return cur, nil
			}
		}
		if len(h.rooms) >= h.maxRooms {
			return nil, errors.New("hub: too many documents")
		}
		h.rooms[name] = r
		return r, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*room), nil
}

func (h *Hub) loadRoom(name string) (*room, error) {
	var doc *ygo.Doc
	pending := 0
	if h.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		loaded, err := persist.LoadDoc(ctx, h.store, name, ygo.Options{})
		if err != nil {
			cancel()
			return nil, err
		}
		ups, uerr := h.store.GetUpdates(ctx, name)
		cancel()
		if uerr != nil {
			return nil, uerr
		}
		doc = loaded
		pending = len(ups)
	} else {
		doc = ygo.NewDoc()
	}
	aw := ygo.NewAwareness(doc.ClientID())
	aw.SetMaxClients(defaultMaxAwareness)
	return &room{
		name:      name,
		doc:       doc,
		aw:        aw,
		conns:     map[*client]struct{}{},
		pending:   pending,
		lastEmpty: time.Now(),
	}, nil
}

func (h *Hub) evictIdle(now time.Time) {
	h.mu.Lock()
	names := make([]string, 0)
	for name, r := range h.rooms {
		r.mu.Lock()
		idle := !r.evicted && len(r.conns) == 0 && !r.lastEmpty.IsZero() && now.Sub(r.lastEmpty) >= h.idle
		r.mu.Unlock()
		if idle {
			names = append(names, name)
		}
	}
	h.mu.Unlock()
	for _, name := range names {
		h.tryEvict(name, now)
	}
}

func (h *Hub) tryEvict(name string, now time.Time) {
	h.mu.Lock()
	r := h.rooms[name]
	if r == nil {
		h.mu.Unlock()
		return
	}
	r.mu.Lock()
	if r.evicted || len(r.conns) != 0 || r.lastEmpty.IsZero() || now.Sub(r.lastEmpty) < h.idle {
		r.mu.Unlock()
		h.mu.Unlock()
		return
	}
	r.evicted = true
	delete(h.rooms, name)
	r.mu.Unlock()
	h.mu.Unlock()
	if h.store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := h.store.Flush(ctx, name); err != nil {
		log.Printf("sable: flush on evict %s: %v", name, err)
	}
}

func (h *Hub) sweepAwareness() {
	h.mu.Lock()
	rooms := make([]*room, 0, len(h.rooms))
	for _, r := range h.rooms {
		rooms = append(rooms, r)
	}
	h.mu.Unlock()
	for _, r := range rooms {
		r.mu.Lock()
		if r.evicted {
			r.mu.Unlock()
			continue
		}
		ids := r.aw.SweepOutdated(h.awareFor)
		if len(ids) == 0 {
			r.mu.Unlock()
			continue
		}
		out := encodeAwareness(r.aw.Encode(ids))
		h.fanout(r, nil, out, true)
		r.mu.Unlock()
	}
}

func (h *Hub) keepalive() {
	h.mu.Lock()
	seen := map[*client]struct{}{}
	var all []*client
	for _, r := range h.rooms {
		r.mu.Lock()
		for c := range r.conns {
			if _, ok := seen[c]; ok {
				continue
			}
			seen[c] = struct{}{}
			all = append(all, c)
		}
		r.mu.Unlock()
	}
	h.mu.Unlock()
	for _, c := range all {
		if c.hocus {
			if !c.enqueue(encodePing()) {
				go c.shutdown(1013, "slow consumer")
			}
			continue
		}
		for _, doc := range c.docNames() {
			raw, ok := c.rawOf(doc)
			if !ok {
				continue
			}
			if !c.enqueue(prefix(raw, encodeAwarenessNone())) {
				go c.shutdown(1013, "slow consumer")
			}
		}
	}
}

// fanout delivers payload to every connection on r. Caller holds r.mu.
// except is skipped when includeExcept is false. payload is an unprefixed
// y-websocket message; each connection adds its own Hocuspocus address.
func (h *Hub) fanout(r *room, except *client, payload []byte, includeExcept bool) {
	for c := range r.conns {
		if c == except && !includeExcept {
			continue
		}
		raw, ok := c.rawOf(r.name)
		if !ok {
			continue
		}
		if !c.enqueue(prefix(raw, payload)) {
			go c.shutdown(1013, "slow consumer")
		}
	}
}

func (h *Hub) maybeFlush(r *room) {
	if h.store == nil || h.flushEvery <= 0 || r.pending < h.flushEvery || r.flushing {
		return
	}
	r.flushing = true
	name := r.name
	go func() {
		if h.ctx.Err() != nil {
			r.mu.Lock()
			r.flushing = false
			r.mu.Unlock()
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := h.store.Flush(ctx, name)
		var n int
		if err == nil {
			if ups, gerr := h.store.GetUpdates(ctx, name); gerr == nil {
				n = len(ups)
			} else {
				n = 1
			}
		}
		cancel()
		r.mu.Lock()
		r.flushing = false
		if err != nil {
			// Leave pending alone. The next stored update retries. Bumping
			// it here retried immediately and, once the store was closed,
			// forked a goroutine per failure.
			log.Printf("sable: flush %s: %v", name, err)
		} else {
			// pending counted every row the snapshot just absorbed, so it
			// stays large forever if we only ever raise it. That retriggers
			// Flush in a loop, and the loop holds SQLite's write lock so the
			// connection stops reading. n is the row count after the merge.
			r.pending = n
		}
		stopped := h.ctx.Err() != nil
		again := err == nil && !stopped && h.flushEvery > 0 && r.pending >= h.flushEvery && !r.flushing
		r.mu.Unlock()
		if again {
			r.mu.Lock()
			h.maybeFlush(r)
			r.mu.Unlock()
		}
	}()
}
