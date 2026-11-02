package cojson

import (
	"encoding/json"
	"sync"

	"github.com/pocketbase/dbx"
)

// Outbound is one websocket text frame for one peer.
type Outbound struct {
	Peer string
	Data []byte
}

// Stats is the /cojson/stats payload.
type Stats struct {
	CoValues     int `json:"coValues"`
	Sessions     int `json:"sessions"`
	Transactions int `json:"transactions"`
	Peers        int `json:"peers"`
}

// Engine is the cojson sync server for peers connected as role "client",
// matching jazz-run. It does not verify signatures and does not decrypt.
// Inbound expectContentUntil is ignored for that reason: stock sync strips
// it on client-role peers. Receiving clients still verify.
type Engine struct {
	store *Store
	mu    sync.Mutex
	peers map[string]*peer
}

func NewEngine(db *dbx.DB) (*Engine, error) {
	store, err := NewStore(db)
	if err != nil {
		return nil, err
	}
	return NewEngineFromStore(store), nil
}

type peer struct {
	id      string
	closed  bool
	known   map[string]*peerKnown
	told    map[string]struct{}
	pending map[string]map[string]struct{} // reconcile batch id -> covalue ids
}

type peerKnown struct {
	header     bool
	sessions   map[string]int
	optimistic *KnownState
}

func NewEngineFromStore(store *Store) *Engine {
	return &Engine{
		store: store,
		peers: map[string]*peer{},
	}
}

func (e *Engine) AddPeer(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.peers[id] = &peer{
		id:      id,
		known:   map[string]*peerKnown{},
		told:    map[string]struct{}{},
		pending: map[string]map[string]struct{}{},
	}
}

func (e *Engine) RemovePeer(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.peers, id)
}

func (e *Engine) PeerCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.peers)
}

func (e *Engine) Stats() (Stats, error) {
	counts, err := e.store.Counts()
	if err != nil {
		return Stats{}, err
	}
	return Stats{
		CoValues:     counts.CoValues,
		Sessions:     counts.Sessions,
		Transactions: counts.Transactions,
		Peers:        e.PeerCount(),
	}, nil
}

// Handle applies one sync message and returns frames to write after the
// engine lock is released.
func (e *Engine) Handle(peerID string, msg inMessage) ([]Outbound, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.peers[peerID]
	if p == nil || p.closed {
		return nil, nil
	}
	var out []Outbound
	var err error
	switch msg.Action {
	case "reconcile":
		e.handleReconcile(p, msg, &out)
	case "reconcile-ack", "done", "ping", "":
		return nil, nil
	default:
		if !IsRawCoID(msg.ID) {
			return nil, nil
		}
		switch msg.Action {
		case "load":
			err = e.handleLoad(p, msg, &out)
		case "known":
			if msg.IsCorrection {
				err = e.handleCorrection(p, msg, &out)
			} else {
				err = e.handleKnown(p, msg, &out)
			}
		case "content":
			err = e.handleContent(p, msg, &out)
		default:
			return nil, nil
		}
	}
	return out, err
}

func (e *Engine) handleLoad(p *peer, msg inMessage, out *[]Outbound) error {
	// load replaces the peer's known state instead of merging it.
	p.setKnown(msg.ID, knownFromInbound(msg))
	cv, err := e.store.Get(msg.ID)
	if err != nil {
		return err
	}
	if cv == nil || len(cv.Header) == 0 {
		p.tell(msg.ID)
		*out = append(*out, knownFrame(p.id, msg.ID, false, emptySessions(), false))
		return nil
	}
	return e.sendNewContent(p, msg.ID, true, map[string]struct{}{}, out)
}

func (e *Engine) handleKnown(p *peer, msg inMessage, out *[]Outbound) error {
	p.combine(msg.ID, knownFromInbound(msg))
	cv, err := e.store.Get(msg.ID)
	if err != nil {
		return err
	}
	if cv != nil && len(cv.Header) > 0 {
		if err := e.sendNewContent(p, msg.ID, false, map[string]struct{}{}, out); err != nil {
			return err
		}
	}
	e.completeReconcile(p, msg.ID, out)
	return nil
}

func (e *Engine) handleCorrection(p *peer, msg inMessage, out *[]Outbound) error {
	p.setKnown(msg.ID, knownFromInbound(msg))
	cv, err := e.store.Get(msg.ID)
	if err != nil {
		return err
	}
	if cv != nil && len(cv.Header) > 0 {
		if err := e.sendNewContent(p, msg.ID, false, map[string]struct{}{}, out); err != nil {
			return err
		}
	}
	e.completeReconcile(p, msg.ID, out)
	return nil
}

func (e *Engine) handleContent(p *peer, msg inMessage, out *[]Outbound) error {
	// jazz-run's peers are role "client", and handleNewContent drops
	// expectContentUntil for that role. We do the same.
	cv, err := e.store.Get(msg.ID)
	if err != nil {
		return err
	}
	if (cv == nil || len(cv.Header) == 0) && len(msg.HeaderObj) == 0 {
		p.tell(msg.ID)
		*out = append(*out, knownFrame(p.id, msg.ID, false, emptySessions(), true))
		e.completeReconcile(p, msg.ID, out)
		return nil
	}
	if cv == nil {
		cv = newCoValue(msg.ID)
	}

	wasDeleted := cv.Deleted
	var plans []appendPlan
	validSessions := emptySessions()
	invalid := false
	willDelete := cv.Deleted
	for _, sess := range msg.New {
		if wasDeleted && !IsDeleteSession(sess.ID) {
			continue
		}
		currentLen := 0
		bytesSince := 0
		if existing := cv.Sessions[sess.ID]; existing != nil {
			currentLen = len(existing.Txs)
			bytesSince = existing.BytesSinceLastSignature
		}
		plan, gap := PlanAppend(currentLen, bytesSince, sess.After, sess.Txs, sess.Sig)
		if gap {
			invalid = true
			continue
		}
		if plan.Noop {
			continue
		}
		plan.SessionID = sess.ID
		plans = append(plans, plan)
		validSessions[sess.ID] = sess.After + len(sess.Txs)
		if IsDeleteSession(sess.ID) {
			willDelete = true
		}
	}

	needHeader := len(msg.HeaderObj) > 0 && len(cv.Header) == 0
	if needHeader || len(plans) > 0 || (willDelete && !cv.Deleted) {
		header := []byte(nil)
		if needHeader {
			header = msg.HeaderObj
		}
		if err := e.store.Commit(cv, header, plans, willDelete); err != nil {
			return err
		}
	}

	if cv.Deleted {
		p.combine(msg.ID, knownFromContent(msg, msg.New))
	} else {
		p.combine(msg.ID, KnownState{Header: len(msg.HeaderObj) > 0, Sessions: validSessions})
	}

	if invalid {
		ks := cv.Known()
		*out = append(*out, knownFrame(p.id, msg.ID, ks.Header, ks.Sessions, true))
	} else if cv.Deleted {
		*out = append(*out, Outbound{Peer: p.id, Data: e.stopSyncing(cv, p, msg.ID)})
	} else {
		ks := cv.Known()
		*out = append(*out, knownFrame(p.id, msg.ID, ks.Header, ks.Sessions, false))
	}
	p.tell(msg.ID)
	e.completeReconcile(p, msg.ID, out)

	if len(plans) > 0 || needHeader {
		return e.fanout(msg.ID, out)
	}
	return nil
}

func (e *Engine) handleReconcile(p *peer, msg inMessage, out *[]Outbound) {
	if len(msg.Values) == 0 {
		*out = append(*out, reconcileAck(p.id, msg.ID))
		return
	}
	pending := map[string]struct{}{}
	for _, pair := range msg.Values {
		id := pair[0]
		if !IsRawCoID(id) {
			continue
		}
		// shortHash (blake3, 19 bytes, base58, prefix shortHash_z) is not
		// implemented. Every stored entry is treated as a mismatch, which is
		// what the client does when the hash differs: it receives load and
		// uploads the delta. Default clients leave reconciliation off.
		cv, err := e.store.Get(id)
		if err != nil {
			continue
		}
		pending[id] = struct{}{}
		p.tell(id)
		if cv == nil || len(cv.Header) == 0 {
			*out = append(*out, loadFrame(p.id, id, false, emptySessions()))
			continue
		}
		ks := cv.Known()
		*out = append(*out, loadFrame(p.id, id, ks.Header, ks.Sessions))
	}
	if len(pending) == 0 {
		*out = append(*out, reconcileAck(p.id, msg.ID))
		return
	}
	p.pending[msg.ID] = pending
}

func (e *Engine) completeReconcile(p *peer, id string, out *[]Outbound) {
	var done []string
	for batchID, set := range p.pending {
		if _, ok := set[id]; !ok {
			continue
		}
		delete(set, id)
		if len(set) == 0 {
			done = append(done, batchID)
		}
	}
	for _, batchID := range done {
		delete(p.pending, batchID)
		*out = append(*out, reconcileAck(p.id, batchID))
	}
}

func (e *Engine) fanout(id string, out *[]Outbound) error {
	for _, p := range e.peers {
		if p.closed {
			continue
		}
		if _, ok := p.known[id]; !ok {
			continue
		}
		if err := e.sendNewContent(p, id, false, map[string]struct{}{}, out); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) sendNewContent(p *peer, id string, force bool, seen map[string]struct{}, out *[]Outbound) error {
	if _, ok := seen[id]; ok {
		return nil
	}
	seen[id] = struct{}{}
	cv, err := e.store.Get(id)
	if err != nil {
		return err
	}
	if cv == nil || len(cv.Header) == 0 {
		return nil
	}
	// Connected sockets are role "client", so dependencies are sent first.
	for _, dep := range cv.DependencyIDs() {
		if err := e.sendNewContent(p, dep, false, seen, out); err != nil {
			return err
		}
	}
	var peerState *KnownState
	if pk := p.known[id]; pk != nil {
		view := pk.optimisticView()
		peerState = &view
	}
	pieces := BuildContentPieces(cv, peerState)
	if len(pieces) > 0 {
		for _, piece := range pieces {
			*out = append(*out, Outbound{Peer: p.id, Data: piece})
		}
		p.combineOptimistic(id, cv.Known())
	} else if force || !p.wasTold(id) {
		if cv.Deleted {
			*out = append(*out, Outbound{Peer: p.id, Data: e.stopSyncing(cv, p, id)})
		} else {
			ks := cv.Known()
			*out = append(*out, knownFrame(p.id, id, ks.Header, ks.Sessions, false))
		}
	}
	p.tell(id)
	return nil
}

func (e *Engine) stopSyncing(cv *CoValue, p *peer, id string) []byte {
	ks := cv.Known()
	if pk := p.known[id]; pk != nil {
		mergeMaxSessions(ks.Sessions, pk.view().Sessions)
	}
	return marshalKnown("known", id, ks.Header, ks.Sessions, false)
}

func (p *peer) ensure(id string) *peerKnown {
	pk := p.known[id]
	if pk != nil {
		return pk
	}
	pk = &peerKnown{sessions: emptySessions()}
	p.known[id] = pk
	return pk
}

func (p *peer) setKnown(id string, ks KnownState) {
	pk := p.ensure(id)
	pk.set(ks)
}

func (p *peer) combine(id string, ks KnownState) {
	p.ensure(id).combine(ks)
}

func (p *peer) combineOptimistic(id string, ks KnownState) {
	p.ensure(id).combineOptimistic(ks)
}

func (p *peer) tell(id string) {
	p.told[id] = struct{}{}
}

func (p *peer) wasTold(id string) bool {
	_, ok := p.told[id]
	return ok
}

func (k *peerKnown) set(src KnownState) {
	k.header = src.Header
	k.sessions = cloneSessions(src.Sessions)
	k.optimistic = nil
}

func (k *peerKnown) combine(src KnownState) {
	if src.Header && !k.header {
		k.header = true
	}
	mergeMaxSessions(k.sessions, src.Sessions)
	if k.optimistic != nil {
		if src.Header && !k.optimistic.Header {
			k.optimistic.Header = true
		}
		mergeMaxSessions(k.optimistic.Sessions, src.Sessions)
	}
}

func (k *peerKnown) combineOptimistic(src KnownState) {
	if k.optimistic == nil {
		k.optimistic = &KnownState{Header: k.header, Sessions: cloneSessions(k.sessions)}
	}
	if src.Header && !k.optimistic.Header {
		k.optimistic.Header = true
	}
	mergeMaxSessions(k.optimistic.Sessions, src.Sessions)
}

func (k *peerKnown) view() KnownState {
	return KnownState{Header: k.header, Sessions: cloneSessions(k.sessions)}
}

func (k *peerKnown) optimisticView() KnownState {
	if k.optimistic != nil {
		return KnownState{Header: k.optimistic.Header, Sessions: cloneSessions(k.optimistic.Sessions)}
	}
	return k.view()
}

func knownFromInbound(msg inMessage) KnownState {
	header := false
	if msg.HeaderIsBool {
		header = msg.HeaderBool
	} else if len(msg.HeaderObj) > 0 {
		header = true
	}
	return KnownState{Header: header, Sessions: cloneSessions(msg.Sessions)}
}

func knownFromContent(msg inMessage, sessions []inSession) KnownState {
	ks := KnownState{Header: len(msg.HeaderObj) > 0, Sessions: emptySessions()}
	for _, sess := range sessions {
		ks.Sessions[sess.ID] = sess.After + len(sess.Txs)
	}
	return ks
}

func knownFrame(peerID, id string, header bool, sessions map[string]int, correction bool) Outbound {
	return Outbound{Peer: peerID, Data: marshalKnown("known", id, header, sessions, correction)}
}

func loadFrame(peerID, id string, header bool, sessions map[string]int) Outbound {
	return Outbound{Peer: peerID, Data: marshalKnown("load", id, header, sessions, false)}
}

func reconcileAck(peerID, id string) Outbound {
	buf, _ := json.Marshal(struct {
		Action string `json:"action"`
		ID     string `json:"id"`
	}{Action: "reconcile-ack", ID: id})
	return Outbound{Peer: peerID, Data: buf}
}
