package cojson

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Hub accepts cojson websocket peers, pings them, and writes engine frames
// after the protocol lock is released.
type Hub struct {
	engine *Engine
	mu     sync.Mutex
	peers  map[string]*peerConn
	seq    atomic.Uint64
}

func NewHub(engine *Engine) *Hub {
	return &Hub{
		engine: engine,
		peers:  map[string]*peerConn{},
	}
}

type peerConn struct {
	id   string
	conn *websocket.Conn
	done chan struct{}
	once sync.Once
	// out is drained by a dedicated writer so a stalled peer cannot block
	// the read loop that is acking someone else. jazz-run is single-threaded
	// and does not have this failure mode; a Go relay does.
	out chan []byte
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(32 << 20)
	pc := &peerConn{
		id:   h.peerID(r),
		conn: conn,
		done: make(chan struct{}),
		out:  make(chan []byte, 8192),
	}
	h.mu.Lock()
	h.peers[pc.id] = pc
	h.mu.Unlock()
	h.engine.AddPeer(pc.id)
	go h.writeLoop(pc)
	go h.ping(pc)
	h.readLoop(pc)
}

// Stats reports durable counts plus the number of open sockets.
func (h *Hub) Stats() (Stats, error) {
	stats, err := h.engine.Stats()
	if err != nil {
		return Stats{}, err
	}
	h.mu.Lock()
	stats.Peers = len(h.peers)
	h.mu.Unlock()
	return stats, nil
}

func (h *Hub) peerID(r *http.Request) string {
	host := r.RemoteAddr
	if host == "" {
		host = "peer"
	}
	n := h.seq.Add(1)
	return fmt.Sprintf("%s@%s#%d", host, time.Now().UTC().Format(time.RFC3339Nano), n)
}

func (h *Hub) ping(pc *peerConn) {
	send := func() bool {
		payload := fmt.Sprintf(`{"type":"ping","time":%d,"dc":"unknown"}`, time.Now().UnixMilli())
		return h.enqueue(pc, [][]byte{[]byte(payload)})
	}
	if !send() {
		return
	}
	ticker := time.NewTicker(1500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-pc.done:
			return
		case <-ticker.C:
			if !send() {
				return
			}
		}
	}
}

func (h *Hub) writeLoop(pc *peerConn) {
	for {
		select {
		case <-pc.done:
			return
		case msg := <-pc.out:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := pc.conn.Write(ctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				h.drop(pc)
				return
			}
		}
	}
}

func (h *Hub) readLoop(pc *peerConn) {
	defer h.drop(pc)
	ctx := context.Background()
	for {
		_, data, err := pc.conn.Read(ctx)
		if err != nil {
			return
		}
		payload := append([]byte(nil), data...)
		msgs, err := ParseFrame(payload)
		if err != nil {
			continue
		}
		var outs []Outbound
		failed := false
		for _, msg := range msgs {
			if msg.Action == "ping" || msg.Action == "" {
				continue
			}
			batch, err := h.engine.Handle(pc.id, msg)
			if err != nil {
				failed = true
				break
			}
			outs = append(outs, batch...)
		}
		h.deliver(outs)
		if failed {
			return
		}
	}
}

func (h *Hub) deliver(outs []Outbound) {
	if len(outs) == 0 {
		return
	}
	order := make([]string, 0, 2)
	index := map[string]int{}
	groups := make([][][]byte, 0, 2)
	for _, o := range outs {
		i, ok := index[o.Peer]
		if !ok {
			index[o.Peer] = len(order)
			order = append(order, o.Peer)
			groups = append(groups, nil)
			i = len(order) - 1
		}
		groups[i] = append(groups[i], o.Data)
	}
	for i, id := range order {
		pc := h.get(id)
		if pc == nil {
			continue
		}
		h.enqueue(pc, groups[i])
	}
}

func (h *Hub) get(id string) *peerConn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.peers[id]
}

func (h *Hub) enqueue(pc *peerConn, msgs [][]byte) bool {
	for _, msg := range msgs {
		select {
		case <-pc.done:
			return false
		case pc.out <- msg:
		default:
			h.drop(pc)
			return false
		}
	}
	return true
}

func (h *Hub) drop(pc *peerConn) {
	pc.once.Do(func() {
		close(pc.done)
		pc.conn.CloseNow()
		h.mu.Lock()
		if h.peers[pc.id] == pc {
			delete(h.peers, pc.id)
		}
		h.mu.Unlock()
		h.engine.RemovePeer(pc.id)
	})
}
