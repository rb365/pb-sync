package electric

import (
	"context"
	"sync"
	"time"
)

// Hub wakes long-poll and SSE readers after a committed shape-log append.
// Waiting on the channel returned by arm is race-free with Notify:
// the caller arms before it reads, so a notify that lands during the read
// closes the channel it is about to select on.
type Hub struct {
	mu sync.Mutex
	ch chan struct{}
}

func NewHub() *Hub {
	return &Hub{ch: make(chan struct{})}
}

func (h *Hub) arm() <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ch
}

func (h *Hub) Notify() {
	h.mu.Lock()
	close(h.ch)
	h.ch = make(chan struct{})
	h.mu.Unlock()
}

func (h *Hub) wait(ctx context.Context, armed <-chan struct{}, timeout time.Duration) bool {
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-armed:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}
