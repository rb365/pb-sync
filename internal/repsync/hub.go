package repsync

import "sync"

// Hub is the poke fanout. A poke carries no data; it only tells
// connected clients to pull. Slow subscribers coalesce to one signal.
type Hub struct {
	mu   sync.Mutex
	next int
	subs map[int]chan struct{}
}

// NewHub returns an empty fanout.
func NewHub() *Hub {
	return &Hub{subs: map[int]chan struct{}{}}
}

// Subscribe registers a listener. The channel has buffer 1 so a burst of
// pushes collapses into a single poke.
func (h *Hub) Subscribe() (int, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.next++
	id := h.next
	ch := make(chan struct{}, 1)
	h.subs[id] = ch
	return id, ch
}

// Unsubscribe drops a listener. It does not close the channel; Broadcast
// may still be ranging a previous snapshot only under the lock, and a
// close racing a send would panic.
func (h *Hub) Unsubscribe(id int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.subs, id)
}

// Broadcast wakes every subscriber.
func (h *Hub) Broadcast() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Subscribers is for tests.
func (h *Hub) Subscribers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}
