package store

import (
	"runtime"
	"strconv"
)

// goid is the current goroutine id. The store lock is re-entrant so a
// PocketBase record hook running on the mutator goroutine can append a
// changelog row without deadlocking against the transaction that holds it.
func goid() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	// "goroutine 123 ["
	const prefix = "goroutine "
	i := len(prefix)
	j := i
	for j < n && buf[j] != ' ' {
		j++
	}
	id, _ := strconv.ParseInt(string(buf[i:j]), 10, 64)
	return id
}

func (s *Store) lock() {
	gid := goid()
	if s.owner == gid {
		s.depth++
		return
	}
	s.mu.Lock()
	s.owner = gid
	s.depth = 1
}

func (s *Store) unlock() {
	if s.owner != goid() {
		panic("store unlock from non-owner")
	}
	s.depth--
	if s.depth == 0 {
		s.owner = 0
		s.mu.Unlock()
	}
}
