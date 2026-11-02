// Package cojson is a Go port of the Jazz sync server (cojson 0.20.19,
// jazz-run sync). It stores opaque CoValue headers and per-session
// transaction logs and relays them. It does not decrypt content and does
// not verify signatures; receiving clients still do.
package cojson

import "strings"

// MaxRecommendedTxSize matches cojson TRANSACTION_CONFIG.MAX_RECOMMENDED_TX_SIZE.
// Content messages are split near this boundary, and signature checkpoints
// are recorded when a stored batch crosses it.
var MaxRecommendedTxSize = 100 * 1024

const (
	PriorityHigh   = 0
	PriorityMedium = 3
	PriorityLow    = 6
)

// KnownState is what a peer or a CoValue claims to have.
// Session counts are the number of transactions in that session.
type KnownState struct {
	Header   bool
	Sessions map[string]int
}

func emptySessions() map[string]int {
	return map[string]int{}
}

func cloneSessions(in map[string]int) map[string]int {
	out := emptySessions()
	for k, v := range in {
		out[k] = v
	}
	return out
}

func mergeMaxSessions(dst, src map[string]int) {
	for id, n := range src {
		if n > dst[id] {
			dst[id] = n
		}
	}
}

// IsRawCoID reports whether id is shaped like a cojson CoValue id.
func IsRawCoID(id string) bool {
	return strings.HasPrefix(id, "co_z")
}

// IsDeleteSession reports cojson delete sessions, which end in '$'.
func IsDeleteSession(sessionID string) bool {
	return sessionID != "" && sessionID[len(sessionID)-1] == '$'
}

// PeerHasAllContent is true when the peer already has the header (if we do)
// and at least as many transactions as storage for every session.
func PeerHasAllContent(storage KnownState, peer *KnownState) bool {
	if peer == nil {
		return false
	}
	if !peer.Header && storage.Header {
		return false
	}
	return isSubset(storage.Sessions, peer.Sessions)
}

func isSubset(current, target map[string]int) bool {
	for id, n := range current {
		if n > target[id] {
			return false
		}
	}
	return true
}

// KnownStateToSend returns session counts the sender has that the target lacks.
func KnownStateToSend(current, target map[string]int) map[string]int {
	out := emptySessions()
	for id, n := range current {
		if n > target[id] {
			out[id] = n
		}
	}
	return out
}
