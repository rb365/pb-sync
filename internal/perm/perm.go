// Package perm is the permissions seam.
//
// The first milestone allows every query and transaction. A later checker can
// compile PocketBase record rules with cel-go. Suggested bindings when that
// lands:
//
//   - auth.id, auth.email  — the app user authenticated by the init refresh token
//   - data                  — the row being read
//   - newData               — the row being written
//
// PocketBase auth would map onto Instant's handshake like this: a PocketBase
// auth record id becomes a $users entity id, and the PocketBase auth token is
// presented as the init refresh-token. This package does not perform that
// mapping yet. See docs/GAPS.md.
package perm

import "encoding/json"

// Checker gates queries and transactions. Returning a non-nil error rejects
// the operation before it touches SQLite.
type Checker interface {
	CheckQuery(appID string, query json.RawMessage) error
	CheckTransact(appID string, steps json.RawMessage) error
}

// AllowAll accepts every operation. It is the default checker.
type AllowAll struct{}

func (AllowAll) CheckQuery(string, json.RawMessage) error { return nil }

func (AllowAll) CheckTransact(string, json.RawMessage) error { return nil }
