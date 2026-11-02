// Package repsync is a Replicache-style push/pull backend on SQLite.
//
// Strategy: row versioning (https://doc.replicache.dev/strategies/row-version).
// Each domain row stores a monotonic version. A pull records the key→version
// map the client was shown (a client view record) and the next pull diffs
// that map. The client view for this app is every channel plus the newest
// N messages per channel (N comes from the profile, default 120, 0 = all).
// That is the partial-sync case row versioning is for; a single global
// version cookie cannot express "newest 120 of 5000" without shipping the
// rest. SQLite already serializes writers, so the global-version strategy's
// extra lock would not buy concurrency here.
package repsync

import "errors"

const (
	// SchemaVersion is the client-view schema both sides must agree on.
	SchemaVersion = "chat-v1"
	// DefaultMessageLimit is the per-channel window when a profile has no
	// stored query. Zero means the entire history.
	DefaultMessageLimit = 120
	// MaxMutations is a sanity cap on one push body.
	MaxMutations = 5000
	// MaxSeedMessages caps the bench seed endpoint.
	MaxSeedMessages = 20000
)

// ErrUnauthorized means the caller does not own the client group or client.
var ErrUnauthorized = errors.New("unauthorized")

// ErrBadRequest is a malformed push/pull that was not applied.
var ErrBadRequest = errors.New("bad request")

// ErrFuture means a mutation id skipped ahead of lastMutationID+1.
// The batch is rejected and nothing from it is committed.
var ErrFuture = errors.New("mutation id from the future")

// PermanentError is a mutation that can never succeed. The server still
// advances lastMutationID so the client is not stuck retrying it.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string {
	if e.Err == nil {
		return "permanent mutation error"
	}
	return e.Err.Error()
}

func (e *PermanentError) Unwrap() error { return e.Err }

func permanent(err error) error { return &PermanentError{Err: err} }

// VersionError is the protocol's VersionNotSupported response.
type VersionError struct {
	Kind string // "pull", "push", or "schema"
}

func (e *VersionError) Error() string { return "version not supported" }

// Mutation is one entry in a push body.
type Mutation struct {
	ClientID  string  `json:"clientID"`
	ID        int64   `json:"id"`
	Name      string  `json:"name"`
	Args      any     `json:"args"`
	Timestamp float64 `json:"timestamp"`
}

// PushRequest is the documented Replicache push body (pushVersion 1).
type PushRequest struct {
	PushVersion   int        `json:"pushVersion"`
	ClientGroupID string     `json:"clientGroupID"`
	Mutations     []Mutation `json:"mutations"`
	ProfileID     string     `json:"profileID"`
	SchemaVersion string     `json:"schemaVersion"`
}

// Cookie is the row-version cookie: an order plus the CVR id.
type Cookie struct {
	Order int64  `json:"order"`
	CVRID string `json:"cvrID"`
}

// PullRequest is the documented Replicache pull body (pullVersion 1).
type PullRequest struct {
	PullVersion   int     `json:"pullVersion"`
	ClientGroupID string  `json:"clientGroupID"`
	Cookie        *Cookie `json:"cookie"`
	ProfileID     string  `json:"profileID"`
	SchemaVersion string  `json:"schemaVersion"`
}

// PatchOp is put, del, or clear.
type PatchOp struct {
	Op    string `json:"op"`
	Key   string `json:"key,omitempty"`
	Value any    `json:"value,omitempty"`
}

// PullResponse is the successful pull body. Error responses are a different
// JSON object (VersionNotSupported) produced by the HTTP layer.
type PullResponse struct {
	Cookie                Cookie           `json:"cookie"`
	LastMutationIDChanges map[string]int64 `json:"lastMutationIDChanges"`
	Patch                 []PatchOp        `json:"patch"`
}

// PushResult reports whether the caller should poke.
type PushResult struct {
	Processed int
}

// ChannelValue is the client-view shape of a channel. Version stays on the server.
type ChannelValue struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	CreatedAt int64  `json:"createdAt"`
}

// MessageValue is the client-view shape of a message.
type MessageValue struct {
	ID        string `json:"id"`
	ChannelID string `json:"channelID"`
	Author    string `json:"author"`
	Body      string `json:"body"`
	CreatedAt int64  `json:"createdAt"`
}

// QueryValue is the synced window size for this profile.
type QueryValue struct {
	MessageLimit int `json:"messageLimit"`
}

// SeedRequest bulk-inserts messages for benchmarks.
type SeedRequest struct {
	ChannelID      string `json:"channelID"`
	ChannelName    string `json:"channelName"`
	Messages       int    `json:"messages"`
	StartCreatedAt int64  `json:"startCreatedAt"`
}

// SeedResult is returned by the seed endpoint.
type SeedResult struct {
	ChannelID string `json:"channelID"`
	Messages  int    `json:"messages"`
	NewestID  string `json:"newestID"`
}

// WindowRequest sets a profile's message window without a mutation.
// The bench uses it so the timed pull is not mixed with a setWindow push.
type WindowRequest struct {
	ProfileID    string `json:"profileID"`
	MessageLimit int    `json:"messageLimit"`
}
