package repsync

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"github.com/pocketbase/dbx"
)

// Engine runs push, pull, and bench writes against a dbx database.
// Transact must provide a real SQLite transaction. PocketBase wires this
// to App.RunInTransaction so effects and lastMutationID commit together.
type Engine struct {
	transact func(fn func(db dbx.Builder) error) error
	log      func(msg string, args ...any)
}

// New builds an engine. log may be nil.
func New(transact func(fn func(dbx.Builder) error) error, log func(msg string, args ...any)) *Engine {
	return &Engine{transact: transact, log: log}
}

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

func validID(s string) bool { return idPattern.MatchString(s) }

// UserID reads the Replicache Authorization bearer token. The demo treats a
// missing or malformed token as the shared user "public".
func UserID(authorization string) string {
	const prefix = "Bearer "
	h := strings.TrimSpace(authorization)
	if strings.HasPrefix(h, prefix) {
		id := strings.TrimSpace(strings.TrimPrefix(h, prefix))
		if validID(id) {
			return id
		}
	}
	return "public"
}

func newCVRID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// SetWindow sets the profile's message window directly. Benchmarks use
// this so a timed pull is not preceded by a setWindow mutation. The chat
// UI uses the setWindow mutator instead.
func (e *Engine) SetWindow(profileID string, limit int) error {
	return e.transact(func(db dbx.Builder) error {
		err := writeWindow(db, profileID, limit)
		var pe *PermanentError
		if asPermanent(err, &pe) {
			return fmt.Errorf("%w: %s", ErrBadRequest, pe.Error())
		}
		return err
	})
}

// Seed inserts messages for the initial-load benchmark. IDs are s000000
// upward so the newest row is the highest id and createdAt.
func (e *Engine) Seed(req SeedRequest) (SeedResult, error) {
	if !validID(req.ChannelID) {
		return SeedResult{}, fmt.Errorf("%w: channel id", ErrBadRequest)
	}
	name := req.ChannelName
	if name == "" {
		name = req.ChannelID
	}
	if len(name) > 80 {
		return SeedResult{}, fmt.Errorf("%w: channel name", ErrBadRequest)
	}
	if req.Messages < 0 || req.Messages > MaxSeedMessages {
		return SeedResult{}, fmt.Errorf("%w: message count", ErrBadRequest)
	}
	start := req.StartCreatedAt
	if start <= 0 {
		start = 1_700_000_000_000
	}
	err := e.transact(func(db dbx.Builder) error {
		var n int
		if err := db.NewQuery(`SELECT COUNT(*) FROM channel WHERE id = {:id}`).
			Bind(dbx.Params{"id": req.ChannelID}).Row(&n); err != nil {
			return err
		}
		need := req.Messages
		if n == 0 {
			need++
		}
		var ver0 int64
		var err error
		if need > 0 {
			ver0, err = allocVersions(db, need)
			if err != nil {
				return err
			}
		}
		next := ver0
		if n == 0 {
			if _, err = db.NewQuery(
				`INSERT INTO channel (id, name, created_at, version) VALUES ({:id}, {:name}, {:created}, {:ver})`,
			).Bind(dbx.Params{
				"id": req.ChannelID, "name": name, "created": start, "ver": next,
			}).Execute(); err != nil {
				return err
			}
			next++
		}
		for i := 0; i < req.Messages; i++ {
			id := fmt.Sprintf("s%06d", i)
			body := fmt.Sprintf("bench message %d — the quick brown fox jumps over the lazy dog", i)
			if _, err = db.NewQuery(
				`INSERT INTO message (id, channel_id, author, body, created_at, version)
				 VALUES ({:id}, {:channel}, {:author}, {:body}, {:created}, {:ver})`,
			).Bind(dbx.Params{
				"id": id, "channel": req.ChannelID, "author": "Bench",
				"body": body, "created": start + int64(i), "ver": next + int64(i),
			}).Execute(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return SeedResult{}, err
	}
	newest := ""
	if req.Messages > 0 {
		newest = fmt.Sprintf("s%06d", req.Messages-1)
	}
	return SeedResult{ChannelID: req.ChannelID, Messages: req.Messages, NewestID: newest}, nil
}
