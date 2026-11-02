// Package store is the SQLite replica behind the Zero sync protocol.
// PocketBase record hooks append a changelog row inside the same
// transaction as the write. Sync diffs query results between two
// changelog versions instead of maintaining an incremental view.
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"zero-pocketbase/internal/lexi"
	"zero-pocketbase/internal/zql"
)

// ErrCookieAhead means the client's cookie is past this replica.
var ErrCookieAhead = errors.New("base cookie is ahead of the server")

// ErrLMIDAhead means the client's last mutation id is past this replica.
var ErrLMIDAhead = errors.New("last mutation id is ahead of the server")

// ErrOOO is an out-of-order mutation id. The transaction is rolled back
// and the LMID is not consumed.
var ErrOOO = errors.New("out of order mutation")

// Planner turns a named query (the modern 1.11 wire shape) into an AST.
type Planner interface {
	Plan(name string, args []any) (zql.AST, error)
}

// Mutator runs one custom mutator inside the caller's transaction.
type Mutator interface {
	Apply(tx core.App, name string, args []any) error
}

// Store owns replica metadata and the changelog.
type Store struct {
	app     core.App
	planner Planner
	mutator Mutator
	kick    func()

	mu    sync.Mutex
	owner int64
	depth int

	// batchVer is the version of the transaction the current goroutine
	// is writing. Hooks append changelog rows to it.
	batchVer int64
	batchSeq int
}

// New binds changelog hooks. Ensure must run after the app is bootstrapped.
func New(app core.App, planner Planner, mutator Mutator) *Store {
	s := &Store{app: app, planner: planner, mutator: mutator}
	s.bindHooks()
	return s
}

// SetKick registers a non-blocking callback invoked after a committed write.
func (s *Store) SetKick(fn func()) { s.kick = fn }

func (s *Store) scheduleKick() {
	if s.kick == nil {
		return
	}
	s.kick()
}

// Ensure creates replica collections and internal tables.
func (s *Store) Ensure() error {
	s.lock()
	defer s.unlock()
	return s.ensureSchema()
}

func (s *Store) bindHooks() {
	note := func(op string) func(*core.RecordEvent) error {
		return func(e *core.RecordEvent) error {
			if !isReplica(e.Record.Collection().Name) {
				return e.Next()
			}
			if err := s.onWrite(e, op); err != nil {
				return err
			}
			return e.Next()
		}
	}
	s.app.OnRecordCreateExecute().BindFunc(note("put"))
	s.app.OnRecordUpdateExecute().BindFunc(note("put"))
	s.app.OnRecordDeleteExecute().BindFunc(note("del"))
}

func (s *Store) onWrite(e *core.RecordEvent, op string) error {
	s.lock()
	held := false
	if s.batchVer == 0 {
		if _, err := s.allocVersion(e.App); err != nil {
			s.unlock()
			return err
		}
		if e.App.IsTransactional() {
			held = true
			e.App.TxInfo().OnComplete(func(txErr error) error {
				s.batchVer = 0
				s.batchSeq = 0
				s.unlock()
				if txErr == nil {
					s.scheduleKick()
				}
				return nil
			})
		}
	}
	err := s.writeChange(e, op)
	if !held {
		s.unlock()
	}
	return err
}

func (s *Store) writeChange(e *core.RecordEvent, op string) error {
	rec := e.Record
	table := rec.Collection().Name
	cols := replicaCols[table]
	pk := rec.Id
	var before, after map[string]any
	switch op {
	case "del":
		before = rowFromRecord(rec, cols)
	default:
		if rec.IsNew() {
			after = rowFromRecord(rec, cols)
		} else {
			before = rowFromRecord(rec.Original(), cols)
			after = rowFromRecord(rec, cols)
			op = "put"
		}
	}
	var beforeJSON, afterJSON any
	if before != nil {
		b, err := json.Marshal(before)
		if err != nil {
			return err
		}
		beforeJSON = string(b)
	}
	if after != nil {
		b, err := json.Marshal(after)
		if err != nil {
			return err
		}
		afterJSON = string(b)
	}
	s.batchSeq++
	return exec(e.App.NonconcurrentDB(), `
		INSERT INTO zero_change(version, seq, table_name, pk, op, before_json, after_json)
		VALUES ({:v}, {:seq}, {:t}, {:pk}, {:op}, {:b}, {:a})
	`, dbx.Params{
		"v": s.batchVer, "seq": s.batchSeq, "t": table, "pk": pk, "op": op,
		"b": beforeJSON, "a": afterJSON,
	})
}

// Transact runs fn in one replica version. The version is allocated inside
// the SQLite transaction and disappears if fn returns an error.
func (s *Store) Transact(fn func(tx core.App) error) error {
	s.lock()
	defer s.unlock()
	err := s.app.RunInTransaction(func(tx core.App) error {
		if _, err := s.allocVersion(tx); err != nil {
			return err
		}
		defer func() {
			s.batchVer = 0
			s.batchSeq = 0
		}()
		return fn(tx)
	})
	if err == nil {
		s.scheduleKick()
	}
	return err
}

func (s *Store) allocVersion(app core.App) (int64, error) {
	var v int64
	err := app.NonconcurrentDB().NewQuery(`
		UPDATE zero_meta SET value = CAST(value AS INTEGER) + 1
		WHERE key = 'head'
		RETURNING CAST(value AS INTEGER)
	`).Row(&v)
	if err != nil {
		return 0, fmt.Errorf("alloc version: %w", err)
	}
	s.batchVer = v
	s.batchSeq = 0
	return v, nil
}

func (s *Store) head(db dbx.Builder) (int64, error) {
	var v int64
	err := db.NewQuery(`SELECT CAST(value AS INTEGER) FROM zero_meta WHERE key = 'head'`).Row(&v)
	if err != nil {
		return 0, err
	}
	return v, nil
}

// Exists reports whether a replica row is already stored.
func (s *Store) Exists(table, id string) bool {
	_, err := s.app.FindRecordById(table, id)
	return err == nil
}

// Head is the current replica version.
func (s *Store) Head() (int64, error) {
	s.lock()
	defer s.unlock()
	return s.head(s.app.DB())
}

// CheckConnect rejects cookies or lmids the server cannot serve.
func (s *Store) CheckConnect(group, client, baseCookie string, lmid int64) error {
	s.lock()
	defer s.unlock()
	h, err := s.head(s.app.DB())
	if err != nil {
		return err
	}
	if baseCookie != "" {
		v, err := lexi.Decode(baseCookie)
		if err != nil {
			return ErrCookieAhead
		}
		if int64(v) > h {
			return ErrCookieAhead
		}
	}
	got, err := s.lmid(s.app.DB(), group, client)
	if err != nil {
		return err
	}
	if lmid > got {
		return ErrLMIDAhead
	}
	return nil
}

func (s *Store) lmid(db dbx.Builder, group, client string) (int64, error) {
	var v int64
	err := db.NewQuery(`
		SELECT last_mutation_id FROM zero_client
		WHERE client_group_id = {:g} AND client_id = {:c}
	`).Bind(dbx.Params{"g": group, "c": client}).Row(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return v, err
}

// GroupLMIDs returns the confirmed mutation id of every client in the group.
func (s *Store) GroupLMIDs(group string) (map[string]int64, error) {
	s.lock()
	defer s.unlock()
	return s.groupLMIDs(s.app.DB(), group)
}

func (s *Store) groupLMIDs(db dbx.Builder, group string) (map[string]int64, error) {
	type row struct {
		ClientID string `db:"client_id"`
		LMID     int64  `db:"last_mutation_id"`
	}
	var rows []row
	err := db.NewQuery(`
		SELECT client_id, last_mutation_id FROM zero_client WHERE client_group_id = {:g}
	`).Bind(dbx.Params{"g": group}).All(&rows)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		out[r.ClientID] = r.LMID
	}
	return out, nil
}
