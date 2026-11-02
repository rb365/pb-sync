package cojson

import (
	"database/sql"
	"errors"
	"sync"

	"github.com/pocketbase/dbx"
	_ "modernc.org/sqlite"
)

// Store is the durable CoValue log. It keeps a lazy in-memory cache and
// writes each content batch in one SQLite transaction before mutating memory.
type Store struct {
	db   *dbx.DB
	mu   sync.Mutex
	mem  map[string]*CoValue
	miss map[string]struct{}
}

func NewStore(db *dbx.DB) (*Store, error) {
	s := &Store{
		db:   db,
		mem:  map[string]*CoValue{},
		miss: map[string]struct{}{},
	}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS cojson_covalues (
			id TEXT PRIMARY KEY,
			header TEXT NOT NULL,
			deleted INTEGER NOT NULL DEFAULT 0
		) WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS cojson_sessions (
			rowid INTEGER PRIMARY KEY,
			covalue_id TEXT NOT NULL,
			session_id TEXT NOT NULL,
			last_idx INTEGER NOT NULL,
			last_signature TEXT NOT NULL,
			bytes_since_last_signature INTEGER NOT NULL DEFAULT 0,
			UNIQUE (covalue_id, session_id)
		)`,
		`CREATE TABLE IF NOT EXISTS cojson_transactions (
			session_row INTEGER NOT NULL,
			idx INTEGER NOT NULL,
			tx TEXT NOT NULL,
			PRIMARY KEY (session_row, idx)
		) WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS cojson_signature_after (
			session_row INTEGER NOT NULL,
			idx INTEGER NOT NULL,
			signature TEXT NOT NULL,
			PRIMARY KEY (session_row, idx)
		) WITHOUT ROWID`,
		`CREATE INDEX IF NOT EXISTS cojson_sessions_by_covalue ON cojson_sessions (covalue_id)`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.NewQuery(stmt).Execute(); err != nil {
			return err
		}
	}
	return nil
}

// Get returns the cached CoValue, loading it from SQLite on first access.
// A missing id is negative-cached until Commit creates it. The bool-free
// nil result means "not stored".
func (s *Store) Get(id string) (*CoValue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cv, ok := s.mem[id]; ok {
		return cv, nil
	}
	if _, ok := s.miss[id]; ok {
		return nil, nil
	}
	cv, err := s.load(id)
	if err != nil {
		return nil, err
	}
	if cv == nil {
		s.miss[id] = struct{}{}
		return nil, nil
	}
	s.mem[id] = cv
	return cv, nil
}

func (s *Store) load(id string) (*CoValue, error) {
	var header string
	var deleted int
	err := s.db.NewQuery(
		`SELECT header, deleted FROM cojson_covalues WHERE id = {:id}`,
	).Bind(dbx.Params{"id": id}).Row(&header, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cv := newCoValue(id)
	if header != "" {
		cv.Header = []byte(header)
	}
	cv.Deleted = deleted != 0

	rows, err := s.db.NewQuery(
		`SELECT rowid, session_id, last_idx, last_signature, bytes_since_last_signature
		 FROM cojson_sessions WHERE covalue_id = {:id} ORDER BY rowid`,
	).Bind(dbx.Params{"id": id}).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type sessionRow struct {
		rowID     int64
		sessionID string
		lastIdx   int
		lastSig   string
		bytes     int
	}
	var sessions []sessionRow
	for rows.Next() {
		var row sessionRow
		if err := rows.Scan(&row.rowID, &row.sessionID, &row.lastIdx, &row.lastSig, &row.bytes); err != nil {
			return nil, err
		}
		sessions = append(sessions, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, row := range sessions {
		sLog := cv.ensureSession(row.sessionID)
		sLog.LastSignature = row.lastSig
		sLog.BytesSinceLastSignature = row.bytes
		txs, err := s.loadTxs(row.rowID)
		if err != nil {
			return nil, err
		}
		sLog.Txs = txs
		sigs, err := s.loadSigs(row.rowID)
		if err != nil {
			return nil, err
		}
		sLog.SignatureAfter = sigs
	}
	return cv, nil
}

func (s *Store) loadTxs(sessionRow int64) ([][]byte, error) {
	rows, err := s.db.NewQuery(
		`SELECT idx, tx FROM cojson_transactions WHERE session_row = {:ses} ORDER BY idx`,
	).Bind(dbx.Params{"ses": sessionRow}).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var idxs []int
	var blobs [][]byte
	maxIdx := -1
	for rows.Next() {
		var idx int
		var tx string
		if err := rows.Scan(&idx, &tx); err != nil {
			return nil, err
		}
		if idx > maxIdx {
			maxIdx = idx
		}
		idxs = append(idxs, idx)
		blobs = append(blobs, []byte(tx))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if maxIdx < 0 {
		return nil, nil
	}
	out := make([][]byte, maxIdx+1)
	for i, idx := range idxs {
		out[idx] = blobs[i]
	}
	return out, nil
}

func (s *Store) loadSigs(sessionRow int64) (map[int]string, error) {
	rows, err := s.db.NewQuery(
		`SELECT idx, signature FROM cojson_signature_after WHERE session_row = {:ses}`,
	).Bind(dbx.Params{"ses": sessionRow}).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]string{}
	for rows.Next() {
		var idx int
		var sig string
		if err := rows.Scan(&idx, &sig); err != nil {
			return nil, err
		}
		out[idx] = sig
	}
	return out, rows.Err()
}

// Commit persists header/session deltas, then applies them to cv.
// cv may be a value not yet in the cache; it is installed on success.
func (s *Store) Commit(cv *CoValue, header []byte, plans []appendPlan, deleted bool) error {
	if cv == nil {
		return errors.New("commit without covalue")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	rollback := true
	defer func() {
		if rollback {
			_ = tx.Rollback()
		}
	}()

	headerText := string(header)
	deletedInt := 0
	if deleted || cv.Deleted {
		deletedInt = 1
	}
	if _, err := tx.NewQuery(
		`INSERT INTO cojson_covalues (id, header, deleted)
		 VALUES ({:id}, {:header}, {:deleted})
		 ON CONFLICT(id) DO UPDATE SET
		   header = CASE
		     WHEN length(cojson_covalues.header) = 0 THEN excluded.header
		     ELSE cojson_covalues.header
		   END,
		   deleted = MAX(cojson_covalues.deleted, excluded.deleted)`,
	).Bind(dbx.Params{
		"id":      cv.ID,
		"header":  headerText,
		"deleted": deletedInt,
	}).Execute(); err != nil {
		return err
	}

	for _, pl := range plans {
		if pl.Noop || len(pl.NewTxs) == 0 {
			continue
		}
		var sessionRow int64
		err := tx.NewQuery(
			`SELECT rowid FROM cojson_sessions
			 WHERE covalue_id = {:id} AND session_id = {:sid}`,
		).Bind(dbx.Params{"id": cv.ID, "sid": pl.SessionID}).Row(&sessionRow)
		if errors.Is(err, sql.ErrNoRows) {
			err = tx.NewQuery(
				`INSERT INTO cojson_sessions (
				   covalue_id, session_id, last_idx, last_signature, bytes_since_last_signature
				 ) VALUES ({:id}, {:sid}, {:last}, {:sig}, {:bytes})
				 RETURNING rowid`,
			).Bind(dbx.Params{
				"id":    cv.ID,
				"sid":   pl.SessionID,
				"last":  pl.NewLast,
				"sig":   pl.Signature,
				"bytes": pl.Bytes,
			}).Row(&sessionRow)
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else {
			if _, err := tx.NewQuery(
				`UPDATE cojson_sessions
				 SET last_idx = {:last}, last_signature = {:sig}, bytes_since_last_signature = {:bytes}
				 WHERE rowid = {:row}`,
			).Bind(dbx.Params{
				"last":  pl.NewLast,
				"sig":   pl.Signature,
				"bytes": pl.Bytes,
				"row":   sessionRow,
			}).Execute(); err != nil {
				return err
			}
		}

		start := pl.NewLast - len(pl.NewTxs)
		for i, raw := range pl.NewTxs {
			if _, err := tx.NewQuery(
				`INSERT INTO cojson_transactions (session_row, idx, tx)
				 VALUES ({:ses}, {:idx}, {:tx})`,
			).Bind(dbx.Params{
				"ses": sessionRow,
				"idx": start + i,
				"tx":  string(raw),
			}).Execute(); err != nil {
				return err
			}
		}
		if pl.SigAfter >= 0 {
			if _, err := tx.NewQuery(
				`INSERT INTO cojson_signature_after (session_row, idx, signature)
				 VALUES ({:ses}, {:idx}, {:sig})
				 ON CONFLICT(session_row, idx) DO UPDATE SET signature = excluded.signature`,
			).Bind(dbx.Params{
				"ses": sessionRow,
				"idx": pl.SigAfter,
				"sig": pl.Signature,
			}).Execute(); err != nil {
				return err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	rollback = false
	cv.applyPlans(header, plans, deleted)
	s.mem[cv.ID] = cv
	delete(s.miss, cv.ID)
	return nil
}

type Counts struct {
	CoValues     int
	Sessions     int
	Transactions int
}

func (s *Store) Counts() (Counts, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var c Counts
	if err := s.db.NewQuery(`SELECT COUNT(*) FROM cojson_covalues`).Row(&c.CoValues); err != nil {
		return c, err
	}
	if err := s.db.NewQuery(`SELECT COUNT(*) FROM cojson_sessions`).Row(&c.Sessions); err != nil {
		return c, err
	}
	if err := s.db.NewQuery(`SELECT COUNT(*) FROM cojson_transactions`).Row(&c.Transactions); err != nil {
		return c, err
	}
	return c, nil
}
