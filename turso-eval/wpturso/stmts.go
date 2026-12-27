package main

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

const (
	dupSQL    = "SELECT user, result, seq FROM _calls WHERE id = ?"
	convSQL   = "SELECT conversations.* FROM conversations WHERE conversations.id = ? LIMIT 1"
	roleSQL   = "SELECT count(*) FROM roles WHERE user = ? AND scope = ? AND role IN (SELECT value FROM json_each(?))"
	convInSQL = "SELECT count(*) FROM conversations WHERE id IN (?)"
	userInSQL = "SELECT count(*) FROM users WHERE id IN (?)"
	msgSQL    = "INSERT INTO messages (author, conversation, created, id, internal, text) VALUES (?, ?, ?, ?, ?, ?)"
	calls0SQL = "INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, 0, ?)"
	markerSQL = "INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)"
	callsSQL  = "INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)"
)

// stmtSet holds one connection's prepared statements (-prepare) or nothing
// (direct calls; the patched Turso driver then uses its own statement cache).
type stmtSet struct{ m map[string]*sql.Stmt }

func prepareAll(ctx context.Context, c *sql.Conn) (*stmtSet, error) {
	st := &stmtSet{m: map[string]*sql.Stmt{}}
	if !*prep {
		return st, nil
	}
	for _, q := range []string{dupSQL, convSQL, roleSQL, convInSQL, userInSQL, msgSQL, calls0SQL, markerSQL, callsSQL} {
		s, err := c.PrepareContext(ctx, q)
		if err != nil {
			return nil, err
		}
		st.m[q] = s
	}
	return st, nil
}

// stmtTime (WP_STMTPROF=1): total time per statement text, single-writer runs only.
var stmtTime = map[string]time.Duration{}

func (st *stmtSet) q(ctx context.Context, c *sql.Conn, q string, a ...any) *sql.Row {
	if s := st.m[q]; s != nil {
		return s.QueryRowContext(ctx, a...)
	}
	return c.QueryRowContext(ctx, q, a...)
}

// qs is q followed by Scan, timed under WP_STMTPROF.
func (st *stmtSet) qs(ctx context.Context, c *sql.Conn, q string, dest []any, a ...any) error {
	t0 := time.Now()
	err := st.q(ctx, c, q, a...).Scan(dest...)
	if stmtProf {
		stmtTime[q[:40]] += time.Since(t0)
	}
	return err
}

func (st *stmtSet) x(ctx context.Context, c *sql.Conn, q string, a ...any) (sql.Result, error) {
	t0 := time.Now()
	defer func() {
		if stmtProf {
			stmtTime[q[:40]] += time.Since(t0)
		}
	}()
	if s := st.m[q]; s != nil {
		return s.ExecContext(ctx, a...)
	}
	return c.ExecContext(ctx, q, a...)
}

func (st *stmtSet) close() {
	for _, s := range st.m {
		s.Close()
	}
}

// logReader reads _changes the way pbsync's sync loop does: in a read
// transaction, every entry after its position in seq order; the position then
// moves to the highest seq read. An entry that becomes visible with a seq at or
// below the position has been skipped: the sync loop would never deliver it.
type logReader struct {
	c       *sql.Conn
	quit    chan struct{}
	done    chan struct{}
	pos     int64
	seen    map[int64]bool
	readErr error
}

func startReader(ctx context.Context, c *sql.Conn) *logReader {
	r := &logReader{c: c, quit: make(chan struct{}), done: make(chan struct{}), seen: map[int64]bool{}}
	go func() {
		defer close(r.done)
		for {
			select {
			case <-r.quit:
				return
			default:
			}
			if err := r.once(ctx); err != nil && r.readErr == nil && !retry(err) {
				r.readErr = err
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()
	return r
}

func retry(err error) bool {
	m := strings.ToLower(err.Error())
	return strings.Contains(m, "busy") || strings.Contains(m, "stale") || strings.Contains(m, "retry")
}

func (r *logReader) once(ctx context.Context) error {
	if _, err := r.c.ExecContext(ctx, "BEGIN"); err != nil {
		return err
	}
	rows, err := r.c.QueryContext(ctx, "SELECT seq FROM _changes WHERE seq > ? ORDER BY seq", r.pos)
	if err != nil {
		r.c.ExecContext(ctx, "ROLLBACK")
		return err
	}
	var got []int64
	for rows.Next() {
		var s int64
		rows.Scan(&s)
		got = append(got, s)
	}
	err = errors.Join(rows.Err(), rows.Close())
	r.c.ExecContext(ctx, "COMMIT")
	if err != nil {
		return err
	}
	for _, s := range got {
		r.seen[s] = true
		r.pos = max(r.pos, s)
	}
	return nil
}


// stop ends the reader after one final pass and returns (skipped, seen):
// skipped = log entries at or below the final position that the reader never read.
func (r *logReader) stop() (int, int) {
	close(r.quit)
	<-r.done
	r.once(context.Background())
	var all []int64
	rows, err := r.c.QueryContext(context.Background(), "SELECT seq FROM _changes WHERE seq <= ?", r.pos)
	if err == nil {
		for rows.Next() {
			var s int64
			rows.Scan(&s)
			all = append(all, s)
		}
		rows.Close()
	}
	skipped := 0
	for _, s := range all {
		if !r.seen[s] {
			skipped++
		}
	}
	r.c.Close()
	if r.readErr != nil {
		println("reader error:", r.readErr.Error())
	}
	return skipped, len(r.seen)
}
