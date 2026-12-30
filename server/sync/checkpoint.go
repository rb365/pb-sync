package sync

import (
	"database/sql"
	"path/filepath"
	"time"

	"github.com/pocketbase/dbx"
)

// WAL checkpoints off the writer (Options.Checkpoint). SQLite copies its log
// into the database file inside the COMMIT that brings the log to 1000 pages,
// and that commit, with every call behind it, waits for the disk. Here another
// connection copies the pages while the writer goes on. What it cannot do is
// catch up with a writer that never pauses, and only a log that was copied
// completely is written from the start again. So when the log has grown long,
// the write connection is borrowed to copy the last few pages with no write
// in between.

const (
	checkpointPages = 1000   // as SQLite's own wal_autocheckpoint
	longLog         = 16_000 // pages of 4 kB: 64 MB
	checkpointEvery = 10 * time.Millisecond
)

type checkpointer struct {
	e    *Engine
	db   *sql.DB
	wdb  *sql.DB       // PocketBase's write connection
	wake chan struct{} // the loop has seen writes
	done chan struct{}
}

func (e *Engine) startCheckpoints() error {
	if !e.opts.Checkpoint {
		return nil
	}
	w, ok := e.app.NonconcurrentDB().(*dbx.DB)
	if !ok {
		return nil
	}
	path := filepath.Join(e.app.DataDir(), "data.db")
	open := e.opts.OpenWrite
	if open == nil {
		open = func(p string) (*sql.DB, error) {
			return sql.Open("sqlite", p+"?_pragma=busy_timeout(10000)&_pragma=synchronous(NORMAL)")
		}
	}
	db, err := open(path)
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	cp := &checkpointer{e: e, db: db, wdb: w.DB(), wake: make(chan struct{}, 1), done: make(chan struct{})}
	if _, err := db.Exec("PRAGMA wal_autocheckpoint = 0"); err != nil {
		db.Close()
		return err
	}
	// The setting belongs to the connection, so the pool must keep it open when
	// it is idle. Should it be replaced after an error, the new one does its own
	// checkpoints, as without this option.
	cp.wdb.SetConnMaxIdleTime(0)
	if _, err := cp.wdb.Exec("PRAGMA wal_autocheckpoint = 0"); err != nil {
		db.Close()
		return err
	}
	e.checkpoints = cp
	go cp.run()
	return nil
}

// signal says that there are new writes; a nil checkpointer ignores it.
func (cp *checkpointer) signal() {
	if cp == nil {
		return
	}
	select {
	case cp.wake <- struct{}{}:
	default:
	}
}

func (cp *checkpointer) run() {
	defer close(cp.done)
	defer cp.db.Close()
	slow := time.NewTicker(time.Second) // writes that do not reach the change log
	defer slow.Stop()
	var asked time.Time
	for {
		select {
		case <-cp.e.stop:
			return
		case <-cp.wake:
		case <-slow.C:
		}
		ok := cp.e.guard("the WAL checkpoints", func() {
			if err := cp.step(&asked); err != nil {
				cp.e.app.Logger().Warn("pbsync: checkpoint", "error", err)
			}
		})
		if !ok { // the write connection takes over
			_, _ = cp.wdb.Exec("PRAGMA wal_autocheckpoint = 1000")
			return
		}
		select {
		case <-cp.e.stop:
			return
		case <-time.After(checkpointEvery):
		}
	}
}

func (cp *checkpointer) step(asked *time.Time) error {
	log, copied, err := walCheckpoint(cp.db, "NOOP")
	if err != nil || log-copied < checkpointPages && log < longLog {
		return err
	}
	if log-copied >= checkpointPages {
		if log, _, err = walCheckpoint(cp.db, "PASSIVE"); err != nil {
			return err
		}
	}
	if log >= longLog && time.Since(*asked) > 200*time.Millisecond {
		*asked = time.Now()
		_, _, err = walCheckpoint(cp.wdb, "PASSIVE")
	}
	return err
}

// walCheckpoint returns the length of the log and how much of it has been copied, in pages.
func walCheckpoint(db *sql.DB, mode string) (log, copied int, err error) {
	var busy int
	err = db.QueryRow("PRAGMA wal_checkpoint("+mode+")").Scan(&busy, &log, &copied)
	return log, copied, err
}
