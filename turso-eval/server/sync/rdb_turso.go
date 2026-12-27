//go:build turso

package sync

// turso-eval: under -tags turso the database file belongs to the Turso engine
// in this process; a modernc SQLite connection must not read it (Turso keeps
// no SQLite -shm index), so the loop's read connection is opened through the
// fork's Turso connector (same settings as PocketBase's own connections; the
// query_only/busy_timeout/cache_size DSN pragmas are dropped).

import (
	"database/sql"
	"log"
	"strings"

	"github.com/pocketbase/pocketbase/tools/tursodb"
)

func openReadDB(dsn string) (*sql.DB, error) {
	path, _, _ := strings.Cut(dsn, "?")
	db, err := tursodb.Open(path)
	if err == nil {
		log.Println("turso-eval provenance:", provenance())
	}
	return db, err
}
