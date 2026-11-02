package repsync

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/pocketbase/dbx"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS rep_meta (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS rep_client_group (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL,
  cvr_version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS rep_client (
  id TEXT PRIMARY KEY,
  client_group_id TEXT NOT NULL,
  last_mutation_id INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS rep_cvr (
  id TEXT PRIMARY KEY,
  client_group_id TEXT NOT NULL,
  cvr_version INTEGER NOT NULL,
  data TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS profile_query (
  profile_id TEXT PRIMARY KEY,
  message_limit INTEGER NOT NULL,
  version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS channel (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS message (
  id TEXT PRIMARY KEY,
  channel_id TEXT NOT NULL REFERENCES channel(id),
  author TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  version INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_message_recent
  ON message (channel_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_client_group
  ON rep_client (client_group_id);
CREATE INDEX IF NOT EXISTS idx_cvr_group
  ON rep_cvr (client_group_id, cvr_version);
`

// Migrate creates the sync tables and seeds the General channel once.
func Migrate(db dbx.Builder) error {
	if err := execScript(db, schemaSQL); err != nil {
		return err
	}
	if _, err := db.NewQuery(
		`INSERT INTO rep_meta (id, version) VALUES (1, 0) ON CONFLICT(id) DO NOTHING`,
	).Execute(); err != nil {
		return fmt.Errorf("seed meta: %w", err)
	}
	if err := seedGeneral(db); err != nil {
		return err
	}
	return nil
}

func execScript(db dbx.Builder, script string) error {
	for _, stmt := range strings.Split(script, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if _, err := db.NewQuery(stmt).Execute(); err != nil {
			return fmt.Errorf("migrate: %w\n%s", err, stmt)
		}
	}
	return nil
}

func seedGeneral(db dbx.Builder) error {
	var n int
	if err := db.NewQuery(`SELECT COUNT(*) FROM channel`).Row(&n); err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	ver, err := nextVersion(db)
	if err != nil {
		return err
	}
	_, err = db.NewQuery(
		`INSERT INTO channel (id, name, created_at, version) VALUES ({:id}, {:name}, {:created}, {:ver})`,
	).Bind(dbx.Params{
		"id":      "general",
		"name":    "General",
		"created": time.Now().UnixMilli(),
		"ver":     ver,
	}).Execute()
	if err != nil {
		return fmt.Errorf("seed channel: %w", err)
	}
	return nil
}

func nextVersion(db dbx.Builder) (int64, error) {
	if _, err := db.NewQuery(`UPDATE rep_meta SET version = version + 1 WHERE id = 1`).Execute(); err != nil {
		return 0, err
	}
	var v int64
	if err := db.NewQuery(`SELECT version FROM rep_meta WHERE id = 1`).Row(&v); err != nil {
		return 0, err
	}
	if v <= 0 {
		return 0, fmt.Errorf("version counter did not advance")
	}
	return v, nil
}

// allocVersions reserves n monotonic versions and returns the first.
func allocVersions(db dbx.Builder, n int) (int64, error) {
	if n <= 0 {
		return 0, fmt.Errorf("allocVersions n=%d", n)
	}
	var cur int64
	if err := db.NewQuery(`SELECT version FROM rep_meta WHERE id = 1`).Row(&cur); err != nil {
		return 0, err
	}
	start := cur + 1
	_, err := db.NewQuery(`UPDATE rep_meta SET version = {:v} WHERE id = 1`).
		Bind(dbx.Params{"v": cur + int64(n)}).Execute()
	if err != nil {
		return 0, err
	}
	return start, nil
}

type clientGroup struct {
	ID         string `db:"id"`
	UserID     string `db:"user_id"`
	CVRVersion int64  `db:"cvr_version"`
}

func getGroup(db dbx.Builder, id string) (clientGroup, error) {
	var g clientGroup
	err := db.NewQuery(
		`SELECT id, user_id, cvr_version FROM rep_client_group WHERE id = {:id}`,
	).Bind(dbx.Params{"id": id}).One(&g)
	return g, err
}

func ensureGroup(db dbx.Builder, id, userID string) (clientGroup, error) {
	g, err := getGroup(db, id)
	if err == nil {
		if g.UserID != userID {
			return clientGroup{}, ErrUnauthorized
		}
		return g, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return clientGroup{}, err
	}
	_, err = db.NewQuery(
		`INSERT INTO rep_client_group (id, user_id, cvr_version) VALUES ({:id}, {:user}, 0)`,
	).Bind(dbx.Params{"id": id, "user": userID}).Execute()
	if err != nil {
		// Lost a race on a multi-connection test database. Re-read.
		g, err2 := getGroup(db, id)
		if err2 != nil {
			return clientGroup{}, err
		}
		if g.UserID != userID {
			return clientGroup{}, ErrUnauthorized
		}
		return g, nil
	}
	return clientGroup{ID: id, UserID: userID, CVRVersion: 0}, nil
}

type clientRow struct {
	ID             string `db:"id"`
	ClientGroupID  string `db:"client_group_id"`
	LastMutationID int64  `db:"last_mutation_id"`
}

func ensureClient(db dbx.Builder, id, groupID string) (clientRow, error) {
	var c clientRow
	err := db.NewQuery(
		`SELECT id, client_group_id, last_mutation_id FROM rep_client WHERE id = {:id}`,
	).Bind(dbx.Params{"id": id}).One(&c)
	if err == nil {
		if c.ClientGroupID != groupID {
			return clientRow{}, ErrUnauthorized
		}
		return c, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return clientRow{}, err
	}
	_, err = db.NewQuery(
		`INSERT INTO rep_client (id, client_group_id, last_mutation_id) VALUES ({:id}, {:g}, 0)`,
	).Bind(dbx.Params{"id": id, "g": groupID}).Execute()
	if err != nil {
		err2 := db.NewQuery(
			`SELECT id, client_group_id, last_mutation_id FROM rep_client WHERE id = {:id}`,
		).Bind(dbx.Params{"id": id}).One(&c)
		if err2 != nil {
			return clientRow{}, err
		}
		if c.ClientGroupID != groupID {
			return clientRow{}, ErrUnauthorized
		}
		return c, nil
	}
	return clientRow{ID: id, ClientGroupID: groupID, LastMutationID: 0}, nil
}
