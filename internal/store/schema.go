package store

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// Replica tables the chat schema syncs. PocketBase system columns are not
// part of the Zero row.
var replicaCols = map[string][]string{
	"author":  {"id", "name"},
	"channel": {"id", "name"},
	"message": {"id", "channelID", "authorID", "body", "createdAt"},
}

func isReplica(name string) bool {
	_, ok := replicaCols[name]
	return ok
}

func (s *Store) ensureSchema() error {
	db := s.app.NonconcurrentDB()
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS zero_meta (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,
		`INSERT INTO zero_meta(key, value) VALUES ('head', '0') ON CONFLICT(key) DO NOTHING`,
		`CREATE TABLE IF NOT EXISTS zero_client (
			client_group_id TEXT NOT NULL,
			client_id TEXT NOT NULL,
			last_mutation_id INTEGER NOT NULL,
			PRIMARY KEY (client_group_id, client_id)
		)`,
		`CREATE TABLE IF NOT EXISTS zero_change (
			version INTEGER NOT NULL,
			seq INTEGER NOT NULL,
			table_name TEXT NOT NULL,
			pk TEXT NOT NULL,
			op TEXT NOT NULL,
			before_json TEXT,
			after_json TEXT,
			PRIMARY KEY (version, seq)
		)`,
		`CREATE INDEX IF NOT EXISTS zero_change_by_version ON zero_change(version)`,
		`CREATE TABLE IF NOT EXISTS zero_desired (
			client_group_id TEXT NOT NULL,
			client_id TEXT NOT NULL,
			hash TEXT NOT NULL,
			name TEXT,
			args_json TEXT,
			ast_json TEXT NOT NULL,
			ttl INTEGER NOT NULL,
			PRIMARY KEY (client_group_id, client_id, hash)
		)`,
		`CREATE TABLE IF NOT EXISTS zero_epoch_mark (
			client_group_id TEXT NOT NULL,
			client_id TEXT NOT NULL,
			version INTEGER NOT NULL,
			PRIMARY KEY (client_group_id, client_id, version)
		)`,
		`CREATE TABLE IF NOT EXISTS zero_epoch (
			client_group_id TEXT NOT NULL,
			client_id TEXT NOT NULL,
			version INTEGER NOT NULL,
			hash TEXT NOT NULL,
			ast_json TEXT NOT NULL,
			ttl INTEGER NOT NULL,
			PRIMARY KEY (client_group_id, client_id, version, hash)
		)`,
		`CREATE TABLE IF NOT EXISTS zero_mutation (
			client_group_id TEXT NOT NULL,
			client_id TEXT NOT NULL,
			mutation_id INTEGER NOT NULL,
			version INTEGER NOT NULL,
			result_json TEXT NOT NULL,
			PRIMARY KEY (client_group_id, client_id, mutation_id)
		)`,
		`CREATE INDEX IF NOT EXISTS zero_mutation_by_version ON zero_mutation(client_group_id, version)`,
	}
	for _, q := range stmts {
		if _, err := db.NewQuery(q).Execute(); err != nil {
			return fmt.Errorf("schema: %w", err)
		}
	}
	if err := s.ensureCollection("author", func(col *core.Collection) {
		col.Fields.Add(&core.TextField{Name: "name", Required: true, Max: 200})
	}); err != nil {
		return err
	}
	if err := s.ensureCollection("channel", func(col *core.Collection) {
		col.Fields.Add(&core.TextField{Name: "name", Required: true, Max: 200})
	}); err != nil {
		return err
	}
	if err := s.ensureCollection("message", func(col *core.Collection) {
		col.Fields.Add(&core.TextField{Name: "channelID", Required: true, Max: 64})
		col.Fields.Add(&core.TextField{Name: "authorID", Required: true, Max: 64})
		col.Fields.Add(&core.TextField{Name: "body", Required: true, Max: 8000})
		col.Fields.Add(&core.NumberField{Name: "createdAt", Required: true, OnlyInt: true})
		col.AddIndex("message_channel_created", false, "channelID, createdAt", "")
	}); err != nil {
		return err
	}
	return nil
}

func (s *Store) ensureCollection(name string, add func(*core.Collection)) error {
	if _, err := s.app.FindCollectionByNameOrId(name); err == nil {
		return nil
	} else if !errors.Is(err, sql.ErrNoRows) && !isNotFound(err) {
		// FindCollection returns a plain error for a missing name.
	}
	col := core.NewCollection(core.CollectionTypeBase, name)
	relaxID(col)
	add(col)
	if err := s.app.Save(col); err != nil {
		return fmt.Errorf("collection %s: %w", name, err)
	}
	return nil
}

func relaxID(col *core.Collection) {
	field, ok := col.Fields.GetByName(core.FieldNameId).(*core.TextField)
	if !ok {
		return
	}
	// Stock PocketBase ids are exactly 15 chars. Zero clients send 32-char
	// hex (uuid without dashes) and the demo uses short ids like "general".
	field.Min = 1
	field.Max = 64
	field.Pattern = `^[a-z0-9]+$`
	field.AutogeneratePattern = ""
}

func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	// pocketbase's sql.ErrNoRows wrapper and its "not found" text.
	return errors.Is(err, sql.ErrNoRows) || err.Error() == "sql: no rows in result set"
}

func exec(db dbx.Builder, q string, params dbx.Params) error {
	_, err := db.NewQuery(q).Bind(params).Execute()
	return err
}
