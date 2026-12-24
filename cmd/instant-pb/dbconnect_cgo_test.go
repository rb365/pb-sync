//go:build cgo_sqlite || ncruces_sqlite || tailscale_sqlite

package main

import (
	"path/filepath"
	"testing"
)

func TestReplacementDBConnectMatchesPocketBasePragmas(t *testing.T) {
	connect := pocketBaseDBConnect()
	if connect == nil {
		t.Fatal("replacement driver build returned a nil DBConnect")
	}
	db, err := connect(filepath.Join(t.TempDir(), "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var journal string
	if err := db.NewQuery("PRAGMA journal_mode").Row(&journal); err != nil {
		t.Fatal(err)
	}
	if journal != "wal" && journal != "WAL" {
		t.Fatalf("journal_mode=%s, want wal", journal)
	}

	checks := []struct {
		pragma string
		want   int
	}{
		{"PRAGMA synchronous", 1},
		{"PRAGMA busy_timeout", 10000},
		{"PRAGMA foreign_keys", 1},
		{"PRAGMA journal_size_limit", 200000000},
		{"PRAGMA temp_store", 2},
		{"PRAGMA cache_size", -32000},
	}
	for _, check := range checks {
		var got int
		if err := db.NewQuery(check.pragma).Row(&got); err != nil {
			t.Fatalf("%s: %v", check.pragma, err)
		}
		if got != check.want {
			t.Fatalf("%s=%d, want %d", check.pragma, got, check.want)
		}
	}

	var version string
	if err := db.NewQuery("SELECT sqlite_version()").Row(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("sqlite_version=%s", version)

	if _, err := db.NewQuery(`
		CREATE TABLE IF NOT EXISTS split_probe (id TEXT PRIMARY KEY);
		CREATE INDEX IF NOT EXISTS idx_split_probe_id ON split_probe (id);
	`).Execute(); err != nil {
		t.Fatalf("multi-statement exec: %v", err)
	}
}
