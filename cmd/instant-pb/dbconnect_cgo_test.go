//go:build cgo_sqlite

package main

import (
	"path/filepath"
	"testing"
)

func TestCGODBConnectMatchesPocketBasePragmas(t *testing.T) {
	connect := pocketBaseDBConnect()
	if connect == nil {
		t.Fatal("CGO build returned a nil DBConnect")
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
	t.Logf("cgo sqlite_version=%s", version)
}
