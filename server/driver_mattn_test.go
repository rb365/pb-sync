//go:build mattn

package main

import (
	"path/filepath"
	"strings"
	"testing"
)

// The C build must behave like PocketBase's default connection: same pragmas,
// and defensive mode on (see driver_mattn.go).

func TestCDriverPragmas(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	db, err := nativeConnect(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var journal string
	if err := db.NewQuery("PRAGMA journal_mode").Row(&journal); err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(journal, "wal") {
		t.Errorf("journal_mode = %s, want wal", journal)
	}
	// The values of PocketBase v0.40.6 core.DefaultDBConnect.
	for pragma, want := range map[string]int{
		"synchronous":        1, // NORMAL
		"busy_timeout":       10000,
		"foreign_keys":       1,
		"journal_size_limit": 200000000,
		"temp_store":         2, // MEMORY
		"cache_size":         -32000,
	} {
		var got int
		if err := db.NewQuery("PRAGMA " + pragma).Row(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s = %d, want %d", pragma, got, want)
		}
	}

	rdb, err := nativeOpenRead(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()
	var queryOnly int
	if err := rdb.QueryRow("PRAGMA query_only").Scan(&queryOnly); err != nil {
		t.Fatal(err)
	}
	if queryOnly != 1 {
		t.Errorf("read connection: query_only = %d, want 1", queryOnly)
	}
}

func TestCDriverDefensive(t *testing.T) {
	on, err := defensiveMode()
	if err != nil {
		t.Fatal(err)
	}
	if !on {
		t.Fatal("SQLite defensive mode is off: build and test with ./build.sh (c, test-c)")
	}

	// And on the connection PocketBase actually uses.
	db, err := nativeConnect(filepath.Join(t.TempDir(), "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.NewQuery("CREATE TABLE t(a)").Execute(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.NewQuery("PRAGMA writable_schema=ON").Execute(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.NewQuery("UPDATE sqlite_master SET sql = sql WHERE name = 't'").Execute(); err == nil {
		t.Fatal("the schema table was writable")
	}
}
