package store

import "testing"

func TestOpenAppliesEquivalentPragmas(t *testing.T) {
	s := testStore(t)

	var journal string
	if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil {
		t.Fatal(err)
	}
	if journal != "wal" && journal != "WAL" {
		t.Fatalf("journal_mode=%s, want wal", journal)
	}

	var synchronous, busyTimeout, foreignKeys int
	if err := s.db.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		t.Fatal(err)
	}
	if synchronous != 1 {
		t.Fatalf("synchronous=%d, want 1 (NORMAL)", synchronous)
	}
	if busyTimeout != 5000 {
		t.Fatalf("busy_timeout=%d, want 5000", busyTimeout)
	}
	if foreignKeys != 1 {
		t.Fatalf("foreign_keys=%d, want 1", foreignKeys)
	}

	var version string
	if err := s.db.QueryRow(`SELECT sqlite_version()`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version == "" {
		t.Fatal("sqlite_version() returned empty")
	}
	t.Logf("driver=%s sqlite_version=%s", sqliteDriver, version)
}

func TestOpenReportsSQLiteVersion(t *testing.T) {
	s := testStore(t)
	var version string
	if err := s.db.QueryRow(`SELECT sqlite_version()`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version == "" {
		t.Fatal("sqlite_version() returned empty")
	}
	t.Logf("driver=%s sqlite_version=%s", sqliteDriver, version)
}
