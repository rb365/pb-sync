//go:build cgo_sqlite && !no_default_driver

package main

// PocketBase imports modernc.org/sqlite unless the no_default_driver tag is
// set. Building with only cgo_sqlite would link both SQLite engines. Fail
// the compile so the CGO binary stays a single-driver build.
var _ = cgoSqliteRequiresNoDefaultDriver
