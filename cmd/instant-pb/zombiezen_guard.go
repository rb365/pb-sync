//go:build zombiezen_sqlite && no_default_driver

package main

// zombiezen.com/go/sqlite is not a database/sql driver. PocketBase still
// needs modernc.org/sqlite for data.db and auxiliary.db, so this build must
// not set no_default_driver.
var _ = zombiezenSQLiteKeepsPocketBaseDefaultDriver
