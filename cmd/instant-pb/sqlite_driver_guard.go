//go:build (cgo_sqlite || ncruces_sqlite || tailscale_sqlite) && !no_default_driver

package main

// PocketBase imports modernc.org/sqlite unless the no_default_driver tag is
// set. Building a replacement driver without that tag would link two SQLite
// engines. Fail the compile so those binaries stay single-driver builds.
var _ = replacementSQLiteDriverRequiresNoDefaultDriver
