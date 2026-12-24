//go:build (cgo_sqlite && ncruces_sqlite) || (cgo_sqlite && tailscale_sqlite) || (cgo_sqlite && zombiezen_sqlite) || (ncruces_sqlite && tailscale_sqlite) || (ncruces_sqlite && zombiezen_sqlite) || (tailscale_sqlite && zombiezen_sqlite)

package store

// Only one SQLite driver tag may be set. Each tagged file declares sqliteDriver
// or openStoreDB, so a mixed build would also fail with a redeclaration; this
// guard names the mistake.
var _ = onlyOneSQLiteDriverTagMayBeSet
