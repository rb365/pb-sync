//go:build !cgo_sqlite && !ncruces_sqlite && !tailscale_sqlite

package main

import "github.com/pocketbase/pocketbase/core"

// pocketBaseDBConnect returns nil so PocketBase uses DefaultDBConnect and
// modernc.org/sqlite. The default binary stays CGO-free. The zombiezen
// build also uses this path: only instant.db is opened with zombiezen.
func pocketBaseDBConnect() core.DBConnectFunc {
	return nil
}
