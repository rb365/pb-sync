//go:build !cgo_sqlite

package main

import "github.com/pocketbase/pocketbase/core"

// pocketBaseDBConnect returns nil so PocketBase uses DefaultDBConnect and
// modernc.org/sqlite. The default binary stays CGO-free.
func pocketBaseDBConnect() core.DBConnectFunc {
	return nil
}
