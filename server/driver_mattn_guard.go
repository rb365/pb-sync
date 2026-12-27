//go:build mattn && !no_default_driver

package main

// The C-driver build must leave out PocketBase's default pure-Go SQLite engine
// (build tag no_default_driver; ./build.sh c sets it). Two copies of SQLite in
// one process each keep their own record of file locks, so if both ever open
// the same database file one can release the other's locks; SQLite's
// documentation lists this among the ways to corrupt a database. With the tag,
// a connection that would have fallen back to the pure-Go engine fails to open.
var _ = cDriverBuildNeedsTheTag_no_default_driver
