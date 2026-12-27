//go:build ncruces

package main

import _ "github.com/ncruces/go-sqlite3/driver"

const driverName = "ncruces"

func init() { sqlDriver = "sqlite3" }

func dsn(path string) string { return "file:" + path }
