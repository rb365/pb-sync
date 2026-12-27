//go:build mattn

package main

import _ "github.com/mattn/go-sqlite3"

const driverName = "mattn"

func init() { sqlDriver = "sqlite3" }

func dsn(path string) string { return "file:" + path }
