//go:build !mattn && !ncruces

package main

import _ "modernc.org/sqlite"

const driverName = "modernc"

func init() { sqlDriver = "sqlite" }

func dsn(path string) string { return path }
