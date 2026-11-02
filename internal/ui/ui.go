package ui

import (
	"embed"
	"io/fs"
)

// Dist is the built City Desk client. Vite writes it to internal/ui/dist
// so the Go binary can serve the chat without a second process.
//
//go:embed all:dist
var dist embed.FS

func Dist() (fs.FS, error) {
	return fs.Sub(dist, "dist")
}
