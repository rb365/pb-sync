// Package ui serves the built Relay client. The files in dist/ are produced
// by `npm run build` in web/ and committed so `go build` is enough to run.
package ui

import "embed"

// Dist is the Vite build, rooted at dist/.
//
//go:embed all:dist
var Dist embed.FS
