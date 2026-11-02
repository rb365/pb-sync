package main

import (
	"embed"
	"io/fs"
	"log"

	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"

	"pocket-electric/internal/chat"
	"pocket-electric/internal/electric"

	_ "github.com/pocketbase/pocketbase/migrations"
)

//go:embed all:web/dist
var dist embed.FS

func main() {
	app := pocketbase.New()
	svc := electric.NewService()
	electric.Bind(app, svc)
	chat.Bind(app)

	app.OnServe().BindFunc(func(e *core.ServeEvent) error {
		sub, err := fs.Sub(dist, "web/dist")
		if err != nil {
			return err
		}
		// Registered after /api and /v1/shape. Go's ServeMux prefers the
		// more specific patterns, so the wildcard only serves the UI.
		e.Router.GET("/{path...}", apis.Static(sub, true))
		// The chat is public. Skip the first-run superuser installer page.
		e.InstallerFunc = nil
		return e.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}
