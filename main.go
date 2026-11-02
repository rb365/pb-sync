package main

import (
	"embed"
	"io/fs"
	"log"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"kindling/internal/httpapi"
	"kindling/internal/repsync"
)

//go:embed all:web/dist
var embeddedUI embed.FS

func main() {
	app := pocketbase.New()

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		if err := repsync.Migrate(se.App.DB()); err != nil {
			return err
		}
		if err := ensureDemoSuperuser(se.App); err != nil {
			log.Printf("kindling: demo superuser was not created: %v", err)
		} else {
			// A superuser exists. Skip the installer so a headless bench
			// does not try to open a browser.
			se.InstallerFunc = nil
		}
		settings := se.App.Settings()
		settings.Meta.AppName = "Kindling"
		if err := se.App.Save(settings); err != nil {
			log.Printf("kindling: could not name the app: %v", err)
		}

		// PocketBase's default write timeout is 5 minutes, which cuts off
		// the poke stream while it is waiting between heartbeats.
		se.Server.WriteTimeout = 0

		eng := repsync.New(func(fn func(dbx.Builder) error) error {
			return se.App.RunInTransaction(func(tx core.App) error {
				return fn(tx.DB())
			})
		}, func(msg string, args ...any) {
			se.App.Logger().Warn(msg, args...)
		})
		hub := repsync.NewHub()
		httpapi.Register(se, eng, hub)

		ui, err := fs.Sub(embeddedUI, "web/dist")
		if err != nil {
			return err
		}
		se.Router.GET("/{path...}", apis.Static(ui, true))
		return se.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

func ensureDemoSuperuser(app core.App) error {
	const email = "kindling@example.com"
	if _, err := app.FindAuthRecordByEmail(core.CollectionNameSuperusers, email); err == nil {
		return nil
	}
	collection, err := app.FindCollectionByNameOrId(core.CollectionNameSuperusers)
	if err != nil {
		return err
	}
	record := core.NewRecord(collection)
	record.SetEmail(email)
	record.SetPassword("kindling-demo-pass")
	return app.Save(record)
}
