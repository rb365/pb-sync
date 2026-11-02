package main

import (
	"embed"
	"io/fs"
	"log"
	"net/http"
	"os"
	"strings"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"

	"jazzpb/internal/cojson"
)

//go:embed all:web/dist
var dist embed.FS

func main() {
	if len(os.Args) == 1 {
		os.Args = append(os.Args, "serve", "--http", "127.0.0.1:43117")
	}

	app := pocketbase.New()
	var hub *cojson.Hub

	app.OnBootstrap().BindFunc(func(e *core.BootstrapEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		db, ok := app.NonconcurrentDB().(*dbx.DB)
		if !ok {
			log.Fatal("cojson: data db is not *dbx.DB")
		}
		eng, err := cojson.NewEngine(db)
		if err != nil {
			return err
		}
		hub = cojson.NewHub(eng)
		return nil
	})

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		se.InstallerFunc = nil
		// PocketBase's default 5 minute timeouts kill idle websocket peers.
		se.Server.ReadTimeout = 0
		se.Server.WriteTimeout = 0

		ui, err := fs.Sub(dist, "web/dist")
		if err != nil {
			return err
		}

		se.Router.GET("/health", func(e *core.RequestEvent) error {
			return e.String(http.StatusOK, "ok")
		})
		se.Router.GET("/cojson/stats", func(e *core.RequestEvent) error {
			if hub == nil {
				return e.JSON(http.StatusServiceUnavailable, map[string]string{"error": "sync not ready"})
			}
			stats, err := hub.Stats()
			if err != nil {
				return err
			}
			return e.JSON(http.StatusOK, stats)
		})
		se.Router.GET("/sync", func(e *core.RequestEvent) error {
			if hub == nil {
				return e.String(http.StatusServiceUnavailable, "sync not ready")
			}
			hub.ServeHTTP(e.Response, e.Request)
			return nil
		})
		se.Router.GET("/{$}", func(e *core.RequestEvent) error {
			if isWebsocketUpgrade(e.Request) && hub != nil {
				hub.ServeHTTP(e.Response, e.Request)
				return nil
			}
			return e.FileFS(ui, "index.html")
		})
		se.Router.GET("/{path...}", apis.Static(ui, true))
		return se.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

func isWebsocketUpgrade(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket") &&
		strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade")
}
