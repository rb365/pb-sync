package main

import (
	"embed"
	"io/fs"
	"log"
	"net/http"
	"path/filepath"

	"github.com/Deln0r/ygo/persist/sqlite"
	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/hook"

	"sable/internal/acl"
	"sable/internal/hub"
)

//go:embed all:pb_public
var publicFS embed.FS

func main() {
	app := pocketbase.New()

	var flushEvery int
	app.RootCmd.PersistentFlags().IntVar(
		&flushEvery,
		"yjs-flush-every",
		32,
		"compact a Y.Doc after this many stored updates (0 keeps the raw log)",
	)

	var h *hub.Hub

	app.OnBootstrap().BindFunc(func(e *core.BootstrapEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		store, err := sqlite.Open(filepath.Join(e.App.DataDir(), "yjs.db"))
		if err != nil {
			return err
		}
		every := flushEvery
		if every == 0 {
			every = -1
		}
		h = hub.New(hub.Options{
			Store:      store,
			FlushEvery: every,
			Authorize: func(docName, token string, forceRead bool) (hub.Access, error) {
				acc, err := acl.Decide(e.App, docName, token, forceRead)
				if err != nil {
					return hub.Access{}, err
				}
				return hub.Access{
					Allow:    acc.Allow,
					ReadOnly: acc.ReadOnly,
					Code:     acc.Code,
					Reason:   acc.Reason,
				}, nil
			},
		})
		return nil
	})

	app.OnTerminate().BindFunc(func(e *core.TerminateEvent) error {
		if h != nil {
			if err := h.Close(); err != nil {
				log.Printf("sable: shutdown: %v", err)
			}
		}
		return e.Next()
	})

	app.OnServe().BindFunc(func(e *core.ServeEvent) error {
		if err := acl.Ensure(e.App); err != nil {
			return err
		}
		e.InstallerFunc = nil

		e.Router.GET("/yjs/{path...}", func(re *core.RequestEvent) error {
			h.ServeYWebsocket(re.Response, re.Request)
			return nil
		}).Bind(apis.SkipSuccessActivityLog())

		e.Router.GET("/hocuspocus", func(re *core.RequestEvent) error {
			h.ServeHocuspocus(re.Response, re.Request)
			return nil
		}).Bind(apis.SkipSuccessActivityLog())

		e.Router.GET("/api/yjs/storage", func(re *core.RequestEvent) error {
			name := re.Request.URL.Query().Get("doc")
			updates, nbytes, err := h.Stats(name)
			if err != nil {
				return re.BadRequestError(err.Error(), nil)
			}
			return re.JSON(http.StatusOK, map[string]any{
				"doc":     name,
				"updates": updates,
				"bytes":   nbytes,
			})
		})

		return e.Next()
	})

	app.OnServe().Bind(&hook.Handler[*core.ServeEvent]{
		Priority: 999,
		Func: func(e *core.ServeEvent) error {
			sub, err := fs.Sub(publicFS, "pb_public")
			if err != nil {
				return err
			}
			e.Router.GET("/{path...}", apis.Static(sub, true))
			return e.Next()
		},
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}
