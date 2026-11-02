package main

import (
	"encoding/json"
	"io/fs"
	"log"
	"net/http"
	"time"

	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"zero-pocketbase/internal/chat"
	"zero-pocketbase/internal/store"
	"zero-pocketbase/internal/syncer"
	"zero-pocketbase/ui"
)

func main() {
	// PocketBase otherwise stores SQLite beside the executable (bin/pb_data
	// when the binary is bin/relay). Keep it in the working directory so the
	// start command in the README is the whole story.
	app := pocketbase.NewWithConfig(pocketbase.Config{
		DefaultDataDir: "pb_data",
	})
	reg := chat.Registry{}
	st := store.New(app, reg, reg)
	hub := syncer.New(st)
	st.SetKick(hub.Kick)

	app.OnServe().BindFunc(func(e *core.ServeEvent) error {
		if err := st.Ensure(); err != nil {
			return err
		}
		if err := chat.Seed(st); err != nil {
			return err
		}
		// PocketBase's defaults kill a quiet websocket at 5 minutes.
		e.Server.ReadTimeout = 0
		e.Server.WriteTimeout = 0
		e.InstallerFunc = nil

		e.Router.GET("/healthz", func(re *core.RequestEvent) error {
			head, err := st.Head()
			if err != nil {
				return err
			}
			return writeJSON(re, http.StatusOK, map[string]any{"ok": true, "head": head})
		})
		e.Router.GET("/sync/{version}/connect", func(re *core.RequestEvent) error {
			hub.ServeHTTP(re.Response, re.Request)
			return nil
		})
		e.Router.POST("/api/drop-sockets", func(re *core.RequestEvent) error {
			n := hub.DropAll()
			return writeJSON(re, http.StatusOK, map[string]any{"closed": n})
		})
		e.Router.POST("/api/pause-sockets", func(re *core.RequestEvent) error {
			var body struct {
				MS int `json:"ms"`
			}
			_ = json.NewDecoder(re.Request.Body).Decode(&body)
			if body.MS <= 0 {
				body.MS = 4000
			}
			if body.MS > 120000 {
				body.MS = 120000
			}
			n := hub.Pause(time.Duration(body.MS) * time.Millisecond)
			return writeJSON(re, http.StatusOK, map[string]any{"closed": n, "ms": body.MS})
		})
		e.Router.POST("/api/resume-sockets", func(re *core.RequestEvent) error {
			hub.Resume()
			return writeJSON(re, http.StatusOK, map[string]any{"ok": true})
		})
		e.Router.GET("/api/bench/stats", func(re *core.RequestEvent) error {
			return writeJSON(re, http.StatusOK, hub.Stats())
		})
		e.Router.POST("/api/bench/stats/reset", func(re *core.RequestEvent) error {
			hub.ResetStats()
			return writeJSON(re, http.StatusOK, map[string]any{"ok": true})
		})
		e.Router.POST("/api/bench/seed", func(re *core.RequestEvent) error {
			var body struct {
				Messages int    `json:"messages"`
				Channel  string `json:"channelID"`
				Author   string `json:"authorID"`
				Separate bool   `json:"separate"`
			}
			if err := json.NewDecoder(re.Request.Body).Decode(&body); err != nil {
				return writeJSON(re, http.StatusBadRequest, map[string]any{"error": err.Error()})
			}
			if body.Messages <= 0 {
				body.Messages = 1
			}
			if body.Messages > 20000 {
				body.Messages = 20000
			}
			if body.Channel == "" {
				body.Channel = "bench"
			}
			if body.Author == "" {
				body.Author = "benchbot"
			}
			start := time.Now()
			if err := st.SeedMessages(body.Channel, body.Author, body.Messages, body.Separate, time.Now().UnixMilli()); err != nil {
				return writeJSON(re, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			}
			head, _ := st.Head()
			return writeJSON(re, http.StatusOK, map[string]any{
				"ok": true, "head": head, "messages": body.Messages, "ms": time.Since(start).Milliseconds(),
			})
		})

		dist, err := fs.Sub(ui.Dist, "dist")
		if err != nil {
			return err
		}
		e.Router.GET("/{path...}", apis.Static(dist, true))
		return e.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

func writeJSON(re *core.RequestEvent, status int, v any) error {
	re.Response.Header().Set("Content-Type", "application/json")
	re.Response.WriteHeader(status)
	return json.NewEncoder(re.Response).Encode(v)
}
