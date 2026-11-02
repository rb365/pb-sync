// Package httpapi exposes the Replicache push, pull, and poke endpoints
// on a PocketBase router.
package httpapi

import (
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/pocketbase/pocketbase/core"
	"kindling/internal/repsync"
)

const skipActivityLog = "__skipSuccessActivityLogger"

// Register mounts sync routes. Static UI is mounted by main.
func Register(se *core.ServeEvent, eng *repsync.Engine, hub *repsync.Hub) {
	se.Router.POST("/replicache-push", handlePush(eng, hub))
	se.Router.POST("/replicache-pull", handlePull(eng))
	se.Router.GET("/replicache-poke", handlePoke(hub))
	se.Router.GET("/api/kindling", handleInfo)
	se.Router.POST("/api/bench/seed", handleSeed(eng, hub))
	se.Router.POST("/api/bench/window", handleWindow(eng, hub))
}

func handlePush(eng *repsync.Engine, hub *repsync.Hub) func(*core.RequestEvent) error {
	return func(e *core.RequestEvent) error {
		e.Set(skipActivityLog, true)
		var req repsync.PushRequest
		if err := e.BindBody(&req); err != nil {
			return e.JSON(http.StatusBadRequest, map[string]string{"error": "invalid json"})
		}
		res, err := eng.Push(req, repsync.UserID(e.Request.Header.Get("Authorization")))
		if err != nil {
			return writeErr(e, err)
		}
		if res.Processed > 0 {
			hub.Broadcast()
		}
		return e.JSON(http.StatusOK, map[string]any{})
	}
}

func handlePull(eng *repsync.Engine) func(*core.RequestEvent) error {
	return func(e *core.RequestEvent) error {
		e.Set(skipActivityLog, true)
		var req repsync.PullRequest
		if err := e.BindBody(&req); err != nil {
			return e.JSON(http.StatusBadRequest, map[string]string{"error": "invalid json"})
		}
		resp, err := eng.Pull(req, repsync.UserID(e.Request.Header.Get("Authorization")))
		if err != nil {
			return writeErr(e, err)
		}
		return e.JSON(http.StatusOK, resp)
	}
}

func handlePoke(hub *repsync.Hub) func(*core.RequestEvent) error {
	return func(e *core.RequestEvent) error {
		e.Set(skipActivityLog, true)
		h := e.Response.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache, no-transform")
		h.Set("Connection", "keep-alive")
		h.Set("X-Accel-Buffering", "no")
		e.Response.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(e.Response, ": ok\n\n")
		_, _ = io.WriteString(e.Response, "event: poke\ndata: {}\n\n")
		if err := e.Flush(); err != nil {
			return nil
		}

		id, ch := hub.Subscribe()
		defer hub.Unsubscribe(id)
		tick := time.NewTicker(20 * time.Second)
		defer tick.Stop()

		for {
			select {
			case <-e.Request.Context().Done():
				return nil
			case <-ch:
				if _, err := io.WriteString(e.Response, "event: poke\ndata: {}\n\n"); err != nil {
					return nil
				}
				if err := e.Flush(); err != nil {
					return nil
				}
			case <-tick.C:
				if _, err := io.WriteString(e.Response, ": ping\n\n"); err != nil {
					return nil
				}
				if err := e.Flush(); err != nil {
					return nil
				}
			}
		}
	}
}

func handleInfo(e *core.RequestEvent) error {
	e.Set(skipActivityLog, true)
	return e.JSON(http.StatusOK, map[string]any{
		"name":                "Kindling",
		"protocol":            "replicache-push-pull-poke",
		"strategy":            "row-version",
		"schemaVersion":       repsync.SchemaVersion,
		"defaultMessageLimit": repsync.DefaultMessageLimit,
		"poke":                "sse",
	})
}

func handleSeed(eng *repsync.Engine, hub *repsync.Hub) func(*core.RequestEvent) error {
	return func(e *core.RequestEvent) error {
		e.Set(skipActivityLog, true)
		var req repsync.SeedRequest
		if err := e.BindBody(&req); err != nil {
			return e.JSON(http.StatusBadRequest, map[string]string{"error": "invalid json"})
		}
		res, err := eng.Seed(req)
		if err != nil {
			return writeErr(e, err)
		}
		hub.Broadcast()
		return e.JSON(http.StatusOK, res)
	}
}

func handleWindow(eng *repsync.Engine, hub *repsync.Hub) func(*core.RequestEvent) error {
	return func(e *core.RequestEvent) error {
		e.Set(skipActivityLog, true)
		var req repsync.WindowRequest
		if err := e.BindBody(&req); err != nil {
			return e.JSON(http.StatusBadRequest, map[string]string{"error": "invalid json"})
		}
		if err := eng.SetWindow(req.ProfileID, req.MessageLimit); err != nil {
			return writeErr(e, err)
		}
		hub.Broadcast()
		return e.JSON(http.StatusOK, map[string]any{"ok": true})
	}
}

func writeErr(e *core.RequestEvent, err error) error {
	var ve *repsync.VersionError
	if errors.As(err, &ve) {
		// Official clients look at the body, not only the status.
		return e.JSON(http.StatusOK, map[string]any{
			"error":       "VersionNotSupported",
			"versionType": ve.Kind,
		})
	}
	if errors.Is(err, repsync.ErrUnauthorized) {
		return e.JSON(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
	}
	if errors.Is(err, repsync.ErrBadRequest) {
		return e.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	if errors.Is(err, repsync.ErrFuture) {
		// Body is ignored by the protocol on non-200. The client retries.
		// Nothing from the batch was committed.
		return e.JSON(http.StatusConflict, map[string]string{"error": "mutation from the future"})
	}
	e.App.Logger().Error("replicache", "error", err)
	return e.JSON(http.StatusInternalServerError, map[string]string{"error": "internal"})
}
