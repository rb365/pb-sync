// Command instant-pb is a PocketBase process that speaks the InstantDB
// session protocol and stores triples in SQLite.
package main

import (
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/osutils"
	"github.com/vassili/instant-pb/internal/demo"
	"github.com/vassili/instant-pb/internal/perm"
	"github.com/vassili/instant-pb/internal/realtime"
	"github.com/vassili/instant-pb/internal/store"
)

func main() {
	os.Args = withDefaults(os.Args)

	app := pocketbase.NewWithConfig(pocketbase.Config{
		DefaultDev: osutils.IsProbablyGoRun(),
		DBConnect:  pocketBaseDBConnect(),
	})
	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		// The installer only prints a URL; it does not block listen. Skip it
		// so a headless bench can cold-start without a superuser prompt.
		se.InstallerFunc = nil

		st, err := store.Open(filepath.Join(se.App.DataDir(), "instant.db"))
		if err != nil {
			return err
		}
		if err := demo.Ensure(st); err != nil {
			return err
		}
		hub := realtime.New(st, perm.AllowAll{})
		mount(se, hub)
		return se.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

func mount(se *core.ServeEvent, h *realtime.Hub) {
	get := func(path string, fn http.HandlerFunc) {
		se.Router.GET(path, func(e *core.RequestEvent) error { fn(e.Response, e.Request); return nil })
	}
	post := func(path string, fn http.HandlerFunc) {
		se.Router.POST(path, func(e *core.RequestEvent) error { fn(e.Response, e.Request); return nil })
		se.Router.OPTIONS(path, func(e *core.RequestEvent) error { fn(e.Response, e.Request); return nil })
	}
	get("/_instant", h.About)
	get("/_instant/health", h.Health)
	get("/runtime/session", h.Session)
	post("/runtime/auth/sign_in_guest", h.SignInGuest)
	post("/runtime/auth/verify_refresh_token", h.VerifyRefreshToken)
	post("/runtime/signout", h.SignOut)
	post("/_instant/debug/gate", h.DebugGate)
	post("/_instant/debug/close", h.DebugClose)
}

// withDefaults makes `instant-pb` and `instant-pb serve` listen on
// 0.0.0.0:8457 with data in ./pb_data. Explicit flags win.
func withDefaults(args []string) []string {
	if len(args) < 2 {
		args = append(args, "serve")
	}
	if args[1] != "serve" {
		return args
	}
	hasHTTP, hasDir := false, false
	for i := 2; i < len(args); i++ {
		a := args[i]
		if a == "--http" || strings.HasPrefix(a, "--http=") {
			hasHTTP = true
		}
		if a == "--dir" || strings.HasPrefix(a, "--dir=") {
			hasDir = true
		}
	}
	if !hasHTTP {
		args = append(args, "--http", "0.0.0.0:8457")
	}
	if !hasDir {
		args = append(args, "--dir", "./pb_data")
	}
	return args
}
