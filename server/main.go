// Command server is PocketBase with the pbsync engine, the demo schema, the
// benchmark seed and the demo UI in one binary.
//
//	server seed --agents 500 --conversations 200 --messages 100
//	server serve --sync=on --mode=incremental --rules=join [--verify]
package main

import (
	"embed"
	"fmt"
	"io/fs"
	"log"
	"slices"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/router"
	"github.com/spf13/cobra"

	pbsync "pbsync/sync"
)

// web/pbsync.js is a copy of ../client/pbsync.js (TestClientCopy checks they match).
//go:generate cp ../client/pbsync.js web/pbsync.js

//go:embed web
var webFiles embed.FS

func main() {
	var db dbFlags
	app := pocketbase.NewWithConfig(pocketbase.Config{DBConnect: db.connect})
	var syncFlag, rules string
	var opts pbsync.Options
	opts.OpenRead = nativeOpenRead
	flags := app.RootCmd.PersistentFlags()
	flags.StringVar(&syncFlag, "sync", "on", "serve: on = sync engine, off = plain PocketBase without triggers")
	flags.StringVar(&opts.Mode, "mode", "incremental", "serve: incremental|rerun")
	flags.BoolVar(&opts.Verify, "verify", false, "serve: after every batch compare the incremental state with a full query")
	flags.StringVar(&rules, "rules", "join", "serve --sync=off: PocketBase API rules for the baseline, join|simple")
	var indexFlag string
	flags.StringVar(&indexFlag, "index", "on", "serve: on = route log entries through the subscription index, off = test every entry against every subscription")
	// write path (see writepath.go); the defaults are the behaviour without them
	flags.IntVar(&opts.GroupCommit, "group-commit", 0, "serve: >1 = run up to this many waiting method calls in one transaction")
	flags.BoolVar(&opts.Timing, "timing", false, "serve: record write-path and loop timings (served with --pprof at /debug/pbsync/timing)")
	flags.DurationVar(&opts.LoopDelay, "loop-delay", 0, "serve: start a loop iteration at most this often after a wake-up, e.g. 2ms (batches writes into fewer iterations and frames)")
	flags.BoolVar(&opts.PrepareStmts, "prepare", false, "serve: prepare the engine's statements (and MethodCtx.HasRole) once per write transaction; pays off with --group-commit")
	flags.BoolVar(&rawSend, "raw-send", false, "serve: messages.send inserts with SQL instead of PocketBase's App.Save")
	var pprofAddr string
	var blockRate int
	flags.StringVar(&pprofAddr, "pprof", "", "serve: address for net/http/pprof and /debug/pbsync/timing, e.g. 127.0.0.1:6061")
	flags.IntVar(&blockRate, "pprof-block", 0, "serve: with --pprof, runtime.SetBlockProfileRate (ns); also turns on the mutex profile")
	flags.StringVar(&db.sync, "db-sync", "", "SQLite PRAGMA synchronous for PocketBase's connections (default: PocketBase's NORMAL)")
	flags.Int64Var(&db.mmap, "db-mmap", 0, "SQLite PRAGMA mmap_size in bytes (default: off)")
	flags.IntVar(&db.checkpoint, "db-checkpoint", 0, "SQLite PRAGMA wal_autocheckpoint in pages (default: SQLite's 1000)")

	app.OnBootstrap().BindFunc(func(e *core.BootstrapEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		return ensureSchema(e.App)
	})

	var seedA, seedC, seedM int
	seedCmd := &cobra.Command{
		Use:   "seed",
		Short: "Write the deterministic benchmark data set (replaces existing data)",
		RunE:  func(*cobra.Command, []string) error { return seed(app, seedA, seedC, seedM) },
	}
	seedCmd.Flags().IntVar(&seedA, "agents", 500, "number of agents")
	seedCmd.Flags().IntVar(&seedC, "conversations", 200, "open conversations (C/4 closed ones are added)")
	seedCmd.Flags().IntVar(&seedM, "messages", 100, "messages per conversation")
	app.RootCmd.AddCommand(seedCmd)

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		// The baseline's API rules. With sync on, the engine closes the REST
		// record API instead (sync/rest.go): access is checked in queries and methods.
		if syncFlag == "off" {
			if err := applyRules(se.App, rules); err != nil {
				return err
			}
		}
		switch indexFlag {
		case "on", "off":
			opts.NoIndex = indexFlag == "off"
		default:
			return fmt.Errorf("unknown --index %q (on|off)", indexFlag)
		}
		opts.Origins = serveOrigins(app.RootCmd)
		if opts.Verify {
			// The engine's default panics, which is now recovered: the loop
			// resets and goes on. --verify exists to catch engine bugs in tests
			// and benchmarks, so here a difference stops the server.
			opts.OnVerifyFail = func(err error) { log.Fatalf("pbsync: verify failed: %v", err) }
		}
		eng, err := setup(se.App, se.Router, syncFlag, opts)
		if err != nil {
			return err
		}
		if pprofAddr != "" {
			startPprof(pprofAddr, blockRate, eng)
		}
		if eng != nil {
			log.Printf("pbsync: sync on, driver=%s mode=%s verify=%v index=%v group-commit=%d prepare=%v loop-delay=%s raw-send=%v build=%s",
				driverName, opts.Mode, opts.Verify, !opts.NoIndex, opts.GroupCommit, opts.PrepareStmts, opts.LoopDelay, rawSend, eng.Build())
		} else {
			log.Printf("pbsync: sync off (plain PocketBase)")
		}
		return se.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

// serveOrigins reads PocketBase's own serve --origins (its CORS list), so that
// /sync accepts the same browser origins as the API: nil (any) for its default "*".
// The engine compares exactly, so patterns such as https://*.example.com match nothing.
func serveOrigins(root *cobra.Command) []string {
	cmd, _, err := root.Find([]string{"serve"})
	if err != nil {
		return nil
	}
	origins, err := cmd.PersistentFlags().GetStringSlice("origins")
	if err != nil || slices.Contains(origins, "*") {
		return nil
	}
	return origins
}

// setup starts the engine (sync "on") or removes the triggers ("off") and
// registers /sync and the demo UI on the router.
func setup(app core.App, r *router.Router[*core.RequestEvent], syncFlag string, opts pbsync.Options) (*pbsync.Engine, error) {
	web, _ := fs.Sub(webFiles, "web")
	r.GET("/{path...}", apis.Static(web, false))
	switch syncFlag {
	case "off":
		return nil, pbsync.DropTriggers(app)
	case "on":
	default:
		return nil, fmt.Errorf("unknown --sync %q (on|off)", syncFlag)
	}
	if opts.Mode != "incremental" && opts.Mode != "rerun" {
		return nil, fmt.Errorf("unknown --mode %q (incremental|rerun)", opts.Mode)
	}
	eng := pbsync.New(app, opts)
	registerDemo(eng)
	if err := eng.Start(); err != nil {
		return nil, err
	}
	eng.BindHooks()
	r.GET("/sync", eng.HandleWS)
	return eng, nil
}

func notFound(what string) error { return &pbsync.Error{Code: "not_found", Message: "no such " + what} }

// registerDemo registers the demo queries, methods and presence (PLAN.md "Demo queries and methods").
func registerDemo(eng *pbsync.Engine) {
	author := func() *pbsync.Q { return pbsync.From("users").Fields("name") }

	eng.Query("inbox", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		ws := a.Str("workspace")
		if !c.HasRole(ws, "agent", "admin") {
			return nil, pbsync.Forbidden("not an agent of this workspace")
		}
		return pbsync.From("conversations").Where("workspace", ws).Where("status", "open").
			Fields("subject", "status", "customer", "updated").
			Many("messages", "conversation", pbsync.From("messages").
				Fields("text", "author", "internal", "created").OrderDesc("created").Limit(1).
				One("author", "author", author())).
			Node(), nil
	})

	// conversationAccess is the read rule of a conversation: agents of its
	// workspace (agent = true) and its customers.
	conversationAccess := func(c *pbsync.QueryCtx, conv string) (agent bool, err error) {
		ws, ok := c.FieldStr("conversations", conv, "workspace") // tracked: a move is a change of access
		if !ok {
			return false, notFound("conversation")
		}
		switch {
		case c.HasRole(ws, "agent", "admin"):
			return true, nil
		case c.HasRole(conv, "customer"):
			return false, nil
		}
		return false, pbsync.Forbidden("no access to this conversation")
	}

	eng.Query("conversation", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		conv := a.Str("conversation")
		agent, err := conversationAccess(c, conv)
		if err != nil {
			return nil, err
		}
		messages := pbsync.From("messages").Fields("text", "author", "internal", "created").
			OrderDesc("created").Limit(50).One("author", "author", author())
		if !agent {
			messages.Where("internal", false)
		}
		return pbsync.From("conversations").Where("id", conv).
			Fields("subject", "status", "customer", "workspace", "updated").
			Many("messages", "conversation", messages).Node(), nil
	})

	// Who has the conversation open; the demo UI sets the state {typing: bool}.
	eng.Presence("conversation", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
		conv := a.Str("conversation")
		if _, err := conversationAccess(c, conv); err != nil {
			return nil, err
		}
		var name string
		if err := c.QueryRow("SELECT name FROM users WHERE id = ?", c.User).Scan(&name); err != nil {
			return nil, err
		}
		return &pbsync.Room{Key: conv, Info: map[string]any{"name": name}}, nil
	})

	// conversation loads a conversation and reports whether the caller is an agent of its workspace.
	conversation := func(c *pbsync.MethodCtx, id string) (*core.Record, bool, error) {
		rec, err := c.App.FindRecordById("conversations", id)
		if err != nil {
			return nil, false, notFound("conversation")
		}
		return rec, c.HasRole(rec.GetString("workspace"), "agent", "admin"), nil
	}

	eng.Method("messages.send", func(c *pbsync.MethodCtx, a pbsync.Args) (any, error) {
		conv, agent, err := conversation(c, a.Str("conversation"))
		if err != nil {
			return nil, err
		}
		internal := a.Bool("internal")
		switch {
		case a.Str("text") == "":
			return nil, pbsync.BadRequest("empty text")
		case agent:
		case !c.HasRole(conv.Id, "customer"):
			return nil, pbsync.Forbidden("no access to this conversation")
		case internal:
			return nil, pbsync.Forbidden("customers cannot write internal notes")
		}
		if rawSend {
			id, err := sendRaw(c, conv.Id, a.Str("text"), internal)
			if err != nil {
				return nil, err
			}
			return map[string]any{"id": id}, nil
		}
		col, err := c.App.FindCachedCollectionByNameOrId("messages")
		if err != nil {
			return nil, err
		}
		m := core.NewRecord(col)
		m.Set("conversation", conv.Id)
		m.Set("author", c.User)
		m.Set("text", a.Str("text"))
		m.Set("internal", internal)
		if err := c.App.Save(m); err != nil {
			return nil, err
		}
		return map[string]any{"id": m.Id}, nil
	})

	eng.Method("conversations.setStatus", func(c *pbsync.MethodCtx, a pbsync.Args) (any, error) {
		conv, agent, err := conversation(c, a.Str("conversation"))
		if err != nil {
			return nil, err
		}
		status := a.Str("status")
		if !agent {
			return nil, pbsync.Forbidden("not an agent of this workspace")
		}
		if status != "open" && status != "closed" {
			return nil, pbsync.BadRequest("status must be open or closed")
		}
		conv.Set("status", status)
		if err := c.App.Save(conv); err != nil {
			return nil, err
		}
		return map[string]any{"id": conv.Id, "status": status}, nil
	})

	// adminOf checks role admin on the workspace of scope (a workspace or a conversation id).
	adminOf := func(c *pbsync.MethodCtx, scope string) error {
		ws := scope
		if rec, err := c.App.FindRecordById("conversations", scope); err == nil {
			ws = rec.GetString("workspace")
		}
		if !c.HasRole(ws, "admin") {
			return pbsync.Forbidden("not an admin of this workspace")
		}
		return nil
	}
	roleFilter := "user = {:user} && role = {:role} && scope = {:scope}"

	eng.Method("roles.grant", func(c *pbsync.MethodCtx, a pbsync.Args) (any, error) {
		p := dbx.Params{"user": a.Str("user"), "role": a.Str("role"), "scope": a.Str("scope")}
		if err := adminOf(c, a.Str("scope")); err != nil {
			return nil, err
		}
		if a.Str("user") == "" || a.Str("role") == "" {
			return nil, pbsync.BadRequest("user and role are required")
		}
		if r, _ := c.App.FindFirstRecordByFilter("roles", roleFilter, p); r != nil {
			return map[string]any{"id": r.Id, "created": false}, nil
		}
		col, err := c.App.FindCachedCollectionByNameOrId("roles")
		if err != nil {
			return nil, err
		}
		r := core.NewRecord(col)
		r.Load(p)
		if err := c.App.Save(r); err != nil {
			return nil, err
		}
		return map[string]any{"id": r.Id, "created": true}, nil
	})

	eng.Method("roles.revoke", func(c *pbsync.MethodCtx, a pbsync.Args) (any, error) {
		if err := adminOf(c, a.Str("scope")); err != nil {
			return nil, err
		}
		rs, err := c.App.FindAllRecords("roles", dbx.HashExp{"user": a.Str("user"), "role": a.Str("role"), "scope": a.Str("scope")})
		if err != nil {
			return nil, err
		}
		for _, r := range rs {
			if err := c.App.Delete(r); err != nil {
				return nil, err
			}
		}
		return map[string]any{"removed": len(rs)}, nil
	})
}
