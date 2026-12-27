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
	app := pocketbase.New()
	var syncFlag, rules string
	var opts pbsync.Options
	flags := app.RootCmd.PersistentFlags()
	flags.StringVar(&syncFlag, "sync", "on", "serve: on = sync engine, off = plain PocketBase without triggers")
	flags.StringVar(&opts.Mode, "mode", "incremental", "serve: incremental|rerun")
	flags.BoolVar(&opts.Verify, "verify", false, "serve: after every batch compare the incremental state with a full query")
	flags.StringVar(&rules, "rules", "join", "serve: PocketBase API rules for the baseline, join|simple")
	var indexFlag string
	flags.StringVar(&indexFlag, "index", "on", "serve: on = route log entries through the subscription index, off = test every entry against every subscription")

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
		if err := applyRules(se.App, rules); err != nil {
			return err
		}
		switch indexFlag {
		case "on", "off":
			opts.NoIndex = indexFlag == "off"
		default:
			return fmt.Errorf("unknown --index %q (on|off)", indexFlag)
		}
		eng, err := setup(se.App, se.Router, syncFlag, opts)
		if err != nil {
			return err
		}
		if eng != nil {
			log.Printf("pbsync: sync on, mode=%s verify=%v index=%v build=%s", opts.Mode, opts.Verify, !opts.NoIndex, eng.Build())
		} else {
			log.Printf("pbsync: sync off (plain PocketBase)")
		}
		return se.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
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

// registerDemo registers the demo queries and methods (PLAN.md "Demo queries and methods").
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

	eng.Query("conversation", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		conv := a.Str("conversation")
		var ws string
		if err := c.QueryRow("SELECT workspace FROM conversations WHERE id = ?", conv).Scan(&ws); err != nil {
			return nil, notFound("conversation")
		}
		messages := pbsync.From("messages").Fields("text", "author", "internal", "created").
			OrderDesc("created").Limit(50).One("author", "author", author())
		switch {
		case c.HasRole(ws, "agent", "admin"):
		case c.HasRole(conv, "customer"):
			messages.Where("internal", false)
		default:
			return nil, pbsync.Forbidden("no access to this conversation")
		}
		return pbsync.From("conversations").Where("id", conv).
			Fields("subject", "status", "customer", "workspace", "updated").
			Many("messages", "conversation", messages).Node(), nil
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
