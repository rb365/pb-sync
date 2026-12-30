package main

// The bench app (--bench-app): what generic apps do and the help desk does not.
// An ordered list with large texts, bulk writes, and methods and a query that
// take a long time, for the scenarios of bench/real*.go. Its twin for Bun is
// server-bun/src/demo/bench.ts; the two must behave the same.

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	pbsync "pbsync/sync"
)

const (
	bigWorkspaceID = "wsbig0000000001"
	maxNote        = 2 << 20 // characters; a message may have 1 MiB
	maxBulk        = 50_000
	maxSlowMs      = 60_000
)

var bench struct {
	on              bool
	items, bigItems int
}

func benchFlags(flags *pflag.FlagSet, seedCmd *cobra.Command) {
	flags.BoolVar(&bench.on, "bench-app", false, "serve, seed: add the bench app (collection items, slow methods) to the demo; see benchapp.go")
	seedCmd.Flags().IntVar(&bench.items, "items", 50, "with --bench-app: items in the workspace")
	seedCmd.Flags().IntVar(&bench.bigItems, "big-items", 20_000, "with --bench-app: items in a second workspace, for large first loads")
}

type (
	ItemsListArgs struct {
		Workspace string `json:"workspace"`
		Limit     *int   `json:"limit,omitempty"`
	}
	ItemAddArgs struct {
		Workspace string `json:"workspace"`
		Text      string `json:"text"`
	}
	ItemUpdateArgs struct {
		ID   string   `json:"id"`
		Text *string  `json:"text,omitempty"`
		Done *bool    `json:"done,omitempty"`
		Pos  *float64 `json:"pos,omitempty"`
		Note *string  `json:"note,omitempty"`
	}
	ItemRemoveArgs struct {
		ID string `json:"id"`
	}
	BulkAddArgs struct {
		Workspace string `json:"workspace"`
		N         int    `json:"n"`
	}
	CountResult struct {
		Count int `json:"count"`
	}
	SlowArgs struct {
		Ms int `json:"ms"`
	}
	SlowListArgs struct {
		Workspace string `json:"workspace"`
		Ms        int    `json:"ms"`
	}
)

func (a ItemsListArgs) Validate() error {
	if a.Limit != nil && *a.Limit < 1 {
		return errors.New(`argument "limit" must be at least 1`)
	}
	return nil
}

func checkMs(ms int) error {
	if ms < 0 || ms > maxSlowMs {
		return fmt.Errorf(`argument "ms" must be from 0 to %d`, maxSlowMs)
	}
	return nil
}
func (a SlowArgs) Validate() error     { return checkMs(a.Ms) }
func (a SlowListArgs) Validate() error { return checkMs(a.Ms) }
func (a BulkAddArgs) Validate() error {
	if a.N < 1 || a.N > maxBulk {
		return fmt.Errorf(`argument "n" must be from 1 to %d`, maxBulk)
	}
	return nil
}

// ensureBenchSchema creates the collection. (Not at bootstrap, as ensureSchema:
// PocketBase bootstraps before the flags are parsed.)
func ensureBenchSchema(app core.App) error {
	if c, _ := app.FindCollectionByNameOrId("items"); c != nil {
		return nil
	}
	ws, err := app.FindCollectionByNameOrId("workspaces")
	if err != nil {
		return err
	}
	c := core.NewBaseCollection("items")
	c.Fields.Add(
		&core.RelationField{Name: "workspace", CollectionId: ws.Id, MaxSelect: 1},
		&core.TextField{Name: "text"},
		&core.BoolField{Name: "done"},
		&core.NumberField{Name: "pos"},
		&core.TextField{Name: "note", Max: maxNote},
		&core.AutodateField{Name: "created", OnCreate: true},
		&core.AutodateField{Name: "updated", OnCreate: true, OnUpdate: true},
	)
	c.AddIndex("idx_items_workspace_pos", false, "workspace, pos", "")
	return app.Save(c)
}

// seedBench adds the items of the first workspace, and a workspace with many
// items in which every agent has the role agent.
func seedBench(app core.App) error {
	if !bench.on {
		return nil
	}
	if err := ensureBenchSchema(app); err != nil {
		return err
	}
	now := seedNow().UTC().Format(types.DefaultDateLayout)
	err := app.RunInTransaction(func(tx core.App) error {
		db := tx.DB()
		for _, q := range []string{
			"DELETE FROM items",
			"INSERT INTO workspaces (id, name) VALUES ('" + bigWorkspaceID + "', 'Big workspace')",
			"INSERT INTO roles (id, user, role, scope) SELECT 'b' || substr(id, 2), id, 'agent', '" + bigWorkspaceID + "' FROM users",
		} {
			if _, err := db.NewQuery(q).Execute(); err != nil {
				return err
			}
		}
		ins := db.NewQuery("INSERT INTO items (id, workspace, text, done, pos, note, created, updated) VALUES ({:id}, {:ws}, {:text}, 0, {:pos}, '', {:t}, {:t})").Prepare()
		defer ins.Close()
		k := 0
		for _, w := range []struct {
			id string
			n  int
		}{{workspaceID, bench.items}, {bigWorkspaceID, bench.bigItems}} {
			for i := 1; i <= w.n; i++ {
				k++
				if _, err := ins.Bind(dbx.Params{"id": fmt.Sprintf("i%014d", k), "ws": w.id, "text": fmt.Sprintf("Item %d", i), "pos": i, "t": now}).Execute(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	_, _ = app.DB().NewQuery("ANALYZE").Execute()
	fmt.Printf("bench app: %d items, and %d in %s\n", bench.items, bench.bigItems, bigWorkspaceID)
	return nil
}

// burn keeps this goroutine's thread busy until it has used d of CPU time.
// (Not of wall time: on one core the other goroutines get their share
// meanwhile, and the method would then have done less work than on Bun.)
func burn(d time.Duration) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	const rusageThread = 1
	used := func() time.Duration {
		var ru syscall.Rusage
		if syscall.Getrusage(rusageThread, &ru) != nil {
			return 1 << 62
		}
		return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
	}
	for end := used() + d; used() < end; {
		for i := 0; i < 20_000; i++ {
			burnSink += uint64(i) * burnSink
		}
	}
}

var burnSink uint64 = 1

// registerBench adds the bench app to an engine that has not been started.
func registerBench(app core.App, eng *pbsync.Engine) error {
	if !bench.on {
		return nil
	}
	if err := ensureBenchSchema(app); err != nil {
		return err
	}
	list := func(c *pbsync.QueryCtx, workspace string, limit int) (*pbsync.Node, error) {
		if !c.HasRole(workspace, "agent", "admin") {
			return nil, pbsync.Forbidden("not an agent of this workspace")
		}
		q := pbsync.From("items").Where("workspace", workspace).
			Fields("text", "done", "pos", "note", "created", "updated").OrderBy("pos")
		if limit > 0 {
			q.Limit(limit)
		}
		return q.Node(), nil
	}
	pbsync.Query(eng, "items.list", func(c *pbsync.QueryCtx, a ItemsListArgs) (*pbsync.Node, error) {
		limit := 0
		if a.Limit != nil {
			limit = *a.Limit
		}
		return list(c, a.Workspace, limit)
	})
	pbsync.Query(eng, "bench.slowList", func(c *pbsync.QueryCtx, a SlowListArgs) (*pbsync.Node, error) {
		burn(time.Duration(a.Ms) * time.Millisecond)
		return list(c, a.Workspace, 0)
	})

	mayWrite := func(c *pbsync.MethodCtx, workspace string) error {
		if !c.HasRole(workspace, "agent", "admin") {
			return pbsync.Forbidden("not an agent of this workspace")
		}
		return nil
	}
	// item loads an item for writing.
	item := func(c *pbsync.MethodCtx, id string) (*core.Record, error) {
		r, err := c.App.FindRecordById("items", id)
		if err != nil {
			return nil, notFound("item")
		}
		return r, mayWrite(c, r.GetString("workspace"))
	}
	add := func(c *pbsync.MethodCtx, workspace, text string, pos float64) (string, error) {
		col, err := c.App.FindCachedCollectionByNameOrId("items")
		if err != nil {
			return "", err
		}
		r := core.NewRecord(col)
		r.Set("workspace", workspace)
		r.Set("text", text)
		r.Set("pos", pos)
		if err := c.App.Save(r); err != nil {
			return "", err
		}
		return r.Id, nil
	}
	lastPos := func(c *pbsync.MethodCtx, workspace string) (pos float64, err error) {
		err = c.App.DB().NewQuery("SELECT COALESCE(MAX(pos), 0) FROM items WHERE workspace = {:ws}").Bind(dbx.Params{"ws": workspace}).Row(&pos)
		return pos, err
	}

	pbsync.Method(eng, "items.add", func(c *pbsync.MethodCtx, a ItemAddArgs) (res IDResult, err error) {
		if err := mayWrite(c, a.Workspace); err != nil {
			return res, err
		}
		pos, err := lastPos(c, a.Workspace)
		if err != nil {
			return res, err
		}
		res.ID, err = add(c, a.Workspace, a.Text, pos+1)
		return res, err
	})
	pbsync.Method(eng, "items.update", func(c *pbsync.MethodCtx, a ItemUpdateArgs) (res IDResult, err error) {
		r, err := item(c, a.ID)
		if err != nil {
			return res, err
		}
		if a.Text != nil {
			r.Set("text", *a.Text)
		}
		if a.Done != nil {
			r.Set("done", *a.Done)
		}
		if a.Pos != nil {
			r.Set("pos", *a.Pos)
		}
		if a.Note != nil {
			r.Set("note", *a.Note)
		}
		return IDResult{r.Id}, c.App.Save(r)
	})
	pbsync.Method(eng, "items.remove", func(c *pbsync.MethodCtx, a ItemRemoveArgs) (res IDResult, err error) {
		r, err := item(c, a.ID)
		if err != nil {
			return res, err
		}
		return IDResult{r.Id}, c.App.Delete(r)
	})
	pbsync.Method(eng, "items.bulkAdd", func(c *pbsync.MethodCtx, a BulkAddArgs) (res CountResult, err error) {
		if err := mayWrite(c, a.Workspace); err != nil {
			return res, err
		}
		pos, err := lastPos(c, a.Workspace)
		if err != nil {
			return res, err
		}
		for i := 1; i <= a.N; i++ {
			if _, err := add(c, a.Workspace, fmt.Sprintf("Bulk item %d", i), pos+float64(i)); err != nil {
				return res, err
			}
		}
		return CountResult{a.N}, nil
	})

	// The slow methods end with one small write, to an item of no workspace.
	slow := func(name string, wait func(time.Duration)) {
		pbsync.Method(eng, name, func(c *pbsync.MethodCtx, a SlowArgs) (res IDResult, err error) {
			wait(time.Duration(a.Ms) * time.Millisecond)
			res.ID, err = add(c, "", strings.TrimPrefix(name, "bench."), 0)
			return res, err
		})
	}
	slow("bench.burn", burn)
	slow("bench.sleep", time.Sleep)
	return nil
}
