// Command server is PocketBase with the pbsync engine, the demo schema, the
// benchmark seed and the demo UI in one binary.
//
//	server seed --agents 500 --conversations 200 --messages 100
//	server serve --sync=on --mode=incremental --rules=join [--verify]
//	server types --dir pb_data [--out file]
package main

import (
	"bytes"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"slices"

	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/router"
	"github.com/spf13/cobra"

	pbsync "pbsync/sync"
)

// web/pbsync.js is a copy of ../client/pbsync.js (TestClientCopy checks they match).
//go:generate cp ../client/pbsync.js web/pbsync.js

// The React example's types are the demo's generated types (TestExampleTypes
// checks they match; testdata/demo.gen.ts is refreshed with
// go test -run TestDemoTypes -update .).
//go:generate cp testdata/demo.gen.ts ../examples/react-helpdesk/src/pbsync.gen.ts

//go:embed web
var webFiles embed.FS

func main() {
	var db dbFlags
	app := pocketbase.NewWithConfig(pocketbase.Config{DBConnect: db.connect})
	var syncFlag, rules string
	var opts pbsync.Options
	opts.OpenRead, opts.OpenWrite = nativeOpenRead, nativeOpenWrite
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
	flags.DurationVar(&opts.SendWait, "send-wait", 0, "serve: before a loop iteration, wait at most this long until the frames of the last one are sent, e.g. 4ms (fewer and fuller frames under load, no wait otherwise)")
	flags.BoolVar(&opts.PrepareStmts, "prepare", false, "serve: with --direct=false, prepare the engine's statements once per write transaction; pays off with --group-commit")
	flags.BoolVar(&opts.Direct, "direct", true, "serve: run the engine's statements on the SQLite driver, prepared for the life of the connection; false = through PocketBase's dbx")
	flags.BoolVar(&thinMethods, "thin", false, "serve: the demo's methods use the thin record API (sync/thin.go) instead of PocketBase's records")
	flags.BoolVar(&opts.NoSavepoint, "no-savepoints", false, "serve: with --group-commit, run every call of a batch again when one fails, instead of a savepoint per call (for comparison)")
	flags.IntVar(&opts.QueueCalls, "queue-calls", 0, "serve: with --group-commit, how many calls of one connection may wait for the writer at once; 0 = its reader waits for each call")
	flags.BoolVar(&opts.Checkpoint, "checkpoint-thread", false, "serve: do WAL checkpoints on a connection and goroutine of their own; the log may grow to about 70 MB under load")
	flags.BoolVar(&rawSend, "raw-send", false, "serve: messages.send inserts with SQL instead of PocketBase's App.Save")
	var pprofAddr string
	var blockRate int
	flags.StringVar(&pprofAddr, "pprof", "", "serve: address for net/http/pprof and /debug/pbsync/timing, e.g. 127.0.0.1:6061")
	flags.IntVar(&blockRate, "pprof-block", 0, "serve: with --pprof, runtime.SetBlockProfileRate (ns); also turns on the mutex profile")
	flags.StringVar(&db.sync, "db-sync", "", "SQLite PRAGMA synchronous for PocketBase's connections (default: PocketBase's NORMAL)")
	flags.Int64Var(&db.mmap, "db-mmap", 0, "SQLite PRAGMA mmap_size in bytes (default: off)")
	flags.IntVar(&db.checkpoint, "db-checkpoint", 0, "SQLite PRAGMA wal_autocheckpoint in pages (default: SQLite's 1000)")

	flags.IntVar(&db.stmts, "db-stmts", defaultStmts, "C driver: prepared statements each connection keeps for reuse, those of PocketBase included; 0 = none")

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
		RunE: func(*cobra.Command, []string) error {
			if err := seed(app, seedA, seedC, seedM); err != nil {
				return err
			}
			return seedBench(app)
		},
	}
	benchFlags(flags, seedCmd) // --bench-app (benchapp.go)
	seedCmd.Flags().IntVar(&seedA, "agents", 500, "number of agents")
	seedCmd.Flags().IntVar(&seedC, "conversations", 200, "open conversations (C/4 closed ones are added)")
	seedCmd.Flags().IntVar(&seedM, "messages", 100, "messages per conversation")
	app.RootCmd.AddCommand(seedCmd)

	var typesOut string
	typesCmd := &cobra.Command{
		Use:          "types",
		Short:        "Write the TypeScript types of the registered queries, methods and presence",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// Only registered, not started: this works next to a running server.
			eng := pbsync.New(app, pbsync.Options{OpenRead: opts.OpenRead})
			registerDemo(eng)
			return writeTypes(eng, typesOut, cmd.OutOrStdout())
		},
	}
	typesCmd.Flags().StringVar(&typesOut, "out", "", "file to write, left alone if it is up to date (default: standard output)")
	app.RootCmd.AddCommand(typesCmd)
	var typesFile string
	flags.StringVar(&typesFile, "types", "", "serve: at start, write the TypeScript types to this file if they changed (for development)")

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
		if typesFile != "" {
			if eng == nil {
				return errors.New("--types needs --sync=on")
			}
			if err := writeTypes(eng, typesFile, nil); err != nil {
				return err
			}
		}
		if pprofAddr != "" {
			startPprof(pprofAddr, blockRate, eng)
		}
		if eng != nil {
			log.Printf("pbsync: sync on, driver=%s mode=%s verify=%v index=%v group-commit=%d prepare=%v direct=%v thin=%v queue-calls=%d checkpoint-thread=%v loop-delay=%s raw-send=%v build=%s",
				driverName, opts.Mode, opts.Verify, !opts.NoIndex, opts.GroupCommit, opts.PrepareStmts, eng.Direct(), thinMethods, opts.QueueCalls, opts.Checkpoint, opts.LoopDelay, rawSend, eng.Build())
		} else {
			log.Printf("pbsync: sync off (plain PocketBase)")
		}
		return se.Next()
	})

	// PocketBase opens the database before it parses the flags; the --db-* ones
	// must be known by then. (Mistakes are reported by the second parse.)
	_ = app.RootCmd.ParseFlags(os.Args[1:])
	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

// writeTypes generates the client's TypeScript types (sync/typescript.go) into
// a file, or to out without one. A file that is up to date is not touched, so
// that tools watching it do not run for nothing. Warnings go to the log.
func writeTypes(eng *pbsync.Engine, file string, out io.Writer) error {
	src, warnings, err := eng.TypeScript()
	for _, w := range warnings {
		log.Printf("pbsync types: warning: %s", w)
	}
	if err != nil {
		return fmt.Errorf("pbsync types: %w", err)
	}
	if file == "" {
		_, err = out.Write(src)
		return err
	}
	if old, err := os.ReadFile(file); err == nil && bytes.Equal(old, src) {
		return nil
	}
	return os.WriteFile(file, src, 0o644)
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
	if err := registerBench(app, eng); err != nil {
		return nil, err
	}
	if err := eng.Start(); err != nil {
		return nil, err
	}
	eng.BindHooks()
	r.GET("/sync", eng.HandleWS)
	return eng, nil
}
