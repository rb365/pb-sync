package main

// Write-path options: profiling, SQLite connection settings and the raw
// messages.send variant. All default to the behaviour without them.

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on http.DefaultServeMux
	"runtime"
	"strings"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"

	pbsync "pbsync/sync"
)

// dbFlags are the SQLite settings of PocketBase's connections (--db-*).
type dbFlags struct {
	sync       string // PRAGMA synchronous; "" = PocketBase's default (NORMAL)
	mmap       int64  // PRAGMA mmap_size; 0 = default
	checkpoint int    // PRAGMA wal_autocheckpoint; 0 = default (1000 pages)
}

// connect is PocketBase's DBConnect: its default connection unless a --db-*
// flag is set, else the same pragmas with the overrides. (It runs at
// bootstrap, after the flags are parsed.)
func (f *dbFlags) connect(dbPath string) (*dbx.DB, error) {
	if nativeConnect != nil {
		return nativeConnect(dbPath)
	}
	if f.sync == "" && f.mmap == 0 && f.checkpoint == 0 {
		return core.DefaultDBConnect(dbPath)
	}
	sync := "NORMAL"
	if f.sync != "" {
		sync = strings.ToUpper(f.sync)
	}
	// PocketBase v0.40's DefaultDBConnect pragmas, with synchronous replaced.
	pragmas := "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=journal_size_limit(200000000)" +
		"&_pragma=synchronous(" + sync + ")&_pragma=foreign_keys(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-32000)"
	if f.mmap > 0 {
		pragmas += fmt.Sprintf("&_pragma=mmap_size(%d)", f.mmap)
	}
	if f.checkpoint > 0 {
		pragmas += fmt.Sprintf("&_pragma=wal_autocheckpoint(%d)", f.checkpoint)
	}
	return dbx.Open("sqlite", dbPath+pragmas+"&_defensive=1")
}

// rawSend switches messages.send to sendRaw (--raw-send).
var rawSend bool

// startPprof serves net/http/pprof and the engine's write-path timing
// (/debug/pbsync/timing, ?reset=1 zeroes the counters) on addr.
func startPprof(addr string, blockRate int, eng *pbsync.Engine) {
	if blockRate > 0 {
		runtime.SetBlockProfileRate(blockRate)
		runtime.SetMutexProfileFraction(100)
	}
	http.HandleFunc("/debug/pbsync/timing", func(w http.ResponseWriter, r *http.Request) {
		if eng == nil {
			http.Error(w, "sync off", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(eng.Timing(r.URL.Query().Get("reset") == "1"))
	})
	go func() { log.Println("pprof:", http.ListenAndServe(addr, nil)) }()
}

// sendRaw is messages.send's write without PocketBase's record layer: one
// INSERT in the method's transaction. The change-log trigger renders the row
// exactly as for App.Save. What it skips: field validation (the method has
// already checked the conversation; the author is the authenticated user)
// and PocketBase's model hooks and events for the record (OnRecordCreate and
// friends, including PocketBase's own realtime broadcast).
func sendRaw(c *pbsync.MethodCtx, conv, text string, internal bool) (string, error) {
	id := core.GenerateDefaultRandomId()
	_, err := c.App.DB().NewQuery("INSERT INTO messages (id, conversation, author, text, internal, created) " +
		"VALUES ({:id}, {:conv}, {:author}, {:text}, {:internal}, {:created})").
		Bind(dbx.Params{"id": id, "conv": conv, "author": c.User, "text": text, "internal": internal,
			"created": types.NowDateTime().String()}).Execute()
	return id, err
}
