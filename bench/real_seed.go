package main

// The data of the real-life scenarios, the same for both servers: the server's
// `seed --bench-app` makes the tables, the rows are written here. One set per
// server is kept with a login token for every user, and copied for each run.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// rlayout: workspaces of usersPer users, each with open conversations and items;
// then four workspaces for the scenarios themselves, and their users.
type rlayout struct {
	Workspaces, UsersPer, Convs, Messages, Items, Big int
}

const (
	nProbes  = 120 // users of the probe, big and bulk workspaces
	nLoggers = 100 // users with a password of normal cost, for logins
	toggled  = 4   // the last conversations of a workspace change their status, the others get the messages
)

var realLayout = rlayout{Workspaces: 1900, UsersPer: 10, Convs: 12, Messages: 10, Items: 30, Big: 20_000}

func (l rlayout) users() int           { return l.Workspaces * l.UsersPer }
func (l rlayout) canaryWS() int        { return l.Workspaces }
func (l rlayout) probeWS() int         { return l.Workspaces + 1 }
func (l rlayout) bigWS() int           { return l.Workspaces + 2 }
func (l rlayout) bulkWS() int          { return l.Workspaces + 3 }
func (l rlayout) canaryUser(i int) int { return l.users() + 1 + i } // two
func (l rlayout) probeUser(i int) int  { return l.users() + 3 + i }
func (l rlayout) logger(i int) int     { return l.users() + 3 + nProbes + i }
func (l rlayout) total() int           { return l.users() + 2 + nProbes + nLoggers }

func userID(n int) string     { return fmt.Sprintf("u%014d", n) }
func userEmail(n int) string  { return fmt.Sprintf("agent%04d@bench.test", n) }
func convID(ws, i int) string { return fmt.Sprintf("c%08d%06d", ws+1, i+1) }
func itemID(ws, i int) string { return fmt.Sprintf("i%08d%06d", ws+1, i+1) }
func wsTag(ws int) string     { return fmt.Sprintf("w%d", ws+1) }

func seedReal(dbPath string, l rlayout) error {
	db, err := sql.Open("sqlite", "file:"+dbPath+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return err
	}
	defer db.Close()
	cheap, err := bcrypt.GenerateFromPassword([]byte("benchpass123"), 4)
	if err != nil {
		return err
	}
	normal, err := bcrypt.GenerateFromPassword([]byte("benchpass123"), 10)
	if err != nil {
		return err
	}
	const layout = "2006-01-02 15:04:05.000Z"
	now := time.Now().UTC()
	old := now.Add(-24 * time.Hour).Format(layout)
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var failed error
	exec := func(q string, args ...any) {
		if failed == nil {
			_, failed = tx.Exec(q, args...)
		}
	}
	prepare := func(q string) func(args ...any) {
		st, err := tx.Prepare(q)
		if failed == nil {
			failed = err
		}
		return func(args ...any) {
			if failed == nil {
				_, failed = st.Exec(args...)
			}
		}
	}
	for _, t := range []string{"items", "roles", "messages", "conversations", "workspaces", "users"} {
		exec("DELETE FROM " + t)
	}
	addUser := prepare(`INSERT INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated)
		VALUES (?, ?, 0, 1, ?, ?, ?, '', ?, ?)`)
	addRole := prepare("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, 'agent', ?)")
	addWS := prepare("INSERT INTO workspaces (id, name) VALUES (?, ?)")
	addConv := prepare(`INSERT INTO conversations (id, workspace, subject, status, customer, created, updated) VALUES (?, ?, ?, 'open', ?, ?, ?)`)
	addMsg := prepare(`INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, 0, ?)`)
	addItem := prepare(`INSERT INTO items (id, workspace, text, done, pos, note, created, updated) VALUES (?, ?, ?, 0, ?, '', ?, ?)`)
	roles, msgs := 0, 0
	role := func(user int, ws int) {
		roles++
		addRole(fmt.Sprintf("r%014d", roles), userID(user), wsID(ws))
	}
	fill := func(ws, convs, messages, items, author, authors int) {
		addWS(wsID(ws), "Workspace "+wsTag(ws))
		for c := 0; c < convs; c++ {
			addConv(convID(ws, c), wsID(ws), wsTag(ws)+" conversation", userID(author), old, old)
			for m := 0; m < messages; m++ {
				msgs++
				addMsg(fmt.Sprintf("m%014d", msgs), convID(ws, c), userID(author+m%authors), fmt.Sprintf("%s message %d of the seed", wsTag(ws), m),
					now.Add(time.Duration(m-messages)*time.Minute).Format(layout))
			}
		}
		for i := 0; i < items; i++ {
			addItem(itemID(ws, i), wsID(ws), fmt.Sprintf("%s item %d of the seed", wsTag(ws), i), i+1, old, old)
		}
	}
	for n := 1; n <= l.total(); n++ {
		hash := cheap
		if n >= l.logger(0) {
			hash = normal
		}
		addUser(userID(n), userEmail(n), string(hash), randomString(50), fmt.Sprintf("User %d", n), old, old)
	}
	for w := 0; w < l.Workspaces; w++ {
		first := w*l.UsersPer + 1
		fill(w, l.Convs, l.Messages, l.Items, first, l.UsersPer)
		for u := 0; u < l.UsersPer; u++ {
			role(first+u, w)
		}
	}
	fill(l.canaryWS(), 1, 5, 5, l.canaryUser(0), 1)
	role(l.canaryUser(0), l.canaryWS())
	role(l.canaryUser(1), l.canaryWS())
	fill(l.probeWS(), 1, 5, 20, l.probeUser(0), 1)
	fill(l.bigWS(), 0, 0, l.Big, l.probeUser(0), 1)
	fill(l.bulkWS(), 0, 0, 100, l.probeUser(0), 1)
	for p := 0; p < nProbes; p++ {
		for _, ws := range []int{l.probeWS(), l.bigWS(), l.bulkWS()} {
			role(l.probeUser(p), ws)
		}
	}
	if failed != nil {
		return failed
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if _, err := db.Exec("ANALYZE"); err != nil {
		return err
	}
	_, err = db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	return err
}

// template returns a folder with the data and tokens.json, made if missing.
func (r *realRun) template() (string, []string, error) {
	dir := filepath.Join(r.cfg.work, "template-"+r.cfg.kind)
	tokensFile := filepath.Join(dir, "tokens.json")
	var tokens []string
	if fi, err := os.Stat(tokensFile); err == nil && time.Since(fi.ModTime()) < 72*time.Hour { // tokens live 5 days
		b, err := os.ReadFile(tokensFile)
		if err != nil {
			return "", nil, err
		}
		err = json.Unmarshal(b, &tokens)
		return dir, tokens, err
	}
	r.logf("making the data set for %s", r.cfg.kind)
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", nil, err
	}
	data := filepath.Join(dir, "data")
	if out, err := exec.Command(r.cfg.bin, "seed", "--dev=false", "--dir="+data, "--bench-app", "--agents=1", "--conversations=1",
		"--messages=1", "--items=1", "--big-items=1").CombinedOutput(); err != nil {
		return "", nil, fmt.Errorf("seed: %v: %s", err, out)
	}
	l := realLayout
	if err := seedReal(filepath.Join(data, "data.db"), l); err != nil {
		return "", nil, fmt.Errorf("seed: %w", err)
	}
	// the tokens, from a server without limits
	s := &rserver{bin: r.cfg.bin, dir: data, base: r.base(), logPath: filepath.Join(dir, "log"), args: r.serveArgs(data, "")}
	if err := s.start(); err != nil {
		return "", nil, err
	}
	defer s.stop()
	tokens = make([]string, l.total()+1)
	var next atomic.Int64
	var wg sync.WaitGroup
	var firstErr atomic.Value
	var ctr atomic.Int64
	for k := 0; k < 8; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n := int(next.Add(1))
				if n > l.total() {
					return
				}
				tok, id, err := pbAuth(context.Background(), s.base, userEmail(n), "benchpass123", &ctr)
				if err == nil && id != userID(n) {
					err = fmt.Errorf("logged in as %s, not %s", id, userID(n))
				}
				if err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
				tokens[n] = tok
			}
		}()
	}
	wg.Wait()
	if err, _ := firstErr.Load().(error); err != nil {
		return "", nil, err
	}
	s.stop()
	b, _ := json.Marshal(tokens)
	return dir, tokens, os.WriteFile(tokensFile, b, 0o600)
}
