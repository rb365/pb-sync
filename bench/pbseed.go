package main

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"math/big"
	"time"

	"golang.org/x/crypto/bcrypt"
	_ "modernc.org/sqlite"
)

// Isolated-workspaces layout for pbsync / PocketBase (-workspaces W > 1).
//
// `server seed` only knows the single-workspace layout and server/ belongs to the
// other agent, so for W > 1 the harness runs `server seed` first (which creates the
// schema, the indexes and the inbox_last view, and drops the change-log triggers),
// then replaces the rows here with the same SQL statements `server seed` uses
// (server/schema.go), in one transaction. The Meteor seed (seed.mjs) writes the
// same layout:
//
//   - workspaces ws%013d (1-based; the first is ws0000000000001), "Workspace w"
//   - C open + C/4 closed conversations and M messages per conversation, *per
//     workspace*; workspace w (0-based) owns conversations w*(C+C/4)+1 ..., the
//     first C of them open
//   - agent n (1-based, agent%04d@bench.test, u%014d) has role agent only on
//     workspace (n-1) mod W; agent 1 also has admin on its workspace
//   - customers and message authors are agents of the conversation's workspace
//   - `writers` users writer%02d@bench.test (ids u%014d after the agents, name
//     "Writer k") with role agent on every workspace; the load generator's writers
//     log in as them and hold no subscriptions
//   - one bcrypt hash (cost 10 like `server seed`, or 4 with -fast-login) reused
//     for every user
//   - messages round robin over all conversations, ids and created times
//     increasing together 1 s apart, the last one now
func wsID(w int) string { return fmt.Sprintf("ws%013d", w+1) }

func seedPBLayout(dbPath string, agents, convs, msgs, workspaces, writers, bcryptCost int) error {
	if agents < workspaces {
		return fmt.Errorf("need at least one agent per workspace (agents %d < workspaces %d)", agents, workspaces)
	}
	db, err := sql.Open("sqlite", "file:"+dbPath+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return err
	}
	defer db.Close()
	hash, err := bcrypt.GenerateFromPassword([]byte("benchpass123"), bcryptCost)
	if err != nil {
		return err
	}
	ts := func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05.000Z") }
	now := time.Now()
	perWS := convs + convs/4
	nconv := perWS * workspaces
	total := nconv * msgs
	agentsIn := func(w int) int { return (agents-w-1)/workspaces + 1 }
	agentOf := func(w, j int) string { return fmt.Sprintf("u%014d", w+1+j*workspaces) }

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, t := range []string{"roles", "messages", "conversations", "workspaces", "users", "_changes", "_calls"} {
		if _, err := tx.Exec("DELETE FROM " + t); err != nil && t[0] != '_' {
			return err
		}
	}
	created := ts(now.Add(-time.Duration(total+3600) * time.Second))
	for w := 0; w < workspaces; w++ {
		if _, err := tx.Exec("INSERT INTO workspaces (id, name) VALUES (?, ?)", wsID(w), fmt.Sprintf("Workspace %d", w+1)); err != nil {
			return err
		}
	}
	userQ, err := tx.Prepare(`INSERT INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated)
		VALUES (?, ?, 0, 1, ?, ?, ?, '', ?, ?)`)
	if err != nil {
		return err
	}
	roleQ, err := tx.Prepare("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, ?, ?)")
	if err != nil {
		return err
	}
	rid := 0
	addRole := func(uid, role, scope string) error {
		rid++
		_, err := roleQ.Exec(fmt.Sprintf("r%014d", rid), uid, role, scope)
		return err
	}
	addUser := func(uid, email, name string) error {
		_, err := userQ.Exec(uid, email, string(hash), randomString(50), name, created, created)
		return err
	}
	for i := 1; i <= agents; i++ {
		uid := fmt.Sprintf("u%014d", i)
		if err := addUser(uid, fmt.Sprintf("agent%04d@bench.test", i), fmt.Sprintf("Agent %d", i)); err != nil {
			return err
		}
		ws := wsID((i - 1) % workspaces)
		if err := addRole(uid, "agent", ws); err != nil {
			return err
		}
		if i == 1 {
			if err := addRole(uid, "admin", ws); err != nil {
				return err
			}
		}
	}
	for k := 1; k <= writers; k++ {
		uid := fmt.Sprintf("u%014d", agents+k)
		if err := addUser(uid, fmt.Sprintf("writer%02d@bench.test", k), fmt.Sprintf("Writer %d", k)); err != nil {
			return err
		}
		for w := 0; w < workspaces; w++ {
			if err := addRole(uid, "agent", wsID(w)); err != nil {
				return err
			}
		}
	}
	convQ, err := tx.Prepare(`INSERT INTO conversations (id, workspace, subject, status, customer, created, updated)
		VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	for j := 1; j <= nconv; j++ {
		w := (j - 1) / perWS
		status := "open"
		if (j-1)%perWS >= convs {
			status = "closed"
		}
		if _, err := convQ.Exec(fmt.Sprintf("c%014d", j), wsID(w), fmt.Sprintf("Conversation %d", j), status, agentOf(w, 0), created, created); err != nil {
			return err
		}
	}
	msgQ, err := tx.Prepare(`INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, 0, ?)`)
	if err != nil {
		return err
	}
	k := 0
	for m := 0; m < msgs; m++ {
		for j := 1; j <= nconv; j++ {
			k++
			w := (j - 1) / perWS
			if _, err := msgQ.Exec(fmt.Sprintf("m%014d", k), fmt.Sprintf("c%014d", j), agentOf(w, (k-1)%agentsIn(w)),
				fmt.Sprintf("Message %d of conversation %d", m+1, j), ts(now.Add(-time.Duration(total-k)*time.Second))); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	_, err = db.Exec("ANALYZE")
	return err
}

func randomString(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	for i := range b {
		v, _ := rand.Int(rand.Reader, big.NewInt(int64(len(alphabet))))
		b[i] = alphabet[v.Int64()]
	}
	return string(b)
}
