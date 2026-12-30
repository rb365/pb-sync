package main

import (
	"fmt"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/security"
	"github.com/pocketbase/pocketbase/tools/types"
	"golang.org/x/crypto/bcrypt"

	pbsync "pbsync/sync"
)

const workspaceID = "ws0000000000001"

// seedNow is the seed's clock (tests fix it so two seeded databases are identical).
var seedNow = time.Now

// ensureSchema creates the demo collections, indexes and the inbox_last view if missing.
func ensureSchema(app core.App) error {
	users, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		return err
	}
	find := func(name string) *core.Collection {
		c, _ := app.FindCollectionByNameOrId(name)
		return c
	}
	if find("workspaces") == nil {
		// PocketBase notes the address and browser of every login, to send a mail
		// when it is a new one. That is a write per login, and it waits for the
		// writer: during a slow method nobody could log in. Only done for a new
		// database, so that the setting can be turned on again in the dashboard.
		users.AuthAlert.Enabled = false
		if err := app.Save(users); err != nil {
			return fmt.Errorf("users: %w", err)
		}
		c := core.NewBaseCollection("workspaces")
		c.Fields.Add(&core.TextField{Name: "name"})
		if err := app.Save(c); err != nil {
			return fmt.Errorf("workspaces: %w", err)
		}
	}
	workspaces := find("workspaces")
	if find("conversations") == nil {
		c := core.NewBaseCollection("conversations")
		c.Fields.Add(
			&core.RelationField{Name: "workspace", CollectionId: workspaces.Id, MaxSelect: 1},
			&core.TextField{Name: "subject"},
			&core.SelectField{Name: "status", Values: []string{"open", "closed"}, MaxSelect: 1},
			&core.RelationField{Name: "customer", CollectionId: users.Id, MaxSelect: 1},
			&core.AutodateField{Name: "created", OnCreate: true},
			&core.AutodateField{Name: "updated", OnCreate: true, OnUpdate: true},
		)
		c.AddIndex("idx_conversations_workspace_status", false, "workspace, status", "")
		if err := app.Save(c); err != nil {
			return fmt.Errorf("conversations: %w", err)
		}
	}
	conversations := find("conversations")
	if find("messages") == nil {
		c := core.NewBaseCollection("messages")
		c.Fields.Add(
			&core.RelationField{Name: "conversation", CollectionId: conversations.Id, MaxSelect: 1},
			&core.RelationField{Name: "author", CollectionId: users.Id, MaxSelect: 1},
			&core.TextField{Name: "text"},
			&core.BoolField{Name: "internal"},
			&core.AutodateField{Name: "created", OnCreate: true},
		)
		c.AddIndex("idx_messages_conversation_created", false, "conversation, created, id", "")
		if err := app.Save(c); err != nil {
			return fmt.Errorf("messages: %w", err)
		}
	}
	if find("roles") == nil {
		c := core.NewBaseCollection("roles")
		c.Fields.Add(
			&core.RelationField{Name: "user", CollectionId: users.Id, MaxSelect: 1},
			&core.TextField{Name: "role"},
			&core.TextField{Name: "scope"},
		)
		c.AddIndex("idx_roles_user_scope", false, "user, scope", "")
		if err := app.Save(c); err != nil {
			return fmt.Errorf("roles: %w", err)
		}
	}
	if find("inbox_last") == nil {
		c := core.NewViewCollection("inbox_last")
		c.ViewQuery = `SELECT c.id AS id, c.id AS conversation, c.workspace AS workspace,
	m.text AS text, m.author AS author, m.created AS created
FROM conversations c
JOIN messages m ON m.id = (SELECT m2.id FROM messages m2 WHERE m2.conversation = c.id ORDER BY m2.created DESC, m2.id DESC LIMIT 1)`
		if err := app.Save(c); err != nil {
			return fmt.Errorf("inbox_last: %w", err)
		}
	}
	return nil
}

// applyRules sets the PocketBase API rules of the stock-PocketBase baseline
// (serve --sync=off). They let any agent of a workspace create messages with
// any author, so they must not be in force next to the sync engine, which
// closes the REST record API when it starts (sync/rest.go).
func applyRules(app core.App, mode string) error {
	authed := `@request.auth.id != ""`
	var conv, msg, msgCreate string
	switch mode {
	case "join":
		// joins through roles: a roles row for the caller whose scope is the workspace
		conv = authed + ` && @request.auth.roles_via_user.scope ?= workspace`
		msg = authed + ` && @request.auth.roles_via_user.scope ?= conversation.workspace`
		msgCreate = msg
	case "simple":
		conv, msg, msgCreate = authed, authed, authed
	default:
		return fmt.Errorf("unknown --rules %q (join|simple)", mode)
	}
	set := func(name, list, create string) error {
		c, err := app.FindCollectionByNameOrId(name)
		if err != nil {
			return err
		}
		c.ListRule, c.ViewRule = types.Pointer(list), types.Pointer(list)
		if c.Type != core.CollectionTypeView {
			if create == "" {
				c.CreateRule = nil
			} else {
				c.CreateRule = types.Pointer(create)
			}
		}
		return app.Save(c)
	}
	if err := set("conversations", conv, conv); err != nil {
		return err
	}
	if err := set("messages", msg, msgCreate); err != nil {
		return err
	}
	if err := set("inbox_last", conv, ""); err != nil {
		return err
	}
	// authors and roles must be readable for expand=author and for the join rule
	users, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		return err
	}
	users.ListRule, users.ViewRule = types.Pointer(authed), types.Pointer(authed)
	if err := app.Save(users); err != nil {
		return err
	}
	return set("roles", `user = @request.auth.id`, "")
}

// seed writes the deterministic benchmark data set with direct SQL in one transaction.
func seed(app core.App, agents, convs, msgs int) error {
	start := time.Now()
	hash, err := bcrypt.GenerateFromPassword([]byte("benchpass123"), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	ts := func(t time.Time) string { return t.UTC().Format(types.DefaultDateLayout) }
	now := seedNow()
	total := (convs + convs/4) * msgs
	err = app.RunInTransaction(func(tx core.App) error {
		if err := pbsync.DropTriggers(tx); err != nil {
			return err
		}
		db := tx.DB()
		exec := func(q string, p dbx.Params) error {
			_, err := db.NewQuery(q).Bind(p).Execute()
			return err
		}
		for _, t := range []string{"roles", "messages", "conversations", "workspaces", "users"} {
			if err := exec("DELETE FROM "+t, nil); err != nil {
				return err
			}
		}
		for _, t := range []string{"_changes", "_calls"} {
			_ = exec("DELETE FROM "+t, nil) // may not exist yet
		}
		created := ts(now.Add(-time.Duration(total+3600) * time.Second))
		if err := exec("INSERT INTO workspaces (id, name) VALUES ({:id}, 'Workspace 1')", dbx.Params{"id": workspaceID}); err != nil {
			return err
		}
		userQ := db.NewQuery(`INSERT INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated)
			VALUES ({:id}, {:email}, 0, 1, {:pw}, {:tk}, {:name}, '', {:t}, {:t})`).Prepare()
		defer userQ.Close()
		roleQ := db.NewQuery("INSERT INTO roles (id, user, role, scope) VALUES ({:id}, {:user}, {:role}, {:scope})").Prepare()
		defer roleQ.Close()
		rid := 0
		for i := 1; i <= agents; i++ {
			uid := fmt.Sprintf("u%014d", i)
			if _, err := userQ.Bind(dbx.Params{"id": uid, "email": fmt.Sprintf("agent%04d@bench.test", i),
				"pw": string(hash), "tk": security.RandomString(50), "name": fmt.Sprintf("Agent %d", i), "t": created}).Execute(); err != nil {
				return err
			}
			roles := []string{"agent"}
			if i == 1 {
				roles = append(roles, "admin") // so the demo can grant and revoke
			}
			for _, r := range roles {
				rid++
				if _, err := roleQ.Bind(dbx.Params{"id": fmt.Sprintf("r%014d", rid), "user": uid, "role": r, "scope": workspaceID}).Execute(); err != nil {
					return err
				}
			}
		}
		nconv := convs + convs/4
		convQ := db.NewQuery(`INSERT INTO conversations (id, workspace, subject, status, customer, created, updated)
			VALUES ({:id}, {:ws}, {:subject}, {:status}, {:customer}, {:t}, {:t})`).Prepare()
		defer convQ.Close()
		for j := 1; j <= nconv; j++ {
			status := "open"
			if j > convs {
				status = "closed"
			}
			if _, err := convQ.Bind(dbx.Params{"id": fmt.Sprintf("c%014d", j), "ws": workspaceID,
				"subject": fmt.Sprintf("Conversation %d", j), "status": status, "customer": "u00000000000001", "t": created}).Execute(); err != nil {
				return err
			}
		}
		msgQ := db.NewQuery(`INSERT INTO messages (id, conversation, author, text, internal, created)
			VALUES ({:id}, {:conv}, {:author}, {:text}, 0, {:t})`).Prepare()
		defer msgQ.Close()
		// round robin over conversations so every conversation has recent messages;
		// ids and created times increase together, 1 s apart, the last one now
		k := 0
		for m := 0; m < msgs; m++ {
			for j := 1; j <= nconv; j++ {
				k++
				if _, err := msgQ.Bind(dbx.Params{"id": fmt.Sprintf("m%014d", k), "conv": fmt.Sprintf("c%014d", j),
					"author": fmt.Sprintf("u%014d", (k-1)%agents+1), "text": fmt.Sprintf("Message %d of conversation %d", m+1, j),
					"t": ts(now.Add(-time.Duration(total-k) * time.Second))}).Execute(); err != nil {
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
	fmt.Printf("seeded %d agents, %d conversations (%d open), %d messages in %s\n",
		agents, convs+convs/4, convs, total, time.Since(start).Round(time.Millisecond))
	return nil
}
