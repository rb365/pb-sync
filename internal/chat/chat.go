// Package chat is the in-process stand-in for Zero's query and mutate
// endpoints. Upstream zero-cache forwards named queries to the app's query
// URL and custom mutators to the app's push URL. This bake-off keeps both
// inside the PocketBase process, registered under the same names the
// @rocicorp/zero client uses.
package chat

import (
	"fmt"

	"github.com/pocketbase/pocketbase/core"
	"zero-pocketbase/internal/store"
	"zero-pocketbase/internal/zql"
)

// Registry plans named queries and runs custom mutators.
type Registry struct{}

// Plan implements store.Planner.
func (Registry) Plan(name string, args []any) (zql.AST, error) {
	switch name {
	case "channel.list":
		return zql.AST{
			Table:   "channel",
			OrderBy: []zql.OrderPart{{Column: "name", Dir: "asc"}},
		}, nil
	case "author.all":
		return zql.AST{Table: "author"}, nil
	case "message.byChannel":
		obj, err := argObject(args)
		if err != nil {
			return zql.AST{}, err
		}
		id, _ := obj["channelID"].(string)
		if id == "" {
			return zql.AST{}, fmt.Errorf("message.byChannel requires channelID")
		}
		n := 120
		return zql.AST{
			Table: "message",
			Where: &zql.Condition{
				Type:  "simple",
				Op:    "=",
				Left:  &zql.ValuePos{Type: "column", Name: "channelID"},
				Right: &zql.ValuePos{Type: "literal", Value: id},
			},
			Related: []zql.Correlated{{
				Correlation: zql.Correlation{ParentField: []string{"authorID"}, ChildField: []string{"id"}},
				Subquery:    zql.AST{Table: "author", Alias: "author"},
				System:      "client",
			}},
			OrderBy: []zql.OrderPart{{Column: "createdAt", Dir: "desc"}},
			Limit:   &n,
		}, nil
	default:
		return zql.AST{}, fmt.Errorf("unknown query %s", name)
	}
}

// Apply implements store.Mutator.
func (Registry) Apply(tx core.App, name string, args []any) error {
	obj, err := argObject(args)
	if err != nil {
		return err
	}
	switch name {
	case "_zero_cleanupResults":
		// The stock client asks the app to drop stored mutation results.
		// Results here live in zero_mutation until the process restarts.
		return nil
	case "author.ensure":
		id, name, err := idAndName(obj)
		if err != nil {
			return err
		}
		return upsert(tx, "author", map[string]any{"id": id, "name": name})
	case "channel.create":
		id, name, err := idAndName(obj)
		if err != nil {
			return err
		}
		return insertNew(tx, "channel", map[string]any{"id": id, "name": name})
	case "message.send":
		return sendMessage(tx, obj)
	default:
		return &store.AppError{Message: "unknown mutator " + name}
	}
}

func argObject(args []any) (map[string]any, error) {
	if len(args) == 0 {
		return nil, &store.AppError{Message: "missing mutator arguments"}
	}
	obj, ok := args[0].(map[string]any)
	if !ok {
		return nil, &store.AppError{Message: "mutator argument must be an object"}
	}
	return obj, nil
}

func idAndName(obj map[string]any) (string, string, error) {
	id, _ := obj["id"].(string)
	name, _ := obj["name"].(string)
	if !idOK(id) {
		return "", "", &store.AppError{Message: "id must be 1-64 lowercase letters or digits"}
	}
	if name == "" || len(name) > 200 {
		return "", "", &store.AppError{Message: "name is required"}
	}
	return id, name, nil
}

func idOK(id string) bool {
	if len(id) < 1 || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

func sendMessage(tx core.App, obj map[string]any) error {
	id, _ := obj["id"].(string)
	channelID, _ := obj["channelID"].(string)
	authorID, _ := obj["authorID"].(string)
	body, _ := obj["body"].(string)
	if !idOK(id) || !idOK(channelID) || !idOK(authorID) {
		return &store.AppError{Message: "message ids must be lowercase letters or digits"}
	}
	if body == "" || len([]rune(body)) > 4000 {
		return &store.AppError{Message: "message body is required"}
	}
	created, ok := whole(obj["createdAt"])
	if !ok {
		return &store.AppError{Message: "createdAt must be an integer timestamp"}
	}
	// Insert-if-absent. Replaying a confirmed mutation must not duplicate it.
	if _, err := tx.FindRecordById("message", id); err == nil {
		return nil
	}
	col, err := tx.FindCollectionByNameOrId("message")
	if err != nil {
		return err
	}
	rec := core.NewRecord(col)
	rec.Id = id
	rec.Set("channelID", channelID)
	rec.Set("authorID", authorID)
	rec.Set("body", body)
	rec.Set("createdAt", created)
	return tx.Save(rec)
}

func whole(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		if n != float64(int64(n)) {
			return 0, false
		}
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	default:
		return 0, false
	}
}

func upsert(tx core.App, table string, row map[string]any) error {
	id, _ := row["id"].(string)
	rec, err := tx.FindRecordById(table, id)
	if err != nil {
		col, err := tx.FindCollectionByNameOrId(table)
		if err != nil {
			return err
		}
		rec = core.NewRecord(col)
		rec.Id = id
	}
	for k, v := range row {
		if k == "id" {
			continue
		}
		rec.Set(k, v)
	}
	return tx.Save(rec)
}

func insertNew(tx core.App, table string, row map[string]any) error {
	id, _ := row["id"].(string)
	if _, err := tx.FindRecordById(table, id); err == nil {
		return nil
	}
	return upsert(tx, table, row)
}

// Seed loads the standup channels the demo opens on. A second boot leaves
// the rows alone so restarts do not advance the replica cookie.
func Seed(st *store.Store) error {
	if st.Exists("message", "seed00000000001") {
		return nil
	}
	authors := []struct{ id, name string }{
		{"ada", "Ada"},
		{"linus", "Linus"},
		{"grace", "Grace"},
	}
	for _, a := range authors {
		if err := st.PutRow("author", map[string]any{"id": a.id, "name": a.name}); err != nil {
			return err
		}
	}
	channels := []struct{ id, name string }{
		{"general", "General"},
		{"design", "Design"},
		{"incidents", "Incidents"},
	}
	for _, c := range channels {
		if err := st.PutRow("channel", map[string]any{"id": c.id, "name": c.name}); err != nil {
			return err
		}
	}
	notes := []struct {
		ch, author, body string
	}{
		{"general", "ada", "Morning. Shipping the relay cutover today — keep notes in this channel."},
		{"general", "linus", "I'll post deploy notes here instead of the old thread."},
		{"general", "grace", "On-call handoff is at 16:00. Nothing paging overnight."},
		{"design", "ada", "The composer should feel instant. If a send waits on the server, that's a bug."},
		{"design", "grace", "Trying a paper background. Say if the contrast is too low on your laptop."},
		{"design", "linus", "Channel list can stay narrow. Names are short on purpose."},
		{"incidents", "grace", "No open incidents. Last one was a stuck socket that recovered on its own."},
		{"incidents", "linus", "If you cut the socket from the header, wait a few seconds — the client retries on its own."},
		{"general", "ada", "Two tabs should show the same note without a refresh."},
		{"general", "grace", "I left a draft about the Friday demo in Design."},
		{"design", "ada", "Empty channels should say so, not show a spinner forever."},
		{"incidents", "ada", "Write down the time you saw it. Timestamps come from the sender."},
		{"general", "linus", "Seed notes stop here. Anything newer was typed by someone in the room."},
		{"design", "grace", "Mobile: the channel list collapses. The composer stays at the bottom."},
		{"incidents", "linus", "Catch-up after a disconnect should land on its own. Don't resend by hand."},
	}
	// Idempotent ids so a second boot doesn't duplicate the transcript.
	for i, n := range notes {
		id := fmt.Sprintf("seed%011d", i+1)
		if err := st.PutRow("message", map[string]any{
			"id":        id,
			"channelID": n.ch,
			"authorID":  n.author,
			"body":      n.body,
			"createdAt": int64(1_700_000_000_000 + i*60_000),
		}); err != nil {
			return err
		}
	}
	return nil
}
