package main

import (
	"cmp"
	"errors"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

// The demo's arguments, results and presence data. Their JSON form is the wire
// protocol, and testdata/demo.gen.ts is generated from them (types_test.go).
type (
	InboxArgs struct {
		Workspace string `json:"workspace"`
		Status    string `json:"status,omitempty"` // open (the default) or closed
	}
	ConversationArgs struct {
		Conversation string `json:"conversation"`
	}
	SendArgs struct {
		Conversation string `json:"conversation"`
		Text         string `json:"text"`
		Internal     bool   `json:"internal,omitempty"`
	}
	SetStatusArgs struct {
		Conversation string `json:"conversation"`
		Status       string `json:"status"` // open or closed
	}
	RoleArgs struct {
		User  string `json:"user"`
		Role  string `json:"role"`
		Scope string `json:"scope"` // a workspace or conversation id
	}

	IDResult struct {
		ID string `json:"id"`
	}
	StatusResult struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	GrantResult struct {
		ID      string `json:"id"`
		Created bool   `json:"created"` // false: the user had the role already
	}
	RevokeResult struct {
		Removed int `json:"removed"`
	}

	MemberInfo struct {
		Name string `json:"name"`
	}
	TypingState struct {
		Typing bool `json:"typing"`
	}
)

// Validate runs after decoding; its error is sent to the client as bad_args.
func (a InboxArgs) Validate() error {
	if a.Status != "" && a.Status != "open" && a.Status != "closed" {
		return errors.New(`argument "status" must be "open" or "closed"`)
	}
	return nil
}

func notFound(what string) error { return &pbsync.Error{Code: "not_found", Message: "no such " + what} }

// conversationAccess is the read rule of a conversation: agents of its
// workspace (agent = true) and its customers.
func conversationAccess(c *pbsync.QueryCtx, conv string) (agent bool, err error) {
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

// conversationPresence registers who has a conversation open. The state is
// {typing: bool}; the server refuses any other (bad_state).
func conversationPresence(eng *pbsync.Engine) *pbsync.PresenceHandle {
	return pbsync.Presence[TypingState](eng, "conversation", func(c *pbsync.QueryCtx, a ConversationArgs) (key string, info MemberInfo, err error) {
		if _, err := conversationAccess(c, a.Conversation); err != nil {
			return "", info, err
		}
		err = c.QueryRow("SELECT name FROM users WHERE id = ?", c.User).Scan(&info.Name)
		return a.Conversation, info, err
	})
}

// registerDemo registers the demo queries, methods and presence (PLAN.md "Demo queries and methods").
func registerDemo(eng *pbsync.Engine) {
	author := func() *pbsync.Q { return pbsync.From("users").Fields("name") }

	pbsync.Query(eng, "inbox", func(c *pbsync.QueryCtx, a InboxArgs) (*pbsync.Node, error) {
		if !c.HasRole(a.Workspace, "agent", "admin") {
			return nil, pbsync.Forbidden("not an agent of this workspace")
		}
		status := cmp.Or(a.Status, "open")
		return pbsync.From("conversations").Where("workspace", a.Workspace).Where("status", status).
			Fields("subject", "status", "customer", "updated").
			Many("messages", "conversation", pbsync.From("messages").
				Fields("text", "author", "internal", "created").OrderDesc("created").Limit(1).
				One("author", "author", author())).
			Node(), nil
	})

	pbsync.Query(eng, "conversation", func(c *pbsync.QueryCtx, a ConversationArgs) (*pbsync.Node, error) {
		agent, err := conversationAccess(c, a.Conversation)
		if err != nil {
			return nil, err
		}
		messages := pbsync.From("messages").Fields("text", "author", "internal", "created").
			OrderDesc("created").Limit(50).One("author", "author", author())
		if !agent {
			messages.Where("internal", false)
		}
		return pbsync.From("conversations").Where("id", a.Conversation).
			Fields("subject", "status", "customer", "workspace", "updated").
			Many("messages", "conversation", messages).Node(), nil
	})

	conversationPresence(eng)

	if thinMethods {
		registerThinMethods(eng)
		return
	}

	// conversation loads a conversation and reports whether the caller is an agent of its workspace.
	conversation := func(c *pbsync.MethodCtx, id string) (*core.Record, bool, error) {
		rec, err := c.App.FindRecordById("conversations", id)
		if err != nil {
			return nil, false, notFound("conversation")
		}
		return rec, c.HasRole(rec.GetString("workspace"), "agent", "admin"), nil
	}

	pbsync.Method(eng, "messages.send", func(c *pbsync.MethodCtx, a SendArgs) (res IDResult, err error) {
		conv, agent, err := conversation(c, a.Conversation)
		if err != nil {
			return res, err
		}
		switch {
		case a.Text == "":
			return res, pbsync.BadRequest("empty text")
		case agent:
		case !c.HasRole(conv.Id, "customer"):
			return res, pbsync.Forbidden("no access to this conversation")
		case a.Internal:
			return res, pbsync.Forbidden("customers cannot write internal notes")
		}
		if rawSend {
			res.ID, err = sendRaw(c, conv.Id, a.Text, a.Internal)
			return res, err
		}
		col, err := c.App.FindCachedCollectionByNameOrId("messages")
		if err != nil {
			return res, err
		}
		m := core.NewRecord(col)
		m.Set("conversation", conv.Id)
		m.Set("author", c.User)
		m.Set("text", a.Text)
		m.Set("internal", a.Internal)
		if err := c.App.Save(m); err != nil {
			return res, err
		}
		return IDResult{m.Id}, nil
	})

	pbsync.Method(eng, "conversations.setStatus", func(c *pbsync.MethodCtx, a SetStatusArgs) (res StatusResult, err error) {
		conv, agent, err := conversation(c, a.Conversation)
		if err != nil {
			return res, err
		}
		if !agent {
			return res, pbsync.Forbidden("not an agent of this workspace")
		}
		if a.Status != "open" && a.Status != "closed" {
			return res, pbsync.BadRequest("status must be open or closed")
		}
		conv.Set("status", a.Status)
		if err := c.App.Save(conv); err != nil {
			return res, err
		}
		return StatusResult{conv.Id, a.Status}, nil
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

	pbsync.Method(eng, "roles.grant", func(c *pbsync.MethodCtx, a RoleArgs) (res GrantResult, err error) {
		if err := adminOf(c, a.Scope); err != nil {
			return res, err
		}
		if a.User == "" || a.Role == "" {
			return res, pbsync.BadRequest("user and role are required")
		}
		p := dbx.Params{"user": a.User, "role": a.Role, "scope": a.Scope}
		if r, _ := c.App.FindFirstRecordByFilter("roles", roleFilter, p); r != nil {
			return GrantResult{ID: r.Id}, nil
		}
		col, err := c.App.FindCachedCollectionByNameOrId("roles")
		if err != nil {
			return res, err
		}
		r := core.NewRecord(col)
		r.Load(p)
		if err := c.App.Save(r); err != nil {
			return res, err
		}
		return GrantResult{ID: r.Id, Created: true}, nil
	})

	pbsync.Method(eng, "roles.revoke", func(c *pbsync.MethodCtx, a RoleArgs) (res RevokeResult, err error) {
		if err := adminOf(c, a.Scope); err != nil {
			return res, err
		}
		rs, err := c.App.FindAllRecords("roles", dbx.HashExp{"user": a.User, "role": a.Role, "scope": a.Scope})
		if err != nil {
			return res, err
		}
		for _, r := range rs {
			if err := c.App.Delete(r); err != nil {
				return res, err
			}
		}
		return RevokeResult{len(rs)}, nil
	})
}
