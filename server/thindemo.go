package main

// The demo's methods on the thin record API (--thin, sync/thin.go). The same
// checks, answers and errors as in demo.go, without PocketBase's records.

import (
	pbsync "pbsync/sync"
)

// thinMethods selects them (--thin).
var thinMethods bool

func registerThinMethods(eng *pbsync.Engine) {
	// conversation loads a conversation and reports whether the caller is an agent of its workspace.
	conversation := func(c *pbsync.MethodCtx, id string) (*pbsync.Row, bool, error) {
		conv, err := c.Get("conversations", id)
		if err != nil {
			return nil, false, err
		}
		if conv == nil {
			return nil, false, notFound("conversation")
		}
		return conv, c.HasRole(conv.Str("workspace"), "agent", "admin"), nil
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
		case !c.HasRole(conv.ID(), "customer"):
			return res, pbsync.Forbidden("no access to this conversation")
		case a.Internal:
			return res, pbsync.Forbidden("customers cannot write internal notes")
		}
		res.ID, err = c.Insert("messages", pbsync.Values{"conversation": conv.ID(), "author": c.User, "text": a.Text, "internal": a.Internal})
		return res, err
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
		if _, err := c.Update("conversations", conv.ID(), pbsync.Values{"status": a.Status}); err != nil {
			return res, err
		}
		return StatusResult{conv.ID(), a.Status}, nil
	})

	// adminOf checks role admin on the workspace of scope (a workspace or a conversation id).
	adminOf := func(c *pbsync.MethodCtx, scope string) error {
		conv, err := c.Get("conversations", scope)
		if err != nil {
			return err
		}
		ws := scope
		if conv != nil {
			ws = conv.Str("workspace")
		}
		if !c.HasRole(ws, "admin") {
			return pbsync.Forbidden("not an admin of this workspace")
		}
		return nil
	}

	pbsync.Method(eng, "roles.grant", func(c *pbsync.MethodCtx, a RoleArgs) (res GrantResult, err error) {
		if err := adminOf(c, a.Scope); err != nil {
			return res, err
		}
		if a.User == "" || a.Role == "" {
			return res, pbsync.BadRequest("user and role are required")
		}
		role := pbsync.Values{"user": a.User, "role": a.Role, "scope": a.Scope}
		if r, err := c.First("roles", role); r != nil || err != nil {
			if err != nil {
				return res, err
			}
			return GrantResult{ID: r.ID()}, nil
		}
		res.ID, err = c.Insert("roles", role)
		res.Created = err == nil
		return res, err
	})

	pbsync.Method(eng, "roles.revoke", func(c *pbsync.MethodCtx, a RoleArgs) (res RevokeResult, err error) {
		if err := adminOf(c, a.Scope); err != nil {
			return res, err
		}
		rs, err := c.All("roles", pbsync.Values{"user": a.User, "role": a.Role, "scope": a.Scope})
		if err != nil {
			return res, err
		}
		for _, r := range rs {
			if _, err := c.Delete("roles", r.ID()); err != nil {
				return res, err
			}
		}
		return RevokeResult{len(rs)}, nil
	})
}
