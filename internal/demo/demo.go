// Package demo seeds the chat schema for one well-known app id.
// Attr ids are stable so every browser tab shares the forward identities
// advertised in init-ok. The client then rewrites its own add-attr steps
// onto these ids instead of inventing a second schema.
package demo

import "github.com/vassili/instant-pb/internal/store"

const (
	AppID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"

	ChannelID = "c4444444-4444-4444-8444-000000000001"

	ChannelsID   = "c1111111-1111-4111-8111-000000000001"
	ChannelsName = "c1111111-1111-4111-8111-000000000002"

	ProfilesID   = "c2222222-2222-4222-8222-000000000001"
	ProfilesName = "c2222222-2222-4222-8222-000000000002"

	MessagesID        = "c3333333-3333-4333-8333-000000000001"
	MessagesBody      = "c3333333-3333-4333-8333-000000000002"
	MessagesCreatedAt = "c3333333-3333-4333-8333-000000000003"
	MessagesChannel   = "c3333333-3333-4333-8333-000000000010"
	MessagesAuthor    = "c3333333-3333-4333-8333-000000000011"
)

// Ensure creates the chat schema and the #general channel once.
func Ensure(s *store.Store) error {
	if err := s.EnsureApp(AppID); err != nil {
		return err
	}
	attrs, err := s.ClientAttrs(AppID)
	if err != nil {
		return err
	}
	if len(attrs) == 0 {
		if _, err := s.Transact(AppID, schemaSteps()); err != nil {
			return err
		}
	}
	ok, err := s.HasEntity(AppID, ChannelID)
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	_, err = s.Transact(AppID, []any{
		[]any{"add-triple", ChannelID, ChannelsID, ChannelID},
		[]any{"add-triple", ChannelID, ChannelsName, "general"},
	})
	return err
}

func schemaSteps() []any {
	return []any{
		[]any{"add-attr", blob(ChannelsID, "d1111111-1111-4111-8111-000000000001", "channels", "id", "", true, true)},
		[]any{"add-attr", blob(ChannelsName, "d1111111-1111-4111-8111-000000000002", "channels", "name", "string", true, true)},
		[]any{"add-attr", blob(ProfilesID, "d2222222-2222-4222-8222-000000000001", "profiles", "id", "", true, true)},
		[]any{"add-attr", blob(ProfilesName, "d2222222-2222-4222-8222-000000000002", "profiles", "name", "string", false, false)},
		[]any{"add-attr", blob(MessagesID, "d3333333-3333-4333-8333-000000000001", "messages", "id", "", true, true)},
		[]any{"add-attr", blob(MessagesBody, "d3333333-3333-4333-8333-000000000002", "messages", "body", "string", false, false)},
		[]any{"add-attr", blob(MessagesCreatedAt, "d3333333-3333-4333-8333-000000000003", "messages", "createdAt", "number", false, true)},
		[]any{"add-attr", ref(
			MessagesChannel,
			"d3333333-3333-4333-8333-000000000010", "messages", "channel",
			"d3333333-3333-4333-8333-000000000011", "channels", "messages",
			"one", false,
		)},
		[]any{"add-attr", ref(
			MessagesAuthor,
			"d3333333-3333-4333-8333-000000000012", "messages", "author",
			"d3333333-3333-4333-8333-000000000013", "profiles", "messages",
			"one", false,
		)},
		[]any{"add-triple", ChannelID, ChannelsID, ChannelID},
		[]any{"add-triple", ChannelID, ChannelsName, "general"},
	}
}

func blob(id, ident, etype, label, checked string, unique, indexed bool) map[string]any {
	m := map[string]any{
		"id":               id,
		"value-type":       "blob",
		"cardinality":      "one",
		"forward-identity": []any{ident, etype, label},
		"unique?":          unique,
		"index?":           indexed,
		"catalog":          "user",
	}
	if checked != "" {
		m["checked-data-type"] = checked
	}
	return m
}

func ref(id, fwdIdent, fwdEtype, fwdLabel, revIdent, revEtype, revLabel, card string, unique bool) map[string]any {
	return map[string]any{
		"id":               id,
		"value-type":       "ref",
		"cardinality":      card,
		"forward-identity": []any{fwdIdent, fwdEtype, fwdLabel},
		"reverse-identity": []any{revIdent, revEtype, revLabel},
		"unique?":          unique,
		"index?":           false,
		"catalog":          "user",
	}
}
