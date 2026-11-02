package chat

import (
	"github.com/pocketbase/pocketbase/core"
)

const (
	authorID = "filamentauthor1"
	lobbyID  = "filamentlobby01"
	syncID   = "filamentsync001"
	messageA = "filamentmsg00001"
	messageB = "filamentmsg00002"
	messageC = "filamentmsg00003"
)

// Bind creates the chat collections and a small seed the first time the
// process boots. Rules are public: this is a local demo, not a multi-tenant app.
func Bind(app core.App) {
	app.OnBootstrap().BindFunc(func(e *core.BootstrapEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		return ensure(e.App)
	})
}

func ensure(app core.App) error {
	authors, err := ensureCollection(app, "authors", func(col *core.Collection) {
		col.Fields.Add(&core.TextField{Name: "name", Required: true, Max: 80})
	})
	if err != nil {
		return err
	}
	channels, err := ensureCollection(app, "channels", func(col *core.Collection) {
		col.Fields.Add(
			&core.TextField{Name: "name", Required: true, Max: 80},
			&core.TextField{Name: "topic", Max: 240},
		)
	})
	if err != nil {
		return err
	}
	messages, err := ensureCollection(app, "messages", func(col *core.Collection) {
		col.Fields.Add(
			&core.TextField{Name: "body", Required: true, Max: 20000},
			&core.RelationField{Name: "channel", CollectionId: channels.Id, MaxSelect: 1, Required: true},
			&core.RelationField{Name: "author", CollectionId: authors.Id, MaxSelect: 1, Required: true},
			&core.DateField{Name: "created", Required: true},
		)
		col.AddIndex("idx_messages_channel_created", false, "channel, created", "")
	})
	if err != nil {
		return err
	}
	total, err := app.CountRecords("messages")
	if err != nil {
		return err
	}
	if total > 0 {
		return nil
	}
	return seed(app, authors, channels, messages)
}

func ensureCollection(app core.App, name string, setup func(*core.Collection)) (*core.Collection, error) {
	if existing, err := app.FindCollectionByNameOrId(name); err == nil {
		return existing, nil
	}
	col := baseCollection(name)
	setup(col)
	if err := app.Save(col); err != nil {
		return nil, err
	}
	return col, nil
}

func publicRule() *string {
	s := ""
	return &s
}

func baseCollection(name string) *core.Collection {
	col := core.NewBaseCollection(name)
	col.ListRule = publicRule()
	col.ViewRule = publicRule()
	col.CreateRule = publicRule()
	col.UpdateRule = publicRule()
	col.DeleteRule = publicRule()
	if id, ok := col.Fields.GetByName("id").(*core.TextField); ok {
		// PocketBase's default id is 15 lowercase characters. The chat client
		// sends crypto.randomUUID(), so accept 15–36 chars of [a-z0-9-].
		id.Min = 15
		id.Max = 36
		id.Pattern = `^[a-z0-9-]+$`
	}
	return col
}

func seed(app core.App, authors, channels, messages *core.Collection) error {
	ada := core.NewRecord(authors)
	ada.Id = authorID
	ada.Set("name", "Ada Filament")
	if err := app.Save(ada); err != nil {
		return err
	}

	lobby := core.NewRecord(channels)
	lobby.Id = lobbyID
	lobby.Set("name", "Lobby")
	lobby.Set("topic", "The room everyone starts in.")
	if err := app.Save(lobby); err != nil {
		return err
	}

	notes := core.NewRecord(channels)
	notes.Id = syncID
	notes.Set("name", "Sync notes")
	notes.Set("topic", "How a shape catches up after the server comes back.")
	if err := app.Save(notes); err != nil {
		return err
	}

	rows := []struct {
		id, channel, body, created string
	}{
		{messageA, lobbyID, "Filament is a pocket chat. Messages sync through an Electric shape, and sends go straight to PocketBase.", "2026-11-02 12:00:00.000Z"},
		{messageB, lobbyID, "Open a second tab. What you send here should show up there without a refresh.", "2026-11-02 12:00:02.000Z"},
		{messageC, syncID, "The read path is GET /v1/shape. Writes are ordinary POST /api/collections/messages/records calls.", "2026-11-02 12:00:04.000Z"},
	}
	for _, row := range rows {
		rec := core.NewRecord(messages)
		rec.Id = row.id
		rec.Set("body", row.body)
		rec.Set("channel", row.channel)
		rec.Set("author", authorID)
		rec.Set("created", row.created)
		if err := app.Save(rec); err != nil {
			return err
		}
	}
	return nil
}
