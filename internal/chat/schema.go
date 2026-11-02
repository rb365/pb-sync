package chat

import (
	"fmt"
	"time"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"
)

const (
	timeLayout = "2006-01-02T15:04:05.000Z"

	channelsCollection = "channels"
	messagesCollection = "messages"

	// Local admin created so PocketBase does not try to open the installer.
	// The DDP API does not use this account. See docs/GAPS.md.
	bootstrapEmail    = "desk@example.com"
	bootstrapPassword = "citydesk-local"
)

func ensureSchema(app core.App) error {
	if _, err := app.FindCollectionByNameOrId(channelsCollection); err != nil {
		channels := core.NewBaseCollection(channelsCollection)
		channels.Fields.Add(&core.TextField{
			Name:     "name",
			Required: true,
			Min:      1,
			Max:      80,
		})
		channels.Fields.Add(&core.DateField{
			Name:     "created",
			Required: true,
		})
		channels.AddIndex("idx_channels_name", false, "name", "")
		if err := app.Save(channels); err != nil {
			return fmt.Errorf("create channels: %w", err)
		}
	}

	if _, err := app.FindCollectionByNameOrId(messagesCollection); err != nil {
		channels, err := app.FindCollectionByNameOrId(channelsCollection)
		if err != nil {
			return err
		}
		messages := core.NewBaseCollection(messagesCollection)
		messages.Fields.Add(&core.RelationField{
			Name:          "channel",
			Required:      true,
			CollectionId:  channels.Id,
			CascadeDelete: true,
			MaxSelect:     1,
		})
		messages.Fields.Add(&core.TextField{
			Name:     "author",
			Required: true,
			Min:      1,
			Max:      80,
		})
		messages.Fields.Add(&core.TextField{
			Name:     "body",
			Required: true,
			Min:      1,
			Max:      4000,
		})
		messages.Fields.Add(&core.DateField{
			Name:     "created",
			Required: true,
		})
		messages.AddIndex("idx_messages_channel_created", false, "channel, created", "")
		if err := app.Save(messages); err != nil {
			return fmt.Errorf("create messages: %w", err)
		}
	}
	return nil
}

func ensureSuperuser(app core.App) error {
	col, err := app.FindCollectionByNameOrId(core.CollectionNameSuperusers)
	if err != nil {
		return err
	}
	if _, err := app.FindAuthRecordByEmail(col, bootstrapEmail); err == nil {
		return nil
	}
	rec := core.NewRecord(col)
	rec.SetEmail(bootstrapEmail)
	rec.SetPassword(bootstrapPassword)
	rec.SetVerified(true)
	if err := app.Save(rec); err != nil {
		return fmt.Errorf("create superuser: %w", err)
	}
	return nil
}

func seedIfEmpty(app core.App) error {
	n, err := app.CountRecords(channelsCollection)
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}

	type note struct {
		author string
		body   string
	}
	desks := []struct {
		name  string
		notes []note
	}{
		{
			name: "City desk",
			notes: []note{
				{"Mara Voss", "Bridge closure on the 6th is confirmed. Photo desk has the barricade."},
				{"Ellis Cho", "Need a second source on the shelter count before we lead with it."},
				{"Priya Raman", "Holding the weather box. The river gauge is still climbing."},
			},
		},
		{
			name: "Copy desk",
			notes: []note{
				{"Priya Raman", "Cut \"unprecedented\" from the lede. We used it on Tuesday."},
				{"Jonah Adeyemi", "Headline is one word long. Give me a verb."},
			},
		},
		{
			name: "Night slot",
			notes: []note{
				{"Jonah Adeyemi", "Press is late. Hold the sports brief until the box scores land."},
				{"Mara Voss", "Night rewrite is on the fire story. Don't touch the print hed."},
			},
		},
	}

	channelsCol, err := app.FindCollectionByNameOrId(channelsCollection)
	if err != nil {
		return err
	}
	messagesCol, err := app.FindCollectionByNameOrId(messagesCollection)
	if err != nil {
		return err
	}

	when := time.Now().UTC().Add(-2 * time.Hour)
	return app.RunInTransaction(func(tx core.App) error {
		for _, desk := range desks {
			channel := core.NewRecord(channelsCol)
			channel.Set("name", desk.name)
			channel.Set("created", when)
			if err := tx.Save(channel); err != nil {
				return err
			}
			when = when.Add(time.Minute)
			for _, note := range desk.notes {
				msg := core.NewRecord(messagesCol)
				msg.Set("channel", channel.Id)
				msg.Set("author", note.author)
				msg.Set("body", note.body)
				msg.Set("created", when)
				if err := tx.Save(msg); err != nil {
					return err
				}
				when = when.Add(time.Minute)
			}
		}
		return nil
	})
}

func formatTime(dt types.DateTime) string {
	if dt.IsZero() {
		return ""
	}
	return dt.Time().UTC().Format(timeLayout)
}

func messageFields(rec *core.Record) map[string]any {
	return map[string]any{
		"channelId": rec.GetString("channel"),
		"author":    rec.GetString("author"),
		"body":      rec.GetString("body"),
		"created":   formatTime(rec.GetDateTime("created")),
	}
}

func channelFields(rec *core.Record) map[string]any {
	return map[string]any{
		"name":    rec.GetString("name"),
		"created": formatTime(rec.GetDateTime("created")),
	}
}
