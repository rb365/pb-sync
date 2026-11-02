package chat

import (
	"context"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pocketbase/pocketbase/core"
	"pocketddp/internal/ddp"
)

var idPattern = regexp.MustCompile(`^[a-z0-9]{15}$`)

func registerMethods(srv *ddp.Server) {
	srv.Method("sendMessage", sendMessage)
	srv.Method("createChannel", createChannel)
	srv.Method("editMessage", editMessage)
	srv.Method("removeMessage", removeMessage)
	srv.Method("seedMessages", seedMessages)
}

func sendMessage(ctx context.Context, app core.App, params []any) (any, error) {
	p, err := objectParam(params)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(asString(p["channelId"]))
	author := strings.TrimSpace(asString(p["author"]))
	body := strings.TrimSpace(asString(p["body"]))
	if channelID == "" || author == "" || body == "" {
		return nil, ddp.Fail("validation", "channelId, author, and body are required")
	}
	if utf8.RuneCountInString(author) > 80 || utf8.RuneCountInString(body) > 4000 {
		return nil, ddp.Fail("validation", "author or body is too long")
	}
	if _, err := app.FindRecordById(channelsCollection, channelID); err != nil {
		return nil, ddp.Fail("not-found", "channel not found")
	}
	col, err := app.FindCollectionByNameOrId(messagesCollection)
	if err != nil {
		return nil, err
	}
	rec := core.NewRecord(col)
	if id := strings.TrimSpace(asString(p["id"])); id != "" {
		if !idPattern.MatchString(id) {
			return nil, ddp.Fail("validation", "id must be 15 lowercase letters or digits")
		}
		if _, findErr := app.FindRecordById(messagesCollection, id); findErr == nil {
			return nil, ddp.Fail("duplicate", "a record with that id already exists")
		}
		rec.Id = id
	}
	rec.Set("channel", channelID)
	rec.Set("author", author)
	rec.Set("body", body)
	rec.Set("created", pickCreated(asString(p["created"])))
	if err := app.Save(rec); err != nil {
		return nil, ddp.Fail("save-failed", err.Error())
	}
	return messageResult(rec), nil
}

func createChannel(ctx context.Context, app core.App, params []any) (any, error) {
	p, err := objectParam(params)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(asString(p["name"]))
	if name == "" {
		return nil, ddp.Fail("validation", "name is required")
	}
	if utf8.RuneCountInString(name) > 80 {
		return nil, ddp.Fail("validation", "name is too long")
	}
	col, err := app.FindCollectionByNameOrId(channelsCollection)
	if err != nil {
		return nil, err
	}
	rec := core.NewRecord(col)
	if id := strings.TrimSpace(asString(p["id"])); id != "" {
		if !idPattern.MatchString(id) {
			return nil, ddp.Fail("validation", "id must be 15 lowercase letters or digits")
		}
		if _, findErr := app.FindRecordById(channelsCollection, id); findErr == nil {
			return nil, ddp.Fail("duplicate", "a record with that id already exists")
		}
		rec.Id = id
	}
	rec.Set("name", name)
	rec.Set("created", time.Now().UTC())
	if err := app.Save(rec); err != nil {
		return nil, ddp.Fail("save-failed", err.Error())
	}
	fields := channelFields(rec)
	fields["id"] = rec.Id
	return fields, nil
}

func editMessage(ctx context.Context, app core.App, params []any) (any, error) {
	p, err := objectParam(params)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(asString(p["id"]))
	body := strings.TrimSpace(asString(p["body"]))
	if id == "" || body == "" {
		return nil, ddp.Fail("validation", "id and body are required")
	}
	if utf8.RuneCountInString(body) > 4000 {
		return nil, ddp.Fail("validation", "body is too long")
	}
	rec, err := app.FindRecordById(messagesCollection, id)
	if err != nil {
		return nil, ddp.Fail("not-found", "message not found")
	}
	rec.Set("body", body)
	if err := app.Save(rec); err != nil {
		return nil, ddp.Fail("save-failed", err.Error())
	}
	return messageResult(rec), nil
}

func removeMessage(ctx context.Context, app core.App, params []any) (any, error) {
	p, err := objectParam(params)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(asString(p["id"]))
	if id == "" {
		return nil, ddp.Fail("validation", "id is required")
	}
	rec, err := app.FindRecordById(messagesCollection, id)
	if err != nil {
		return nil, ddp.Fail("not-found", "message not found")
	}
	if err := app.Delete(rec); err != nil {
		return nil, ddp.Fail("save-failed", err.Error())
	}
	return id, nil
}

func seedMessages(ctx context.Context, app core.App, params []any) (any, error) {
	if os.Getenv("DDP_SEED") != "1" {
		return nil, ddp.Fail("forbidden", "seedMessages is only available when DDP_SEED=1")
	}
	p, err := objectParam(params)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(asString(p["channelId"]))
	n, ok := asInt(p["count"])
	if channelID == "" || !ok || n <= 0 || n > 20000 {
		return nil, ddp.Fail("validation", "channelId and count (1-20000) are required")
	}
	if _, err := app.FindRecordById(channelsCollection, channelID); err != nil {
		return nil, ddp.Fail("not-found", "channel not found")
	}
	prefix := strings.TrimSpace(asString(p["prefix"]))
	if prefix == "" {
		prefix = "fixture"
	}
	col, err := app.FindCollectionByNameOrId(messagesCollection)
	if err != nil {
		return nil, err
	}
	base := time.Now().UTC()
	err = app.RunInTransaction(func(tx core.App) error {
		for i := 0; i < n; i++ {
			rec := core.NewRecord(col)
			rec.Set("channel", channelID)
			rec.Set("author", "wire")
			rec.Set("body", prefix+" "+itoa(i))
			rec.Set("created", base.Add(time.Duration(i)*time.Millisecond))
			if err := tx.Save(rec); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, ddp.Fail("save-failed", err.Error())
	}
	return map[string]any{"inserted": n}, nil
}

func messageResult(rec *core.Record) map[string]any {
	fields := messageFields(rec)
	fields["id"] = rec.Id
	return fields
}

func pickCreated(raw string) time.Time {
	now := time.Now().UTC()
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return now
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		t, err = time.Parse(timeLayout, raw)
	}
	if err != nil {
		return now
	}
	t = t.UTC()
	if t.Before(now.Add(-2*time.Minute)) || t.After(now.Add(2*time.Minute)) {
		return now
	}
	return t
}

func objectParam(params []any) (map[string]any, error) {
	if len(params) == 0 || params[0] == nil {
		return map[string]any{}, nil
	}
	obj, ok := params[0].(map[string]any)
	if !ok {
		return nil, ddp.Fail("validation", "expected one object argument")
	}
	return obj, nil
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	default:
		return 0, false
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
