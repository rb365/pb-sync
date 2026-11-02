package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
)

func TestChatLiveDDP(t *testing.T) {
	base, app := startApp(t)
	a := dialDDP(t, base)
	b := dialDDP(t, base)
	a.connect()
	b.connect()

	a.send(map[string]any{"msg": "method", "id": "c1", "method": "createChannel", "params": []any{map[string]any{"name": "Wire test"}}})
	created := a.until(t, func(m map[string]any) bool { return m["msg"] == "updated" && updatedHas(m, "c1") })
	var channelID string
	sawResult := false
	for _, m := range created {
		if m["msg"] == "result" && m["id"] == "c1" {
			sawResult = true
			result, _ := m["result"].(map[string]any)
			channelID, _ = result["id"].(string)
			if m["error"] != nil || channelID == "" {
				t.Fatalf("createChannel result %#v", m)
			}
		}
	}
	if !sawResult || channelID == "" {
		t.Fatalf("createChannel batch %v", msgsOf(created))
	}

	subMessages := func(c *ddpClient, id string) {
		c.send(map[string]any{"msg": "sub", "id": id, "name": "messages", "params": []any{channelID, float64(50)}})
		c.until(t, func(m map[string]any) bool {
			return m["msg"] == "ready" && readyHas(m, id)
		})
	}
	subMessages(a, "ma")
	subMessages(b, "mb")

	body := "Hold the hed."
	a.send(map[string]any{"msg": "method", "id": "m1", "method": "sendMessage", "params": []any{map[string]any{
		"channelId": channelID,
		"author":    "Ada",
		"body":      body,
	}}})
	aBatch := a.until(t, func(m map[string]any) bool { return m["msg"] == "updated" && updatedHas(m, "m1") })
	if !orderIs(aBatch, "added", "result", "updated") {
		t.Fatalf("sender order %v", msgsOf(aBatch))
	}
	var messageID string
	for _, m := range aBatch {
		if m["msg"] == "added" {
			messageID, _ = m["id"].(string)
			fields, _ := m["fields"].(map[string]any)
			if fields["body"] != body || fields["author"] != "Ada" || fields["channelId"] != channelID {
				t.Fatalf("added fields %#v", fields)
			}
		}
		if m["msg"] == "result" {
			res, _ := m["result"].(map[string]any)
			if res["body"] != body {
				t.Fatalf("result %#v", res)
			}
		}
	}
	if messageID == "" {
		t.Fatal("missing added id")
	}
	b.until(t, func(m map[string]any) bool { return m["msg"] == "added" && m["id"] == messageID })

	rec, err := app.FindRecordById(messagesCollection, messageID)
	if err != nil {
		t.Fatal(err)
	}
	rec.Set("body", "Hold the hed — rewritten.")
	if err := app.Save(rec); err != nil {
		t.Fatal(err)
	}
	changed := b.until(t, func(m map[string]any) bool { return m["msg"] == "changed" && m["id"] == messageID })
	fields, _ := changed[len(changed)-1]["fields"].(map[string]any)
	if fields["body"] != "Hold the hed — rewritten." {
		t.Fatalf("changed %#v", changed[len(changed)-1])
	}
	if _, ok := fields["author"]; ok {
		t.Fatalf("unchanged author should not be in the diff: %#v", fields)
	}

	b.conn.CloseNow()
	a.send(map[string]any{"msg": "method", "id": "m2", "method": "sendMessage", "params": []any{map[string]any{
		"channelId": channelID,
		"author":    "Ada",
		"body":      "Second take, after the drop.",
	}}})
	second := a.until(t, func(m map[string]any) bool { return m["msg"] == "updated" && updatedHas(m, "m2") })
	var secondID string
	for _, m := range second {
		if m["msg"] == "added" {
			secondID, _ = m["id"].(string)
		}
	}
	if secondID == "" {
		t.Fatalf("missed second added: %v", msgsOf(second))
	}

	b2 := dialDDP(t, base)
	b2.connect()
	b2.send(map[string]any{"msg": "sub", "id": "mb2", "name": "messages", "params": []any{channelID, float64(50)}})
	back := b2.until(t, func(m map[string]any) bool { return m["msg"] == "ready" && readyHas(m, "mb2") })
	seen := map[string]bool{}
	for _, m := range back {
		if m["msg"] == "added" {
			seen[m["id"].(string)] = true
		}
	}
	if !seen[messageID] || !seen[secondID] {
		t.Fatalf("reconnect missing docs first=%v second=%v seen=%v", messageID, secondID, seen)
	}

	a.send(map[string]any{"msg": "method", "id": "m3", "method": "removeMessage", "params": []any{map[string]any{"id": secondID}}})
	_ = a.until(t, func(m map[string]any) bool { return m["msg"] == "removed" && m["id"] == secondID })
	b2.until(t, func(m map[string]any) bool { return m["msg"] == "removed" && m["id"] == secondID })

	page, err := http.Get(base + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer page.Body.Close()
	html, _ := io.ReadAll(page.Body)
	if page.StatusCode != http.StatusOK || !strings.Contains(string(html), "The City Desk") {
		t.Fatalf("desk ui status %d body %s", page.StatusCode, html)
	}
	health, err := http.Get(base + "/api/health")
	if err != nil {
		t.Fatal(err)
	}
	health.Body.Close()
	if health.StatusCode != http.StatusOK {
		t.Fatalf("health behind the ui route: %d", health.StatusCode)
	}
}

type ddpClient struct {
	t    *testing.T
	conn *websocket.Conn
	in   chan map[string]any
}

func dialDDP(t *testing.T, base string) *ddpClient {
	t.Helper()
	url := "ws" + strings.TrimPrefix(base, "http") + "/websocket"
	conn, _, err := websocket.Dial(context.Background(), url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c := &ddpClient{t: t, conn: conn, in: make(chan map[string]any, 512)}
	t.Cleanup(func() { c.conn.CloseNow() })
	go func() {
		for {
			_, data, err := c.conn.Read(context.Background())
			if err != nil {
				close(c.in)
				return
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			if msg["msg"] == "ping" {
				pong := map[string]any{"msg": "pong"}
				if id, ok := msg["id"]; ok && id != nil {
					pong["id"] = id
				}
				raw, _ := json.Marshal(pong)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = c.conn.Write(ctx, websocket.MessageText, raw)
				cancel()
				continue
			}
			c.in <- msg
		}
	}()
	return c
}

func (c *ddpClient) connect() {
	c.t.Helper()
	c.send(map[string]any{"msg": "connect", "version": "1", "support": []string{"1", "pre2", "pre1"}})
	msg := c.next(5 * time.Second)
	if msg["msg"] != "connected" {
		c.t.Fatalf("connect %#v", msg)
	}
}

func (c *ddpClient) send(v any) {
	c.t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, raw); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *ddpClient) next(timeout time.Duration) map[string]any {
	c.t.Helper()
	select {
	case msg, ok := <-c.in:
		if !ok {
			c.t.Fatal("socket closed")
		}
		return msg
	case <-time.After(timeout):
		c.t.Fatal("timeout waiting for ddp")
		return nil
	}
}

func (c *ddpClient) until(t *testing.T, pred func(map[string]any) bool) []map[string]any {
	t.Helper()
	var got []map[string]any
	deadline := time.After(8 * time.Second)
	for {
		select {
		case msg, ok := <-c.in:
			if !ok {
				t.Fatalf("socket closed, have %v", msgsOf(got))
			}
			got = append(got, msg)
			if pred(msg) {
				return got
			}
		case <-deadline:
			t.Fatalf("timeout, have %v", msgsOf(got))
		}
	}
}

func startApp(t *testing.T) (string, core.App) {
	t.Helper()
	dir := t.TempDir()
	app := pocketbase.NewWithConfig(pocketbase.Config{
		DefaultDataDir:  dir,
		HideStartBanner: true,
	})
	Register(app)
	if err := app.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	go func() {
		err := apis.Serve(app, apis.ServeConfig{
			HttpAddr:        addr,
			ShowStartBanner: false,
		})
		if err != nil {
			t.Logf("serve ended: %v", err)
		}
	}()
	base := "http://" + addr
	waitHealth(t, base)
	t.Cleanup(func() {
		ev := new(core.TerminateEvent)
		ev.App = app
		_ = app.OnTerminate().Trigger(ev, func(e *core.TerminateEvent) error { return nil })
	})
	return base, app
}

func waitHealth(t *testing.T, base string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		resp, err := http.Get(base + "/api/health")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			last = fmt.Errorf("status %d %s", resp.StatusCode, body)
		} else {
			last = err
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("health: %v", last)
}

func readyHas(m map[string]any, id string) bool {
	subs, _ := m["subs"].([]any)
	for _, s := range subs {
		if s == id {
			return true
		}
	}
	return false
}

func updatedHas(m map[string]any, id string) bool {
	methods, _ := m["methods"].([]any)
	for _, s := range methods {
		if s == id {
			return true
		}
	}
	return false
}

func (c *ddpClient) sawUpdated(id string, batch []map[string]any) bool {
	for _, m := range batch {
		if m["msg"] == "updated" && updatedHas(m, id) {
			return true
		}
	}
	return false
}

func orderIs(batch []map[string]any, want ...string) bool {
	got := msgsOf(batch)
	at := 0
	for _, msg := range got {
		if at < len(want) && msg == want[at] {
			at++
		}
	}
	return at == len(want)
}

func msgsOf(batch []map[string]any) []string {
	out := make([]string, 0, len(batch))
	for _, m := range batch {
		s, _ := m["msg"].(string)
		out = append(out, s)
	}
	return out
}
