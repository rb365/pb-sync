package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/vassili/instant-pb/internal/perm"
	"github.com/vassili/instant-pb/internal/store"
)

const appID = "99999999-9999-4999-8999-999999999999"

func newHub(t *testing.T) (*Hub, *httptest.Server) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "instant.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	h := New(st, perm.AllowAll{})
	mux := http.NewServeMux()
	mux.HandleFunc("/runtime/session", h.Session)
	mux.HandleFunc("/_instant/health", h.Health)
	mux.HandleFunc("/runtime/auth/sign_in_guest", h.SignInGuest)
	mux.HandleFunc("/_instant/debug/gate", h.DebugGate)
	mux.HandleFunc("/_instant/debug/close", h.DebugClose)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return h, srv
}

type wsClient struct {
	conn   *websocket.Conn
	msgs   chan map[string]any
	closed chan struct{}
}

func dial(t *testing.T, httpURL string) *wsClient {
	t.Helper()
	u := "ws" + strings.TrimPrefix(httpURL, "http") + "/runtime/session?app_id=" + appID
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &wsClient{conn: conn, msgs: make(chan map[string]any, 64), closed: make(chan struct{})}
	go func() {
		defer close(c.closed)
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			var m map[string]any
			if err := json.Unmarshal(data, &m); err != nil {
				continue
			}
			c.msgs <- m
		}
	}()
	t.Cleanup(func() { c.conn.Close(websocket.StatusNormalClosure, "test") })
	return c
}

func (c *wsClient) send(t *testing.T, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatal(err)
	}
}

func (c *wsClient) wait(t *testing.T, pred func(map[string]any) bool) map[string]any {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case m := <-c.msgs:
			if pred(m) {
				return m
			}
		case <-c.closed:
			t.Fatal("socket closed while waiting")
		case <-timer.C:
			t.Fatal("timed out waiting for a websocket message")
		}
	}
}

func (c *wsClient) init(t *testing.T) string {
	t.Helper()
	c.send(t, map[string]any{"op": "init", "app-id": appID, "client-event-id": "init-1"})
	m := c.wait(t, func(m map[string]any) bool { return m["op"] == "init-ok" })
	sid, _ := m["session-id"].(string)
	if sid == "" {
		t.Fatal("missing session-id")
	}
	attrs, ok := m["attrs"].([]any)
	if !ok {
		t.Fatalf("attrs is not an array: %#v", m["attrs"])
	}
	_ = attrs
	return sid
}

func TestLiveQueryAndReconnect(t *testing.T) {
	t.Setenv("INSTANT_PB_DEBUG", "1")
	_, srv := newHub(t)
	a := dial(t, srv.URL)
	b := dial(t, srv.URL)
	a.init(t)
	bSid := b.init(t)

	q := map[string]any{"notes": map[string]any{}}
	a.send(t, map[string]any{"op": "add-query", "q": q, "client-event-id": "qa"})
	b.send(t, map[string]any{"op": "add-query", "q": q, "client-event-id": "qb"})
	a.wait(t, func(m map[string]any) bool { return m["op"] == "add-query-ok" })
	b.wait(t, func(m map[string]any) bool { return m["op"] == "add-query-ok" })

	const (
		noteID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaa01"
		bodyID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaa02"
		e1     = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbb01"
		e2     = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbb02"
		e3     = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbb03"
	)
	a.send(t, map[string]any{
		"op":              "transact",
		"client-event-id": "tx1",
		"tx-steps": []any{
			[]any{"add-attr", map[string]any{
				"id": noteID, "value-type": "blob", "cardinality": "one",
				"forward-identity": []any{"cccccccc-cccc-4ccc-8ccc-cccccccccc01", "notes", "id"},
				"unique?":          true,
			}},
			[]any{"add-attr", map[string]any{
				"id": bodyID, "value-type": "blob", "cardinality": "one",
				"forward-identity":  []any{"cccccccc-cccc-4ccc-8ccc-cccccccccc02", "notes", "body"},
				"checked-data-type": "string",
			}},
			[]any{"add-triple", e1, noteID, e1},
			[]any{"add-triple", e1, bodyID, "hello-live"},
		},
	})
	a.wait(t, func(m map[string]any) bool { return m["op"] == "transact-ok" && m["client-event-id"] == "tx1" })
	b.wait(t, func(m map[string]any) bool {
		return m["op"] == "refresh-ok" && strings.Contains(mustString(m), "hello-live")
	})

	a.send(t, map[string]any{
		"op": "transact", "client-event-id": "tx2",
		"tx-steps": []any{
			[]any{"add-triple", e2, noteID, e2},
			[]any{"add-triple", e2, bodyID, "second"},
		},
	})
	b.wait(t, func(m map[string]any) bool {
		return m["op"] == "refresh-ok" && strings.Contains(mustString(m), "second")
	})

	postJSON(t, srv.URL+"/_instant/debug/close", map[string]any{"session-id": bSid})
	select {
	case <-b.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("debug close did not drop the socket")
	}

	a.send(t, map[string]any{
		"op": "transact", "client-event-id": "tx3",
		"tx-steps": []any{
			[]any{"add-triple", e3, noteID, e3},
			[]any{"add-triple", e3, bodyID, "missed-note"},
		},
	})
	a.wait(t, func(m map[string]any) bool { return m["op"] == "transact-ok" && m["client-event-id"] == "tx3" })

	b2 := dial(t, srv.URL)
	b2.init(t)
	b2.send(t, map[string]any{"op": "add-query", "q": q, "client-event-id": "qb2"})
	b2.wait(t, func(m map[string]any) bool {
		return m["op"] == "add-query-ok" && strings.Contains(mustString(m), "missed-note")
	})
}

func TestGateRejectsNewSockets(t *testing.T) {
	t.Setenv("INSTANT_PB_DEBUG", "1")
	_, srv := newHub(t)
	a := dial(t, srv.URL)
	a.init(t)
	postJSON(t, srv.URL+"/_instant/debug/gate", map[string]any{"app-id": appID, "accept": false})

	u := "ws" + strings.TrimPrefix(srv.URL, "http") + "/runtime/session?app_id=" + appID
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "test")
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m["op"] != "gated" {
		t.Fatalf("gated op = %#v", m)
	}

	a.send(t, map[string]any{"op": "transact", "client-event-id": "empty", "tx-steps": []any{}})
	a.wait(t, func(m map[string]any) bool {
		return m["op"] == "transact-ok" && m["client-event-id"] == "empty"
	})
}

func TestGuestAndBadToken(t *testing.T) {
	_, srv := newHub(t)
	res := postJSON(t, srv.URL+"/runtime/auth/sign_in_guest", map[string]any{"app-id": appID})
	var body map[string]any
	if err := json.Unmarshal(res, &body); err != nil {
		t.Fatal(err)
	}
	user, _ := body["user"].(map[string]any)
	token, _ := user["refresh_token"].(string)
	if token == "" || user["isGuest"] != true {
		t.Fatalf("guest = %#v", body)
	}

	c := dial(t, srv.URL)
	c.send(t, map[string]any{"op": "init", "app-id": appID, "refresh-token": "not-a-token", "client-event-id": "bad"})
	m := c.wait(t, func(m map[string]any) bool { return m["op"] == "error" })
	if m["type"] != "record-not-found" {
		t.Fatalf("error = %#v", m)
	}
	hint, _ := m["hint"].(map[string]any)
	if hint["record-type"] != "app-user" {
		t.Fatalf("hint = %#v", hint)
	}
}

func postJSON(t *testing.T, url string, body any) []byte {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := new(bytes.Buffer)
	_, _ = out.ReadFrom(resp.Body)
	if resp.StatusCode >= 300 {
		t.Fatalf("POST %s -> %d %s", url, resp.StatusCode, out.String())
	}
	return out.Bytes()
}

func mustString(m map[string]any) string {
	b, _ := json.Marshal(m)
	return string(b)
}
