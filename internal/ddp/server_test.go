package ddp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/pocketbase/pocketbase/core"
)

type wsClient struct {
	t    *testing.T
	conn *websocket.Conn
	in   chan map[string]any
}

func dial(t *testing.T, httpURL string) *wsClient {
	t.Helper()
	url := "ws" + strings.TrimPrefix(httpURL, "http") + "/websocket"
	conn, _, err := websocket.Dial(context.Background(), url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c := &wsClient{t: t, conn: conn, in: make(chan map[string]any, 256)}
	go c.read()
	t.Cleanup(func() { c.conn.CloseNow() })
	return c
}

func (c *wsClient) read() {
	for {
		_, data, err := c.conn.Read(context.Background())
		if err != nil {
			close(c.in)
			return
		}
		var msg map[string]any
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}
		if msg["msg"] == "ping" {
			pong := map[string]any{"msg": "pong"}
			if id, ok := msg["id"]; ok && id != nil {
				pong["id"] = id
			}
			_ = c.send(pong)
			continue
		}
		c.in <- msg
	}
}

func (c *wsClient) send(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.conn.Write(ctx, websocket.MessageText, raw)
}

func (c *wsClient) mustSend(v any) {
	c.t.Helper()
	if err := c.send(v); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *wsClient) next(timeout time.Duration) map[string]any {
	c.t.Helper()
	select {
	case msg, ok := <-c.in:
		if !ok {
			c.t.Fatal("connection closed")
		}
		return msg
	case <-time.After(timeout):
		c.t.Fatal("timed out waiting for ddp message")
		return nil
	}
}

func (c *wsClient) connect() {
	c.t.Helper()
	c.mustSend(map[string]any{
		"msg":     "connect",
		"version": "1",
		"support": []string{"1", "pre2", "pre1"},
	})
	msg := c.next(3 * time.Second)
	if msg["msg"] != "connected" || msg["session"] == "" {
		c.t.Fatalf("connected: %#v", msg)
	}
}

func start(t *testing.T, s *Server) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(s.Handle))
	t.Cleanup(ts.Close)
	return ts
}

func TestConnectPingAndVersion(t *testing.T) {
	ts := start(t, NewServer(nil))

	c := dial(t, ts.URL)
	c.mustSend(map[string]any{"msg": "ping", "id": "early"})
	msg := c.next(3 * time.Second)
	if msg["msg"] != "error" {
		t.Fatalf("first message must be connect, got %#v", msg)
	}

	c = dial(t, ts.URL)
	c.mustSend(map[string]any{"msg": "connect", "version": "pre2", "support": []string{"1", "pre2"}})
	msg = c.next(3 * time.Second)
	if msg["msg"] != "failed" || msg["version"] != "1" {
		t.Fatalf("failed negotiation: %#v", msg)
	}

	c = dial(t, ts.URL)
	c.connect()
	c.mustSend(map[string]any{"msg": "ping", "id": "abc"})
	msg = c.next(3 * time.Second)
	if msg["msg"] != "pong" || msg["id"] != "abc" {
		t.Fatalf("pong: %#v", msg)
	}
	c.mustSend(map[string]any{"msg": "ping"})
	msg = c.next(3 * time.Second)
	if msg["msg"] != "pong" {
		t.Fatalf("pong without id: %#v", msg)
	}
	if _, ok := msg["id"]; ok {
		t.Fatalf("id should be omitted, got %#v", msg)
	}
}

func TestSubReadyAndUnknown(t *testing.T) {
	s := NewServer(nil)
	s.Publication(Publication{
		Name: "nums",
		Open: func(app core.App, params []any) (any, View, error) {
			return nil, View{Docs: Snapshot{"nums": {"a": {"n": "1"}}}}, nil
		},
	})
	ts := start(t, s)
	c := dial(t, ts.URL)
	c.connect()

	c.mustSend(map[string]any{"msg": "sub", "id": "s1", "name": "missing"})
	msg := c.next(3 * time.Second)
	if msg["msg"] != "nosub" || msg["id"] != "s1" {
		t.Fatalf("nosub: %#v", msg)
	}
	errObj, _ := msg["error"].(map[string]any)
	if errObj["error"] != "sub-not-found" || errObj["errorType"] != "Meteor.Error" {
		t.Fatalf("error object: %#v", errObj)
	}

	c.mustSend(map[string]any{"msg": "sub", "id": "s2", "name": "nums"})
	msg = c.next(3 * time.Second)
	if msg["msg"] != "added" || msg["collection"] != "nums" || msg["id"] != "a" {
		t.Fatalf("added: %#v", msg)
	}
	msg = c.next(3 * time.Second)
	subs, _ := msg["subs"].([]any)
	if msg["msg"] != "ready" || len(subs) != 1 || subs[0] != "s2" {
		t.Fatalf("ready: %#v", msg)
	}

	c.mustSend(map[string]any{"msg": "unsub", "id": "s2"})
	var sawRemoved, sawNosub bool
	for i := 0; i < 2; i++ {
		msg = c.next(3 * time.Second)
		switch msg["msg"] {
		case "removed":
			sawRemoved = msg["id"] == "a"
		case "nosub":
			sawNosub = msg["id"] == "s2"
			if _, ok := msg["error"]; ok {
				t.Fatalf("clean unsub should not include error: %#v", msg)
			}
		default:
			t.Fatalf("unexpected %#v", msg)
		}
	}
	if !sawRemoved || !sawNosub {
		t.Fatalf("removed=%v nosub=%v", sawRemoved, sawNosub)
	}

	c.mustSend(map[string]any{"msg": "unsub", "id": "nope"})
	msg = c.next(3 * time.Second)
	if msg["msg"] != "nosub" || msg["id"] != "nope" {
		t.Fatalf("unknown unsub: %#v", msg)
	}
}

func TestMergeboxOverlap(t *testing.T) {
	s := NewServer(nil)
	s.Publication(Publication{
		Name: "part",
		Open: func(app core.App, params []any) (any, View, error) {
			doc := map[string]any{}
			if len(params) > 0 {
				if fields, ok := params[0].(map[string]any); ok {
					doc = fields
				}
			}
			return nil, View{Docs: Snapshot{"things": {"x": doc}}}, nil
		},
	})
	ts := start(t, s)
	c := dial(t, ts.URL)
	c.connect()
	c.mustSend(map[string]any{"msg": "sub", "id": "a", "name": "part", "params": []any{map[string]any{"foo": "1"}}})
	added := c.next(3 * time.Second)
	fields, _ := added["fields"].(map[string]any)
	if added["msg"] != "added" || fields["foo"] != "1" {
		t.Fatalf("added %#v", added)
	}
	if c.next(3 * time.Second)["msg"] != "ready" {
		t.Fatal("ready")
	}
	c.mustSend(map[string]any{"msg": "sub", "id": "b", "name": "part", "params": []any{map[string]any{"bar": "2"}}})
	changed := c.next(3 * time.Second)
	ch, _ := changed["fields"].(map[string]any)
	if changed["msg"] != "changed" || changed["id"] != "x" || ch["bar"] != "2" {
		t.Fatalf("union changed %#v", changed)
	}
	if _, ok := ch["foo"]; ok {
		t.Fatalf("unchanged field leaked into changed: %#v", ch)
	}
	_ = c.next(3 * time.Second) // ready

	c.mustSend(map[string]any{"msg": "unsub", "id": "a"})
	msg := c.next(3 * time.Second)
	if msg["msg"] != "changed" {
		t.Fatalf("expected cleared foo, got %#v", msg)
	}
	cleared, _ := msg["cleared"].([]any)
	if len(cleared) != 1 || cleared[0] != "foo" {
		t.Fatalf("cleared %#v", msg["cleared"])
	}
	_ = c.next(3 * time.Second) // nosub
	c.mustSend(map[string]any{"msg": "unsub", "id": "b"})
	msg = c.next(3 * time.Second)
	if msg["msg"] != "removed" || msg["id"] != "x" {
		t.Fatalf("removed %#v", msg)
	}
}

func TestOrderedPublication(t *testing.T) {
	s := NewServer(nil)
	s.Publication(Publication{
		Name: "rooms",
		Open: func(app core.App, params []any) (any, View, error) {
			return nil, View{
				Docs: Snapshot{"rooms": {
					"a": {"name": "alpha"},
					"b": {"name": "beta"},
				}},
				Order: map[string][]string{"rooms": {"a", "b"}},
			}, nil
		},
	})
	ts := start(t, s)
	c := dial(t, ts.URL)
	c.connect()
	c.mustSend(map[string]any{"msg": "sub", "id": "r", "name": "rooms"})
	first := c.next(3 * time.Second)
	second := c.next(3 * time.Second)
	if first["msg"] != "addedBefore" || first["id"] != "a" || first["before"] != nil {
		t.Fatalf("first %#v", first)
	}
	if second["msg"] != "addedBefore" || second["id"] != "b" {
		t.Fatalf("second %#v", second)
	}
	if c.next(3 * time.Second)["msg"] != "ready" {
		t.Fatal("ready")
	}
	c.mustSend(map[string]any{"msg": "unsub", "id": "r"})
	var removed int
	for removed < 2 {
		msg := c.next(3 * time.Second)
		if msg["msg"] == "removed" {
			removed++
			continue
		}
		if msg["msg"] == "nosub" {
			break
		}
		t.Fatalf("unexpected %#v", msg)
	}
	if removed != 2 {
		t.Fatalf("removed %d", removed)
	}
}

func TestMethodResultUpdatedOrder(t *testing.T) {
	s := NewServer(nil)
	type box struct{ n string }
	s.Publication(Publication{
		Name:        "counter",
		Collections: []string{"counter"},
		Open: func(app core.App, params []any) (any, View, error) {
			b := &box{n: "0"}
			return b, View{Docs: Snapshot{"counter": {"only": {"n": b.n}}}}, nil
		},
		Apply: func(app core.App, state any, ev Event) (any, View, bool, error) {
			b := state.(*box)
			if ev.Collection != "counter" {
				return b, View{}, false, nil
			}
			b.n = ev.Fields["n"].(string)
			return b, View{Docs: Snapshot{"counter": {"only": {"n": b.n}}}}, true, nil
		},
	})
	s.Method("bump", func(ctx context.Context, app core.App, params []any) (any, error) {
		s.Dispatch(Event{Action: "update", Collection: "counter", ID: "only", Fields: map[string]any{"n": "1"}})
		return "bumped", nil
	})
	s.Method("nope", func(ctx context.Context, app core.App, params []any) (any, error) {
		return nil, Fail("nope", "refused")
	})
	ts := start(t, s)
	c := dial(t, ts.URL)
	c.connect()
	c.mustSend(map[string]any{"msg": "sub", "id": "c", "name": "counter"})
	if c.next(3 * time.Second)["msg"] != "added" || c.next(3 * time.Second)["msg"] != "ready" {
		t.Fatal("initial sub")
	}

	c.mustSend(map[string]any{"msg": "method", "id": "m1", "method": "bump", "params": []any{}})
	var order []string
	for len(order) < 3 {
		msg := c.next(3 * time.Second)
		order = append(order, msg["msg"].(string))
		if msg["msg"] == "changed" {
			fields, _ := msg["fields"].(map[string]any)
			if fields["n"] != "1" {
				t.Fatalf("changed fields %#v", fields)
			}
		}
		if msg["msg"] == "result" && msg["result"] != "bumped" {
			t.Fatalf("result %#v", msg)
		}
		if msg["msg"] == "updated" {
			methods, _ := msg["methods"].([]any)
			if len(methods) != 1 || methods[0] != "m1" {
				t.Fatalf("updated %#v", msg)
			}
		}
	}
	if strings.Join(order, ",") != "changed,result,updated" {
		t.Fatalf("order %v", order)
	}

	c.mustSend(map[string]any{"msg": "method", "id": "m2", "method": "missing"})
	res := c.next(3 * time.Second)
	upd := c.next(3 * time.Second)
	if res["msg"] != "result" || upd["msg"] != "updated" {
		t.Fatalf("unknown method %v %v", res["msg"], upd["msg"])
	}
	if _, ok := res["error"].(map[string]any); !ok {
		t.Fatalf("missing error %#v", res)
	}

	c.mustSend(map[string]any{"msg": "method", "id": "m3", "method": "nope"})
	res = c.next(3 * time.Second)
	upd = c.next(3 * time.Second)
	if res["msg"] != "result" || upd["msg"] != "updated" {
		t.Fatalf("error method order %#v %#v", res, upd)
	}
	errObj := res["error"].(map[string]any)
	if errObj["error"] != "nope" {
		t.Fatalf("error %#v", errObj)
	}
}

func TestEJSONDateOnWire(t *testing.T) {
	when := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	s := NewServer(nil)
	s.Publication(Publication{
		Name: "clock",
		Open: func(app core.App, params []any) (any, View, error) {
			return nil, View{Docs: Snapshot{"clock": {"now": {"at": when}}}}, nil
		},
	})
	ts := start(t, s)
	c := dial(t, ts.URL)
	c.connect()
	c.mustSend(map[string]any{"msg": "sub", "id": "k", "name": "clock"})
	msg := c.next(3 * time.Second)
	fields, _ := msg["fields"].(map[string]any)
	at, _ := fields["at"].(map[string]any)
	if at["$date"] != float64(when.UnixMilli()) {
		t.Fatalf("date field %#v", fields["at"])
	}
}
