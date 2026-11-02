package syncer_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/pocketbase/pocketbase/core"
	_ "github.com/pocketbase/pocketbase/migrations"
	"zero-pocketbase/internal/chat"
	"zero-pocketbase/internal/store"
	"zero-pocketbase/internal/syncer"
)

func TestWebsocketPokeAndPush(t *testing.T) {
	app := core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir()})
	if err := app.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := app.RunAllMigrations(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.ResetBootstrapState() })
	reg := chat.Registry{}
	st := store.New(app, reg, reg)
	if err := st.Ensure(); err != nil {
		t.Fatal(err)
	}
	if err := chat.Seed(st); err != nil {
		t.Fatal(err)
	}
	hub := syncer.New(st)
	st.SetKick(hub.Kick)
	srv := httptest.NewServer(http.HandlerFunc(hub.ServeHTTP))
	t.Cleanup(srv.Close)

	initMsg := []any{"initConnection", map[string]any{
		"desiredQueriesPatch": []any{
			map[string]any{"op": "put", "hash": "h-channels", "name": "channel.list", "args": []any{}},
			map[string]any{"op": "put", "hash": "h-msgs", "name": "message.byChannel", "args": []any{map[string]any{"channelID": "general"}}},
		},
	}}
	raw, _ := json.Marshal(map[string]any{"initConnectionMessage": initMsg, "authToken": ""})
	token := base64.StdEncoding.EncodeToString(raw)
	// Match encodeURIComponent for the characters base64 actually uses.
	token = strings.NewReplacer("+", "%2B", "/", "%2F", "=", "%3D").Replace(token)
	u := "ws" + strings.TrimPrefix(srv.URL, "http") + "/sync/v53/connect?clientID=clientone&clientGroupID=groupone&baseCookie=&lmid=0&wsid=ws1&ts=1"
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{Subprotocols: []string{token}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(websocket.StatusNormalClosure, "") })

	poke := readPoke(t, ctx, conn)
	if poke.base != nil {
		t.Fatalf("first base cookie %#v", poke.base)
	}
	if !hasRow(poke.rows, "channel", "general") || !hasRow(poke.rows, "message", "seed00000000001") {
		t.Fatalf("initial poke missing seed rows: %#v", poke.rows)
	}
	if !hasHash(poke.got, "h-msgs") {
		t.Fatalf("got queries %#v", poke.got)
	}

	push, _ := json.Marshal([]any{"push", map[string]any{
		"clientGroupID": "groupone",
		"pushVersion":   1,
		"timestamp":     1,
		"requestID":     "r1",
		"mutations": []any{map[string]any{
			"type": "custom", "id": 1, "clientID": "clientone", "name": "message.send",
			"timestamp": 2,
			"args": []any{map[string]any{
				"id": "msg0000000000ab", "channelID": "general", "authorID": "ada",
				"body": "live", "createdAt": 1800000000000,
			}},
		}},
	}})
	if err := conn.Write(ctx, websocket.MessageText, push); err != nil {
		t.Fatal(err)
	}
	sawResponse := false
	sawRow := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && (!sawResponse || !sawRow) {
		readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
		typ, data, err := conn.Read(readCtx)
		cancelRead()
		if err != nil {
			t.Fatal(err)
		}
		if typ == websocket.MessageText {
			var tuple []json.RawMessage
			_ = json.Unmarshal(data, &tuple)
			var kind string
			_ = json.Unmarshal(tuple[0], &kind)
			if kind == "pushResponse" {
				sawResponse = true
			}
			if kind == "error" {
				t.Fatalf("server error %s", data)
			}
			continue
		}
		// A binary frame is the middle of a poke. Collect the whole poke.
		_ = data
		// We already consumed the chunk. Reassemble by reading pokeEnd after
		// this one chunk (the test pokes are small).
		rest := readRestOfPoke(t, ctx, conn, data)
		if hasRow(rest, "message", "msg0000000000ab") {
			sawRow = true
		}
	}
	if !sawResponse || !sawRow {
		t.Fatalf("response=%v row=%v", sawResponse, sawRow)
	}
}

type pokeView struct {
	base any
	rows []map[string]any
	got  []map[string]any
	lmid map[string]any
}

func readPoke(t *testing.T, ctx context.Context, conn *websocket.Conn) pokeView {
	t.Helper()
	var view pokeView
	var chunks []byte
	for {
		typ, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if typ == websocket.MessageBinary {
			if len(data) == 0 || data[0] != 0 {
				t.Fatalf("bad chunk %v", data)
			}
			chunks = append(chunks, data[1:]...)
			continue
		}
		var tuple []json.RawMessage
		if err := json.Unmarshal(data, &tuple); err != nil {
			t.Fatal(err)
		}
		var kind string
		_ = json.Unmarshal(tuple[0], &kind)
		switch kind {
		case "connected":
			continue
		case "pokeStart":
			var body map[string]any
			_ = json.Unmarshal(tuple[1], &body)
			view.base = body["baseCookie"]
		case "pokeEnd":
			fillPoke(t, &view, chunks)
			return view
		case "error":
			t.Fatalf("error frame %s", data)
		default:
			t.Fatalf("unexpected %s", kind)
		}
	}
}

func readRestOfPoke(t *testing.T, ctx context.Context, conn *websocket.Conn, first []byte) []map[string]any {
	t.Helper()
	chunks := append([]byte{}, first[1:]...)
	for {
		typ, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if typ == websocket.MessageBinary {
			chunks = append(chunks, data[1:]...)
			continue
		}
		var tuple []json.RawMessage
		_ = json.Unmarshal(data, &tuple)
		var kind string
		_ = json.Unmarshal(tuple[0], &kind)
		if kind == "pokeEnd" {
			var view pokeView
			fillPoke(t, &view, chunks)
			return view.rows
		}
		if kind == "pokeStart" {
			continue
		}
		if kind == "pushResponse" {
			// Caller may have already passed the response. Keep going.
			continue
		}
		if kind == "error" {
			t.Fatalf("error %s", data)
		}
	}
}

func fillPoke(t *testing.T, view *pokeView, chunks []byte) {
	t.Helper()
	if len(chunks) == 0 {
		return
	}
	var parts []map[string]any
	if err := json.Unmarshal(chunks, &parts); err != nil {
		t.Fatalf("poke json %s: %v", chunks, err)
	}
	for _, p := range parts {
		if rows, ok := p["rowsPatch"].([]any); ok {
			for _, raw := range rows {
				if m, ok := raw.(map[string]any); ok {
					view.rows = append(view.rows, m)
				}
			}
		}
		if got, ok := p["gotQueriesPatch"].([]any); ok {
			for _, raw := range got {
				if m, ok := raw.(map[string]any); ok {
					view.got = append(view.got, m)
				}
			}
		}
		if lmid, ok := p["lastMutationIDChanges"].(map[string]any); ok {
			view.lmid = lmid
		}
	}
}

func hasRow(rows []map[string]any, table, id string) bool {
	for _, row := range rows {
		if row["op"] != "put" || row["tableName"] != table {
			continue
		}
		val, _ := row["value"].(map[string]any)
		if val["id"] == id {
			return true
		}
	}
	return false
}

func hasHash(ops []map[string]any, hash string) bool {
	for _, op := range ops {
		if op["op"] == "put" && op["hash"] == hash {
			return true
		}
	}
	return false
}
