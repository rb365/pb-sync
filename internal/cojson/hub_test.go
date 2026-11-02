package cojson

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestHubPingAndLoad(t *testing.T) {
	eng := newEngine(t)
	hub := NewHub(eng)
	srv := httptest.NewServer(hub)
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"type":"ping"`) || !strings.Contains(string(data), `"dc":"unknown"`) {
		t.Fatalf("first frame %s", data)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"action":"load","id":"co_zHUB","header":false,"sessions":{}}`)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		readCtx, cancelRead := context.WithTimeout(ctx, time.Until(deadline))
		_, data, err = conn.Read(readCtx)
		cancelRead()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), `"action":"known"`) && strings.Contains(string(data), `"co_zHUB"`) {
			return
		}
	}
	t.Fatalf("no known reply, last %s", data)
}
