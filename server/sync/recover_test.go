package sync

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/pocketbase/core"
)

// Panics in the connection's own goroutines cannot be provoked from outside,
// so these tests break the engine's internals. (Panics in user functions and
// in the loop: ../recover_test.go.)

// testConn returns a connection of an engine that is not started, and its client side.
func testConn(t *testing.T) (*Engine, *conn, *websocket.Conn) {
	t.Helper()
	e := New(core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir()}), Options{Build: "test", PresenceFlush: time.Millisecond})
	got := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
		}
		got <- ws
	}))
	t.Cleanup(srv.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return e, &conn{id: 1, user: "u", login: &login{}, ws: <-got, send: newSendQueue(&e.unsent), subs: map[string]*connSub{}}, client
}

func expectClosed(t *testing.T, ws *websocket.Conn) {
	t.Helper()
	ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, msg, err := ws.ReadMessage()
	if err == nil {
		t.Fatalf("received %s", msg)
	}
	if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
		t.Fatal("connection not closed")
	}
}

func TestReaderPanic(t *testing.T) {
	e, c, client := testConn(t)
	e.presence = nil // pset panics, and so does the cleanup after it
	done := make(chan struct{})
	go func() { e.read(c); close(done) }()
	if err := client.WriteJSON(map[string]any{"t": "pset", "id": "p"}); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, client)
	<-done
	if n := e.panics.Load(); n != 2 {
		t.Errorf("%d panics counted, want 2", n)
	}
	if len(e.reqs) != 1 || e.reqs[0].kind != reqGone {
		t.Errorf("the loop was not told that the connection is gone: %+v", e.reqs)
	}
}

func TestWriterPanic(t *testing.T) {
	e, c, client := testConn(t)
	c.send = nil
	go e.write(c)
	expectClosed(t, client)
	if n := e.panics.Load(); n != 1 {
		t.Errorf("%d panics counted, want 1", n)
	}
}

// A flush that panics loses nothing: the next change sends what is due.
func TestPresenceFlushPanic(t *testing.T) {
	e, c, client := testConn(t)
	go e.write(c)
	defer c.send.close()
	p := e.presence
	r := &room{key: roomKey{"n", "k"}, members: map[*member]struct{}{}}
	a := &member{c: c, join: "ja", id: "ma", room: r, info: []byte("1"), state: []byte("1")}
	b := &member{c: nil, join: "jb", id: "mb", room: r, info: []byte("1"), state: []byte("1")}
	r.members[a], r.members[b] = struct{}{}, struct{}{}
	p.mu.Lock()
	p.touch(b)
	b.joined, b.changed = r.ver, r.ver // encoding it needs b.c.user: the flush panics
	p.mu.Unlock()
	for end := time.Now().Add(5 * time.Second); e.panics.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the flush did not panic")
		}
	}
	p.mu.Lock() // would block forever if the panic had left it locked
	b.c = &conn{user: "ub", send: newSendQueue(&unsent{fewer: make(chan struct{}, 1)})}
	p.touch(a)
	p.mu.Unlock()
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, msg, err := client.ReadMessage()
	if want := `{"t":"presence","id":"ja","ch":[["j","mb","ub",1,1]]}`; err != nil || string(msg) != want {
		t.Fatalf("got %s (%v), want %s", msg, err, want)
	}
}
