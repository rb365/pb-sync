package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/spf13/cobra"

	pbsync "pbsync/sync"
)

func (ts *testServer) user(id string) *core.Record {
	ts.t.Helper()
	rec, err := ts.app.FindRecordById("users", id)
	if err != nil {
		ts.t.Fatal(err)
	}
	return rec
}

// shortToken returns a token of the given life (whole seconds, as in the JWT).
func (ts *testServer) shortToken(user string, d time.Duration) string {
	ts.t.Helper()
	tok, err := ts.user(user).NewStaticAuthToken(d)
	if err != nil {
		ts.t.Fatal(err)
	}
	return tok
}

// authResult connects with a token and returns the first answer.
func authResult(t *testing.T, ts *testServer, token string) (m struct{ T, Code string }, ws *websocket.Conn) {
	t.Helper()
	ws, _, err := websocket.DefaultDialer.Dial(ts.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	if err := ws.WriteJSON(map[string]any{"t": "auth", "token": token}); err != nil {
		t.Fatal(err)
	}
	ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	if err := ws.ReadJSON(&m); err != nil {
		t.Fatal(err)
	}
	return m, ws
}

// waitAuthErr waits for an auth error followed by the end of the connection.
func (c *client) waitAuthErr() {
	c.t.Helper()
	c.waitClosed()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.protoErr == nil || c.protoErr.Code != "auth" {
		c.t.Fatalf("connection of %s closed with %+v, want an auth error", c.user, c.protoErr)
	}
}

func (c *client) isOpen() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed
}

func TestTokenExpiry(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{AuthSweep: 50 * time.Millisecond}, 3, 2, 1, nil)
	long := dial(t, ts, uid(1))
	tok, start := ts.shortToken(uid(2), 2*time.Second), time.Now()
	short := dialToken(t, ts, tok)
	short.subWait("s", "inbox", map[string]any{"workspace": ws1})
	short.waitAuthErr()
	if d := time.Since(start); d < 900*time.Millisecond || d > 4*time.Second {
		t.Fatalf("closed after %s, token lives 2s", d)
	}
	if long.call("test.barrier", nil); ts.eng.Stats().Connections != 1 {
		t.Fatalf("%+v", ts.eng.Stats())
	}
	if m, _ := authResult(t, ts, tok); m.T != "err" || m.Code != "auth" {
		t.Fatalf("expired token accepted: %+v", m)
	}
}

// Between two sweeps an expired token already cannot do anything.
func TestTokenExpiryBeforeSweep(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{AuthSweep: time.Hour}, 3, 2, 1, nil)
	c := dialToken(t, ts, ts.shortToken(uid(2), time.Second))
	time.Sleep(1100 * time.Millisecond)
	if !c.isOpen() {
		t.Fatal("closed without a sweep")
	}
	for range 3 {
		c.ws.WriteJSON(map[string]any{"t": "call", "id": "late", "m": "messages.send", "args": map[string]any{"conversation": cid(1), "text": "late"}})
	}
	c.waitAuthErr()
	if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text = 'late'", nil); n != 0 {
		t.Fatal("a call was run with an expired token")
	}
}

func TestReauth(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{AuthSweep: 50 * time.Millisecond}, 3, 2, 1, nil)
	c := dialToken(t, ts, ts.shortToken(uid(2), 2*time.Second))
	conv := map[string]any{"conversation": cid(1)}
	c.subWait("s", "conversation", conv)
	frames := func() int { c.mu.Lock(); defer c.mu.Unlock(); return c.nframes }
	before := frames()
	c.send(map[string]any{"t": "auth", "token": ts.token(uid(2))})
	time.Sleep(2500 * time.Millisecond) // past the first token's expiry
	if !c.isOpen() || frames() != before {
		t.Fatalf("open: %v, %d frames received after re-auth", c.isOpen(), frames()-before)
	}
	resultID(t, c.call("messages.send", map[string]any{"conversation": cid(1), "text": "still in"}))
	checkSub(t, ts, c, "s", "conversation", conv)
	if ms, _ := c.store("s"); ms.resets != 1 {
		t.Fatalf("%d resets", ms.resets)
	}
	// the new token's expiry counts now
	c.send(map[string]any{"t": "auth", "token": ts.shortToken(uid(2), time.Second)})
	c.waitAuthErr()

	for what, tok := range map[string]string{"another user's token": ts.token(uid(1)), "an invalid token": "nope"} {
		d := dial(t, ts, uid(3))
		d.send(map[string]any{"t": "auth", "token": tok})
		// already on its way when the server refuses: must not run
		d.ws.WriteJSON(map[string]any{"t": "call", "id": "after-" + what, "m": "messages.send", "args": map[string]any{"conversation": cid(1), "text": "after"}})
		d.waitAuthErr()
		if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text = 'after'", nil); n != 0 {
			t.Fatalf("a call after %s was run", what)
		}
	}
}

func TestPasswordChange(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 3, 2, 1, nil)
	old := ts.token(uid(2))
	a, b, other := dial(t, ts, uid(2)), dial(t, ts, uid(2)), dial(t, ts, uid(1))
	a.join("p", cid(1), `1`)
	other.join("p", cid(1), `1`)
	other.wait("a in the room", func() bool { return len(other.presence["p"].members) == 2 })

	// a change of another field drops nobody
	ts.exec("UPDATE users SET name = 'New name' WHERE id = {:u}", dbx.Params{"u": uid(2)})
	a.call("test.barrier", nil)
	b.call("test.barrier", nil)

	// change the password as the user, through PocketBase's API
	users, err := ts.app.FindCollectionByNameOrId("users")
	if err != nil {
		t.Fatal(err)
	}
	own := "id = @request.auth.id"
	users.UpdateRule = &own
	if err := ts.app.Save(users); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"oldPassword": "benchpass123", "password": "changed12345", "passwordConfirm": "changed12345"})
	req, _ := http.NewRequest("PATCH", ts.http()+"/api/collections/users/records/"+uid(2), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", old)
	res, err := http.DefaultClient.Do(req)
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("password change: %v %+v", err, res)
	}
	res.Body.Close()
	a.waitAuthErr()
	b.waitAuthErr()
	other.wait("a gone from the room", func() bool { return len(other.presence["p"].members) == 1 })
	if m, _ := authResult(t, ts, old); m.Code != "auth" {
		t.Fatalf("old token accepted: %+v", m)
	}
	dial(t, ts, uid(2)).call("test.barrier", nil) // a token issued after the change
	other.call("test.barrier", nil)
	if n := ts.eng.Stats().Connections; n != 2 {
		t.Fatalf("%d connections, want 2", n)
	}
}

// A change of only the hidden tokenKey ("log out everywhere") is logged too:
// the trigger fires on any update, although the entry's old and new are equal.
func TestTokenKeyChange(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 2, 1, nil)
	c, other := dial(t, ts, uid(2)), dial(t, ts, uid(1))
	rec := ts.user(uid(2))
	rec.RefreshTokenKey()
	if err := ts.app.Save(rec); err != nil {
		t.Fatal(err)
	}
	c.waitAuthErr()
	// re-auth stores the new key: a token refresh after a change made by the
	// user, and one more change afterwards
	other.call("test.barrier", nil)
	d := dial(t, ts, uid(2))
	d.send(map[string]any{"t": "auth", "token": ts.token(uid(2))})
	d.call("test.barrier", nil)
	ts.exec("UPDATE users SET tokenKey = 'raw-sql-key-0000000000000000000000' WHERE id = {:u}", dbx.Params{"u": uid(2)})
	d.waitAuthErr()
}

// gateListener's connections stop before writing the hello frame: they report
// it on reached and wait for open.
type gateListener struct {
	net.Listener
	reached, open chan struct{}
}

type gateConn struct {
	net.Conn
	l *gateListener
}

func (l *gateListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	return &gateConn{c, l}, err
}

func (c *gateConn) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte(`{"t":"hello"`)) {
		c.l.reached <- struct{}{}
		<-c.l.open
	}
	return c.Conn.Write(b)
}

// The tokenKey changes, and the loop processes that, after a connection has
// authenticated and before the loop knows the connection.
func TestTokenKeyChangeDuringLogin(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 2, 1, nil)
	other := dial(t, ts, uid(1))
	srv := httptest.NewUnstartedServer(ts.mux)
	gate := &gateListener{srv.Listener, make(chan struct{}), make(chan struct{})}
	srv.Listener = gate
	srv.Start()
	t.Cleanup(srv.Close)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/sync", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	if err := ws.WriteJSON(map[string]any{"t": "auth", "token": ts.token(uid(2))}); err != nil {
		t.Fatal(err)
	}
	<-gate.reached
	rec := ts.user(uid(2))
	rec.RefreshTokenKey()
	if err := ts.app.Save(rec); err != nil {
		t.Fatal(err)
	}
	other.call("test.barrier", nil) // the loop is past the change
	close(gate.open)
	ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	for _, want := range []string{"hello", "err"} {
		var m struct{ T, Code string }
		if err := ws.ReadJSON(&m); err != nil || m.T != want {
			t.Fatalf("got %+v (%v), want %s", m, err, want)
		}
	}
}

// Connections that log in while the tokenKey changes: whichever of the two
// the loop sees first, no socket with the old login may stay.
func TestTokenKeyChangeRace(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 2, 1, nil)
	for i := range 60 {
		tok := ts.token(uid(2))
		ws, _, err := websocket.DefaultDialer.Dial(ts.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			time.Sleep(time.Duration(i%20) * 50 * time.Microsecond)
			ws.WriteJSON(map[string]any{"t": "auth", "token": tok})
		}()
		rec := ts.user(uid(2))
		rec.RefreshTokenKey()
		if err := ts.app.Save(rec); err != nil {
			t.Fatal(err)
		}
		<-done
		ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			if _, _, err = ws.ReadMessage(); err != nil {
				break
			}
		}
		ws.Close()
		if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
			t.Fatalf("round %d: a socket with the old login stayed open", i)
		}
	}
}

func TestUserDeleted(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 2, 1, nil)
	a, b, other := dial(t, ts, uid(2)), dial(t, ts, uid(2)), dial(t, ts, uid(3))
	a.subWait("s", "inbox", map[string]any{"workspace": ws1})
	if err := ts.app.Delete(ts.user(uid(2))); err != nil {
		t.Fatal(err)
	}
	a.waitAuthErr()
	b.waitAuthErr()
	if a.subs["s"].err != nil {
		t.Fatalf("subscription answered for a deleted user: %+v", a.subs["s"].err)
	}
	other.call("test.barrier", nil)
}

func TestUntrackedAuthCollection(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, nil)
	col, err := ts.app.FindCollectionByNameOrId(core.CollectionNameSuperusers)
	if err != nil {
		t.Fatal(err)
	}
	su := core.NewRecord(col)
	su.SetEmail("root@example.com")
	su.SetPassword("1234567890")
	if err := ts.app.Save(su); err != nil {
		t.Fatal(err)
	}
	tok, err := su.NewAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	if m, _ := authResult(t, ts, tok); m.T != "err" || m.Code != "auth" {
		t.Fatalf("superuser token: %+v, want an auth error", m)
	}
}

func TestOrigins(t *testing.T) {
	const good, bad = "https://app.example.com", "https://evil.example.com"
	for _, tc := range []struct {
		origins []string
		origin  string
		ok      bool
	}{
		{nil, bad, true}, // the default: any
		{[]string{"https://x.example.com", good}, good, true},
		{[]string{good}, bad, false},
		{[]string{good}, good + ".evil.com", false},
		{[]string{good}, "", true},     // not a browser
		{[]string{good}, "self", true}, // the page this server serves
	} {
		ts := newTestServer(t, pbsync.Options{Origins: tc.origins}, 1, 1, 1, nil)
		h := http.Header{}
		if tc.origin == "self" {
			h.Set("Origin", "http"+strings.TrimSuffix(strings.TrimPrefix(ts.url, "ws"), "/sync"))
		} else if tc.origin != "" {
			h.Set("Origin", tc.origin)
		}
		ws, res, err := websocket.DefaultDialer.Dial(ts.url, h)
		if (err == nil) != tc.ok {
			t.Errorf("Origins %q, Origin %q: %v", tc.origins, tc.origin, err)
		}
		if err == nil {
			ws.Close()
		} else if res == nil || res.StatusCode != http.StatusForbidden {
			t.Errorf("refused with %+v", res)
		}
	}
}

// The demo takes the list from PocketBase's own serve --origins.
func TestServeOrigins(t *testing.T) {
	for _, tc := range []struct{ arg, want string }{{"", ""}, {"--origins=*", ""}, {"--origins=https://a.example,https://b.example", "https://a.example https://b.example"}} {
		root := &cobra.Command{Use: "server"}
		var list []string
		var got []string
		serve := &cobra.Command{Use: "serve", Run: func(*cobra.Command, []string) { got = serveOrigins(root) }}
		serve.PersistentFlags().StringSliceVar(&list, "origins", []string{"*"}, "")
		root.AddCommand(serve)
		args := []string{"serve"}
		if tc.arg != "" {
			args = append(args, tc.arg)
		}
		root.SetArgs(args)
		if err := root.Execute(); err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, " ") != tc.want {
			t.Errorf("%q: %q, want %q", tc.arg, got, tc.want)
		}
	}
}
