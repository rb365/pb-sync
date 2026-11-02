package hub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Deln0r/ygo"
	"github.com/Deln0r/ygo/persist/sqlite"
	"github.com/coder/websocket"

	"sable/internal/wire"
)

func TestTwoPeersConverge(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "yjs.db")
	st, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	h := New(Options{Store: st, FlushEvery: 4, IdleTimeout: time.Hour})
	srv := httptest.NewServer(http.HandlerFunc(h.ServeYWebsocket))
	t.Cleanup(func() {
		srv.Close()
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/yjs/notes/demo"

	a := dialPeer(t, url, false, "")
	b := dialPeer(t, url, false, "")
	a.waitSynced(t)
	b.waitSynced(t)

	a.append("hello")
	waitText(t, a, b, "hello")

	b.drop()
	a.append(" there")
	b.append("!")
	if err := b.reconnect(url); err != nil {
		t.Fatal(err)
	}
	b.waitSynced(t)
	waitText(t, a, b, "hello")
	waitText(t, a, b, "there")
	waitText(t, a, b, "!")
	if a.snapshot() != b.snapshot() {
		t.Fatalf("diverged %q vs %q", a.snapshot(), b.snapshot())
	}

	for i := 0; i < 6; i++ {
		a.append("x")
	}
	waitText(t, a, b, "xxxxxx")

	deadline := time.Now().Add(3 * time.Second)
	var updates int
	for time.Now().Before(deadline) {
		updates, _, err = h.Stats("notes/demo")
		if err != nil {
			t.Fatal(err)
		}
		if updates <= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if updates > 2 {
		t.Fatalf("expected compaction, log still has %d updates", updates)
	}
	// A successful flush used to leave pending at the pre-merge count, so
	// the compactor retried forever and pinned the write lock.
	before := runtime.NumGoroutine()
	time.Sleep(200 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+8 {
		t.Fatalf("flush loop leaked goroutines: before %d after %d", before, after)
	}

	b.drop()
	a.drop()
	evictDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(evictDeadline) {
		h.evictIdle(time.Now().Add(h.idle))
		if h.roomIf("notes/demo") == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if h.roomIf("notes/demo") != nil {
		t.Fatal("room still resident after evict")
	}

	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	srv.Close()

	st2, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	h2 := New(Options{Store: st2, FlushEvery: 32, IdleTimeout: time.Hour})
	srv2 := httptest.NewServer(http.HandlerFunc(h2.ServeYWebsocket))
	defer srv2.Close()
	defer h2.Close()
	url2 := "ws" + strings.TrimPrefix(srv2.URL, "http") + "/yjs/notes/demo"
	c := dialPeer(t, url2, false, "")
	c.waitSynced(t)
	if got := c.snapshot(); got != a.snapshot() {
		t.Fatalf("reloaded %q want %q", got, a.snapshot())
	}
	n, nbytes, err := h2.Stats("notes/demo")
	if err != nil || n < 1 || nbytes < 1 {
		t.Fatalf("stats n=%d bytes=%d err=%v", n, nbytes, err)
	}
}

func TestHocuspocusAndAuth(t *testing.T) {
	h := New(Options{
		IdleTimeout: time.Hour,
		Authorize: func(doc, token string, force bool) (Access, error) {
			if doc == "secret" && token != "good" {
				return Access{Allow: false, Code: 4401, Reason: "authentication required"}, nil
			}
			return Access{Allow: true, ReadOnly: force}, nil
		},
	})
	defer h.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("/yjs/", h.ServeYWebsocket)
	mux.HandleFunc("/hocuspocus", h.ServeHocuspocus)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	base := "ws" + strings.TrimPrefix(srv.URL, "http")

	denied, _, err := websocket.Dial(context.Background(), base+"/yjs/secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	if code := readClose(t, denied); code != 4401 {
		t.Fatalf("close %d", code)
	}

	writer := dialPeer(t, base+"/yjs/secret?token=good", false, "")
	reader := dialPeer(t, base+"/yjs/secret?token=good&access=read", false, "")
	writer.waitSynced(t)
	reader.waitSynced(t)
	writer.append("visible")
	waitText(t, writer, reader, "visible")
	reader.append(" hidden")
	time.Sleep(150 * time.Millisecond)
	if strings.Contains(writer.snapshot(), "hidden") {
		t.Fatalf("read-only write landed: %q", writer.snapshot())
	}

	ha := dialPeer(t, base+"/hocuspocus", true, "notes")
	hb := dialPeer(t, base+"/hocuspocus", true, "notes")
	ha.waitSynced(t)
	hb.waitSynced(t)
	ha.append("hocus")
	waitText(t, ha, hb, "hocus")

	bad, _, err := websocket.Dial(context.Background(), base+"/hocuspocus", nil)
	if err != nil {
		t.Fatal(err)
	}
	frame := wire.Prefix("secret", wire.EncodeAuth(wire.AuthToken, "nope"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := bad.Write(ctx, websocket.MessageBinary, frame); err != nil {
		t.Fatal(err)
	}
	if code := readClose(t, bad); code != 4401 {
		t.Fatalf("hocus close %d", code)
	}
}

type peer struct {
	doc   *ygo.Doc
	text  *ygo.Text
	ws    *websocket.Conn
	hocus bool
	raw   string
	gen   int
	saw   bool
	state sync.Mutex
	wmu   sync.Mutex
	flag  sync.Mutex
}

func dialPeer(t *testing.T, url string, hocus bool, raw string) *peer {
	t.Helper()
	p := &peer{
		doc:   ygo.NewDoc(),
		hocus: hocus,
		raw:   raw,
	}
	p.text = ygo.NewText(p.doc, "t")
	p.doc.OnUpdate(func(update []byte, origin any) {
		if origin != nil {
			return
		}
		p.send(wire.EncodeSync(wire.SyncUpdate, update))
	})
	if err := p.reconnect(url); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *peer) reconnect(url string) error {
	p.wmu.Lock()
	old := p.ws
	p.gen++
	gen := p.gen
	p.wmu.Unlock()
	if old != nil {
		_ = old.Close(websocket.StatusNormalClosure, "drop")
	}
	p.flag.Lock()
	p.saw = false
	p.flag.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		return err
	}
	ws.SetReadLimit(8 << 20)
	p.wmu.Lock()
	p.ws = ws
	p.wmu.Unlock()
	go p.readLoop(ws, gen)
	if p.hocus {
		p.send(wire.EncodeAuth(wire.AuthToken, ""))
	}
	p.send(wire.EncodeSync(wire.SyncStep1, ygo.EncodeStateVector(p.doc)))
	return nil
}

func (p *peer) drop() {
	p.wmu.Lock()
	ws := p.ws
	p.gen++
	p.wmu.Unlock()
	if ws != nil {
		_ = ws.Close(websocket.StatusGoingAway, "drop")
	}
}

func (p *peer) send(msg []byte) {
	if p.hocus {
		msg = wire.Prefix(p.raw, msg)
	}
	p.write(msg)
}

func (p *peer) write(msg []byte) {
	p.wmu.Lock()
	ws := p.ws
	p.wmu.Unlock()
	if ws == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = ws.Write(ctx, websocket.MessageBinary, msg)
}

func (p *peer) readLoop(ws *websocket.Conn, gen int) {
	for {
		_, data, err := ws.Read(context.Background())
		if err != nil {
			return
		}
		p.wmu.Lock()
		cur := p.gen
		p.wmu.Unlock()
		if cur != gen {
			return
		}
		p.handle(append([]byte(nil), data...))
	}
}

func (p *peer) handle(frame []byte) {
	if pong, ok := wire.IsControl(frame); ok {
		if !pong && p.hocus {
			p.write(wire.EncodePong())
		}
		return
	}
	rest := frame
	if p.hocus {
		_, tail, err := wire.SplitPrefix(frame)
		if err != nil {
			return
		}
		rest = tail
	}
	for len(rest) > 0 {
		msg, tail, err := wire.Decode(rest)
		if err != nil {
			return
		}
		switch msg.Type {
		case wire.MsgSync, wire.MsgSyncReply:
			p.onSync(msg)
		case wire.MsgPing:
			if p.hocus {
				p.write(wire.EncodePong())
			}
		}
		if len(tail) == 0 || len(tail) == len(rest) {
			return
		}
		rest = tail
	}
}

func (p *peer) onSync(msg wire.Message) {
	switch msg.SyncSub {
	case wire.SyncStep1:
		p.state.Lock()
		diff, err := ygo.EncodeDiff(p.doc, msg.Data)
		p.state.Unlock()
		if err != nil {
			return
		}
		p.send(wire.EncodeSync(wire.SyncStep2, diff))
	case wire.SyncStep2, wire.SyncUpdate:
		p.state.Lock()
		_ = ygo.ApplyUpdateWithOrigin(p.doc, msg.Data, "remote")
		p.state.Unlock()
		if msg.SyncSub == wire.SyncStep2 {
			p.flag.Lock()
			p.saw = true
			p.flag.Unlock()
		}
	}
}

func (p *peer) waitSynced(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		p.flag.Lock()
		ok := p.saw
		p.flag.Unlock()
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for sync step 2")
}

func (p *peer) append(s string) {
	p.state.Lock()
	defer p.state.Unlock()
	txn := p.doc.WriteTxn()
	defer txn.Commit()
	_ = p.text.Insert(txn, p.text.Length(), s)
}

func (p *peer) snapshot() string {
	p.state.Lock()
	defer p.state.Unlock()
	return p.text.String()
}

func waitText(t *testing.T, a, b *peer, sub string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		as, bs := a.snapshot(), b.snapshot()
		if strings.Contains(as, sub) && strings.Contains(bs, sub) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("text %q not on both peers\n a=%q\n b=%q", sub, a.snapshot(), b.snapshot())
}

func readClose(t *testing.T, c *websocket.Conn) websocket.StatusCode {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Until(deadline))
		_, _, err := c.Read(ctx)
		cancel()
		if err == nil {
			continue
		}
		return websocket.CloseStatus(err)
	}
	t.Fatal("no close")
	return 0
}
