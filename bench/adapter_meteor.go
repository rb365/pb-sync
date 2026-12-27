package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// meteorClient speaks DDP over Meteor's raw WebSocket endpoint (/websocket).
// Login: `login` method with a sha-256 password digest (once, outside timed
// phases), then `login` with the resume token on every (re)connect.
// Live views: subscriptions `inbox(workspace)` and `conversation(conversationId)`.
// Reconnect: new connection, resume login, resubscribe both (Meteor has no resume
// of subscription state across connections, so the server re-sends everything).
//
// With flat (system `meteor-flat`) it uses the plain-cursor publications
// inboxFlat, conversationFlat and directory, and the method messages.sendFlat,
// which also denormalizes the message into conversations.lastMessage. Bench
// markers then arrive either in a messages `added` or in a conversations
// `changed` (lastMessage); OnData scans every DDP message, so both count.
type meteorClient struct {
	spec  ClientSpec
	flat  bool
	token string
	bytes atomic.Int64

	mu      sync.Mutex // guards conn writes
	conn    *websocket.Conn
	gen     int // connection generation
	nextID  int
	calls   waiters
	subs    waiters
	closeCh chan struct{}
}

type ddpMsg struct {
	Msg    string          `json:"msg"`
	ID     string          `json:"id"`
	Subs   []string        `json:"subs"`
	Error  json.RawMessage `json:"error"`
	Result json.RawMessage `json:"result"`
}

func (c *meteorClient) wsURL() string {
	return "ws" + strings.TrimPrefix(c.spec.BaseURL, "http") + "/websocket"
}

func (c *meteorClient) dial(ctx context.Context) error {
	d := wsDialer()
	conn, _, err := d.DialContext(ctx, c.wsURL(), nil)
	if err != nil {
		return err
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"msg":"connect","version":"1","support":["1","pre2","pre1"]}`)); err != nil {
		conn.Close()
		return err
	}
	// Read until `connected` (the server first sends {"server_id":...}).
	conn.SetReadDeadline(time.Now().Add(20 * time.Second))
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			conn.Close()
			return err
		}
		c.bytes.Add(int64(len(data)))
		var m ddpMsg
		if json.Unmarshal(data, &m) == nil {
			if m.Msg == "connected" {
				break
			}
			if m.Msg == "failed" {
				conn.Close()
				return fmt.Errorf("ddp connect failed: %s", data)
			}
		}
	}
	conn.SetReadDeadline(time.Time{})
	c.mu.Lock()
	c.conn = conn
	c.gen++
	gen := c.gen
	c.closeCh = make(chan struct{})
	closeCh := c.closeCh
	c.mu.Unlock()
	go c.readLoop(conn, gen, closeCh)
	return nil
}

func (c *meteorClient) send(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return errClosed
	}
	return c.conn.WriteMessage(websocket.TextMessage, data)
}

func (c *meteorClient) newID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	return strconv.Itoa(c.nextID)
}

func (c *meteorClient) readLoop(conn *websocket.Conn, gen int, closeCh chan struct{}) {
	defer close(closeCh)
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			c.calls.failAll(errClosed)
			c.subs.failAll(errClosed)
			return
		}
		now := time.Now()
		c.bytes.Add(int64(len(data)))
		if c.spec.OnData != nil {
			c.spec.OnData(data, now)
		}
		// Cheap dispatch: only control messages need decoding. Data messages
		// (added/changed/removed) are recognised by prefix and skipped.
		if isDDPData(data) {
			continue
		}
		var m ddpMsg
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		switch m.Msg {
		case "ping":
			if m.ID != "" {
				c.send(map[string]string{"msg": "pong", "id": m.ID})
			} else {
				c.send(map[string]string{"msg": "pong"})
			}
		case "result":
			if len(m.Error) > 0 && string(m.Error) != "null" {
				c.calls.done(m.ID, fmt.Errorf("method error: %s", m.Error))
			} else {
				if strings.HasPrefix(m.ID, "login") {
					var r struct {
						Token string `json:"token"`
						ID    string `json:"id"`
					}
					if json.Unmarshal(m.Result, &r) == nil && r.Token != "" {
						c.mu.Lock()
						c.token = r.Token
						c.mu.Unlock()
					}
				}
				c.calls.done(m.ID, nil)
			}
		case "ready":
			for _, id := range m.Subs {
				c.subs.done(id, nil)
			}
		case "nosub":
			if len(m.Error) > 0 {
				c.subs.done(m.ID, fmt.Errorf("nosub: %s", m.Error))
			} else {
				c.subs.done(m.ID, fmt.Errorf("nosub"))
			}
		case "error":
			c.calls.failAll(fmt.Errorf("ddp error: %s", data))
		}
	}
}

func isDDPData(data []byte) bool {
	s := string(data[:min(len(data), 20)])
	return strings.HasPrefix(s, `{"msg":"added"`) || strings.HasPrefix(s, `{"msg":"changed"`) ||
		strings.HasPrefix(s, `{"msg":"removed"`) || strings.HasPrefix(s, `{"msg":"updated"`)
}

func (c *meteorClient) call(ctx context.Context, id, method string, params ...any) error {
	ch := c.calls.add(id)
	if err := c.send(map[string]any{"msg": "method", "method": method, "params": params, "id": id}); err != nil {
		c.calls.done(id, err)
	}
	return waitErr(ctx, ch)
}

func (c *meteorClient) Login(ctx context.Context) error {

	if err := c.dial(ctx); err != nil {
		return err
	}
	sum := sha256.Sum256([]byte(c.spec.Password))
	err := c.call(ctx, "login-"+c.newID(), "login", map[string]any{
		"user":     map[string]string{"email": c.spec.Email},
		"password": map[string]string{"digest": hex.EncodeToString(sum[:]), "algorithm": "sha-256"},
	})
	c.Disconnect()
	if err != nil {
		return err
	}
	if c.token == "" {
		return fmt.Errorf("login returned no token")
	}
	return nil
}

func (c *meteorClient) Connect(ctx context.Context) error {
	if err := c.dial(ctx); err != nil {
		return err
	}
	return c.call(ctx, "login-"+c.newID(), "login", map[string]any{"resume": c.token})
}

func (c *meteorClient) Load(ctx context.Context) error {
	type sub struct{ id, name, arg string }
	subs := []sub{{"inbox", "inbox", c.spec.Workspace}, {"conv", "conversation", c.spec.ViewConv}}
	if c.flat {
		subs = []sub{{"inbox", "inboxFlat", c.spec.Workspace}, {"conv", "conversationFlat", c.spec.ViewConv},
			{"dir", "directory", c.spec.Workspace}}
	}
	waits := make([]chan error, len(subs))
	for i, s := range subs {
		waits[i] = c.subs.add(s.id)
		if err := c.send(map[string]any{"msg": "sub", "id": s.id, "name": s.name, "params": []any{s.arg}}); err != nil {
			return err
		}
	}
	for i, s := range subs {
		if err := waitErr(ctx, waits[i]); err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
	}
	return nil
}

func (c *meteorClient) Send(ctx context.Context, conversation, text string) error {
	method := "messages.send"
	if c.flat {
		method = "messages.sendFlat"
	}
	return c.call(ctx, c.newID(), method, map[string]any{
		"conversation": conversation, "text": text, "internal": false,
	})
}

func (c *meteorClient) Disconnect() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	closeCh := c.closeCh
	c.mu.Unlock()
	if conn != nil {
		conn.NetConn().Close()
		<-closeCh
	}
}

func (c *meteorClient) Reconnect(ctx context.Context) error {
	if err := c.Connect(ctx); err != nil {
		return err
	}
	return c.Load(ctx)
}

func (c *meteorClient) Bytes() int64 { return c.bytes.Load() }
