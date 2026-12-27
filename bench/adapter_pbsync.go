package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// pbsyncClient speaks the pbsync wire protocol (PLAN.md "Wire protocol"):
// WebSocket at /sync, {"t":"auth"} with a PocketBase token, two `sub`s
// (inbox, conversation), `call` messages.send. Reconnect re-subscribes with
// `since` = the last seq received.
type pbsyncClient struct {
	spec  ClientSpec
	token string
	bytes atomic.Int64

	mu      sync.Mutex
	conn    *websocket.Conn
	closeCh chan struct{}
	lastSeq int64
	hasSeq  bool // a sync frame was received (seq 0 is a valid position)
	hello   chan error
	calls   waiters
	subs    waiters
	build   string
}

// pbAuth logs in with PocketBase's password auth and returns the token.
func pbAuth(ctx context.Context, base, email, password string, ctr *atomic.Int64) (string, string, error) {
	body, _ := json.Marshal(map[string]string{"identity": email, "password": password})
	req, _ := http.NewRequestWithContext(ctx, "POST", base+"/api/collections/users/auth-with-password", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	data, err := readBody(resp.Body, ctr)
	if err != nil {
		return "", "", err
	}
	if resp.StatusCode != 200 {
		return "", "", fmt.Errorf("auth %d: %s", resp.StatusCode, data)
	}
	var r struct {
		Token  string `json:"token"`
		Record struct {
			ID string `json:"id"`
		} `json:"record"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return "", "", err
	}
	return r.Token, r.Record.ID, nil
}

func (c *pbsyncClient) Login(ctx context.Context) error {
	tok, id, err := pbAuth(ctx, c.spec.BaseURL, c.spec.Email, c.spec.Password, &c.bytes)
	if err != nil {
		return err
	}
	if id != c.spec.UserID {
		return fmt.Errorf("logged in as %s, expected %s", id, c.spec.UserID)
	}
	c.token = tok
	return nil
}

type pbsyncFrame struct {
	T     string `json:"t"`
	User  string `json:"user"`
	Build string `json:"build"`
	Seq   int64  `json:"seq"`
	Subs  []struct {
		ID    string          `json:"id"`
		Reset bool            `json:"reset"`
		Error json.RawMessage `json:"error"`
		// shape and ch are not decoded: the driver only scans for bench markers.
	} `json:"subs"`
	Acks []struct {
		ID    string          `json:"id"`
		Error json.RawMessage `json:"error"`
	} `json:"acks"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (c *pbsyncClient) send(v any) error {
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

func (c *pbsyncClient) Connect(ctx context.Context) error {
	d := wsDialer()
	url := "ws" + strings.TrimPrefix(c.spec.BaseURL, "http") + "/sync"
	conn, _, err := d.DialContext(ctx, url, nil)
	if err != nil {
		return err
	}
	hello := make(chan error, 1)
	c.mu.Lock()
	c.conn = conn
	c.hello = hello
	c.closeCh = make(chan struct{})
	closeCh := c.closeCh
	c.mu.Unlock()
	go c.readLoop(conn, closeCh)
	if err := c.send(map[string]string{"t": "auth", "token": c.token}); err != nil {
		return err
	}
	return waitErr(ctx, hello)
}

func (c *pbsyncClient) readLoop(conn *websocket.Conn, closeCh chan struct{}) {
	defer close(closeCh)
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			c.calls.failAll(errClosed)
			c.subs.failAll(errClosed)
			c.mu.Lock()
			if c.hello != nil {
				select {
				case c.hello <- errClosed:
				default:
				}
			}
			c.mu.Unlock()
			return
		}
		now := time.Now()
		c.bytes.Add(int64(len(data)))
		if c.spec.OnData != nil {
			c.spec.OnData(data, now)
		}
		var f pbsyncFrame
		if err := json.Unmarshal(data, &f); err != nil {
			continue
		}
		switch f.T {
		case "hello":
			c.mu.Lock()
			c.build = f.Build
			h := c.hello
			c.mu.Unlock()
			var herr error
			if f.User != c.spec.UserID {
				herr = fmt.Errorf("hello user %s, expected %s", f.User, c.spec.UserID)
			}
			select {
			case h <- herr:
			default:
			}
		case "sync":
			c.mu.Lock()
			if f.Seq > c.lastSeq || !c.hasSeq {
				c.lastSeq = f.Seq
			}
			c.hasSeq = true
			c.mu.Unlock()
			for _, s := range f.Subs {
				if len(s.Error) > 0 && string(s.Error) != "null" {
					c.subs.done(s.ID, fmt.Errorf("sub %s: %s", s.ID, s.Error))
				} else {
					c.subs.done(s.ID, nil)
				}
			}
			for _, a := range f.Acks {
				if len(a.Error) > 0 && string(a.Error) != "null" {
					c.calls.done(a.ID, fmt.Errorf("call error: %s", a.Error))
				} else {
					c.calls.done(a.ID, nil)
				}
			}
		case "err":
			err := fmt.Errorf("server err %s: %s", f.Code, f.Message)
			c.mu.Lock()
			if c.hello != nil {
				select {
				case c.hello <- err:
				default:
				}
			}
			c.mu.Unlock()
			c.calls.failAll(err)
			c.subs.failAll(err)
		}
	}
}

func (c *pbsyncClient) subscribe(ctx context.Context, since int64, resume bool) error {
	inbox := c.subs.add("inbox")
	conv := c.subs.add("conv")
	si := map[string]any{"t": "sub", "id": "inbox", "q": "inbox", "args": map[string]string{"workspace": c.spec.Workspace}}
	sc := map[string]any{"t": "sub", "id": "conv", "q": "conversation", "args": map[string]string{"conversation": c.spec.ViewConv}}
	if resume {
		si["since"], sc["since"] = since, since
	}
	if err := c.send(si); err != nil {
		return err
	}
	if err := c.send(sc); err != nil {
		return err
	}
	if err := waitErr(ctx, inbox); err != nil {
		return fmt.Errorf("inbox: %w", err)
	}
	if err := waitErr(ctx, conv); err != nil {
		return fmt.Errorf("conversation: %w", err)
	}
	return nil
}

// Load: ready when the first sync frame entry (reset with data, or error) has
// arrived for both subscriptions.
func (c *pbsyncClient) Load(ctx context.Context) error { return c.subscribe(ctx, 0, false) }

func (c *pbsyncClient) Send(ctx context.Context, conversation, text string) error {
	id := randomID()
	ch := c.calls.add(id)
	if err := c.send(map[string]any{"t": "call", "id": id, "m": "messages.send",
		"args": map[string]any{"conversation": conversation, "text": text, "internal": false}}); err != nil {
		c.calls.done(id, err)
	}
	return waitErr(ctx, ch)
}

func (c *pbsyncClient) Disconnect() {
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

// Reconnect: new socket, same token, both subs with since = last seq seen.
func (c *pbsyncClient) Reconnect(ctx context.Context) error {
	c.mu.Lock()
	since, resume := c.lastSeq, c.hasSeq
	c.mu.Unlock()
	if err := c.Connect(ctx); err != nil {
		return err
	}
	return c.subscribe(ctx, since, resume)
}

func (c *pbsyncClient) Bytes() int64 { return c.bytes.Load() }
