package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// pbClient is the stock PocketBase baseline (PLAN.md "Baseline details"):
// REST for the initial load (conversations list, inbox_last, messages with
// expand=author), SSE realtime subscriptions on messages and conversations
// (messages with expand=author), REST create for writes. Reconnect = new SSE
// connection, resubscribe, full REST reload.
type pbClient struct {
	spec  ClientSpec
	token string
	bytes atomic.Int64

	mu       sync.Mutex
	cancel   context.CancelFunc
	body     io.ReadCloser
	clientID string
	done     chan struct{}
}

// Fields requested, mirroring the fields the pbsync queries select (plus what the
// client needs to rebuild the views). Applied to REST and SSE alike.
const (
	pbConvFields  = "id,workspace,subject,status,customer,updated"
	pbMsgFields   = "id,conversation,text,author,internal,created,expand.author.id,expand.author.name"
	pbInboxFields = "id,conversation,workspace,text,author,created,expand.author.id,expand.author.name"
)

func (c *pbClient) Login(ctx context.Context) error {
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

// Connect opens the SSE stream and waits for PB_CONNECT (the client id).
// Authentication is attached to the subscription request (as PocketBase does).
func (c *pbClient) Connect(ctx context.Context) error {
	sctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(sctx, "GET", c.spec.BaseURL+"/api/realtime", nil)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := sseHTTPClient.Do(req)
	if err != nil {
		cancel()
		return err
	}
	if resp.StatusCode != 200 {
		resp.Body.Close()
		cancel()
		return fmt.Errorf("realtime: status %d", resp.StatusCode)
	}
	connected := make(chan string, 1)
	done := make(chan struct{})
	c.mu.Lock()
	c.cancel, c.body, c.done = cancel, resp.Body, done
	c.mu.Unlock()
	go c.readSSE(resp.Body, connected, done)
	select {
	case id, ok := <-connected:
		if !ok {
			return errClosed
		}
		c.mu.Lock()
		c.clientID = id
		c.mu.Unlock()
		return nil
	case <-ctx.Done():
		c.Disconnect()
		return ctx.Err()
	}
}

func (c *pbClient) readSSE(body io.Reader, connected chan string, done chan struct{}) {
	defer close(done)
	defer func() {
		select {
		case <-connected:
		default:
		}
		close(connected)
	}()
	br := bufio.NewReaderSize(body, 4096)
	var event string
	var data []byte
	sentConnect := false
	for {
		line, err := br.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			// Very long line: accumulate.
			buf := append([]byte(nil), line...)
			for err == bufio.ErrBufferFull {
				line, err = br.ReadSlice('\n')
				buf = append(buf, line...)
			}
			line = buf
		}
		if err != nil {
			return
		}
		now := time.Now()
		c.bytes.Add(int64(len(line)))
		line = bytes.TrimRight(line, "\r\n")
		switch {
		case len(line) == 0:
			// Dispatch the event.
			if event == "PB_CONNECT" && !sentConnect {
				var m struct {
					ClientID string `json:"clientId"`
				}
				json.Unmarshal(data, &m)
				sentConnect = true
				connected <- m.ClientID
			} else if len(data) > 0 && c.spec.OnData != nil {
				c.spec.OnData(data, now)
			}
			event, data = "", data[:0]
		case bytes.HasPrefix(line, []byte("event:")):
			event = string(bytes.TrimSpace(line[6:]))
		case bytes.HasPrefix(line, []byte("data:")):
			d := line[5:]
			if len(d) > 0 && d[0] == ' ' {
				d = d[1:]
			}
			data = append(data, d...)
		}
	}
}

func pbTopic(collection string, query map[string]string) string {
	opts, _ := json.Marshal(map[string]any{"query": query})
	return collection + "/*?options=" + url.QueryEscape(string(opts))
}

func (c *pbClient) do(ctx context.Context, method, path string, body any, onData bool) ([]byte, int, error) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequestWithContext(ctx, method, c.spec.BaseURL+path, rd)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", c.token)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := readBody(resp.Body, &c.bytes)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if onData && c.spec.OnData != nil && resp.StatusCode == 200 {
		c.spec.OnData(data, time.Now())
	}
	if resp.StatusCode >= 300 {
		return data, resp.StatusCode, fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, data)
	}
	return data, resp.StatusCode, nil
}

// list fetches all pages of a collection list.
func (c *pbClient) list(ctx context.Context, collection string, q url.Values, perPage int, maxItems int) error {
	q.Set("perPage", fmt.Sprint(perPage))
	q.Set("skipTotal", "1")
	for page := 1; ; page++ {
		q.Set("page", fmt.Sprint(page))
		data, _, err := c.do(ctx, "GET", "/api/collections/"+collection+"/records?"+q.Encode(), nil, true)
		if err != nil {
			return err
		}
		var r struct {
			Items []json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		if len(r.Items) < perPage || (maxItems > 0 && page*perPage >= maxItems) {
			return nil
		}
	}
}

// Load subscribes first (so nothing between the load and the subscription is
// lost), then runs the three REST loads. Ready when the subscription POST
// succeeded and all loads are done.
func (c *pbClient) Load(ctx context.Context) error {
	c.mu.Lock()
	id := c.clientID
	c.mu.Unlock()
	msgQuery := map[string]string{"expand": "author", "fields": pbMsgFields}
	convQuery := map[string]string{"fields": pbConvFields}
	if c.spec.FilterWorkspace {
		msgQuery["filter"] = fmt.Sprintf("conversation.workspace='%s'", c.spec.Workspace)
		convQuery["filter"] = fmt.Sprintf("workspace='%s'", c.spec.Workspace)
	}
	subs := map[string]any{
		"clientId": id,
		"subscriptions": []string{
			pbTopic("messages", msgQuery),
			pbTopic("conversations", convQuery),
		},
	}
	if _, _, err := c.do(ctx, "POST", "/api/realtime", subs, false); err != nil {
		return err
	}
	ws := c.spec.Workspace
	var wg sync.WaitGroup
	errs := make([]error, 3)
	wg.Add(3)
	go func() {
		defer wg.Done()
		errs[0] = c.list(ctx, "conversations", url.Values{
			"filter": {fmt.Sprintf("workspace='%s' && status='open'", ws)},
			"fields": {pbConvFields},
		}, 500, 0)
	}()
	go func() {
		defer wg.Done()
		errs[1] = c.list(ctx, "inbox_last", url.Values{
			"filter": {fmt.Sprintf("workspace='%s' && conversation.status='open'", ws)},
			"expand": {"author"},
			"fields": {pbInboxFields},
		}, 500, 0)
	}()
	go func() {
		defer wg.Done()
		errs[2] = c.list(ctx, "messages", url.Values{
			"filter": {fmt.Sprintf("conversation='%s'", c.spec.ViewConv)},
			"sort":   {"-created,-id"},
			"expand": {"author"},
			"fields": {pbMsgFields},
		}, 50, 50)
	}()
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

func (c *pbClient) Send(ctx context.Context, conversation, text string) error {
	_, _, err := c.do(ctx, "POST", "/api/collections/messages/records", map[string]any{
		"conversation": conversation, "author": c.spec.UserID, "text": text, "internal": false,
	}, false)
	return err
}

func (c *pbClient) Disconnect() {
	c.mu.Lock()
	cancel, body, done := c.cancel, c.body, c.done
	c.cancel, c.body, c.done = nil, nil, nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
		body.Close()
		<-done
	}
}

// Reconnect = full reload: new SSE connection, resubscribe, all REST loads again.
func (c *pbClient) Reconnect(ctx context.Context) error {
	if err := c.Connect(ctx); err != nil {
		return err
	}
	return c.Load(ctx)
}

func (c *pbClient) Bytes() int64 { return c.bytes.Load() }
