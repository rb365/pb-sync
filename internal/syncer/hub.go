// Package syncer is the Zero sync websocket (protocol 53).
// Framing follows @rocicorp/zero 1.11.3: JSON downstream tuples, and poke
// bodies as binary chunks whose first byte is 0.
package syncer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"zero-pocketbase/internal/lexi"
	"zero-pocketbase/internal/store"
	"zero-pocketbase/internal/wire"
)

// Hub fans replica changes out to connected Zero clients.
type Hub struct {
	store      *store.Store
	mu         sync.Mutex
	conns      map[*conn]struct{}
	kick       chan struct{}
	seq        atomic.Int64
	once       sync.Once
	pokes      int
	lastRows   int
	lastBytes  int
	maxRows    int
	pauseUntil time.Time
}

// New starts the fanout loop when the first kick or connection arrives.
func New(st *store.Store) *Hub {
	h := &Hub{
		store: st,
		conns: map[*conn]struct{}{},
		kick:  make(chan struct{}, 1),
	}
	return h
}

// Kick wakes the fanout loop. It is safe to call from a PocketBase hook.
func (h *Hub) Kick() {
	h.once.Do(func() { go h.loop() })
	select {
	case h.kick <- struct{}{}:
	default:
	}
}

func (h *Hub) loop() {
	for range h.kick {
		h.mu.Lock()
		list := make([]*conn, 0, len(h.conns))
		for c := range h.conns {
			list = append(list, c)
		}
		h.mu.Unlock()
		for _, c := range list {
			c.sync()
		}
	}
}

// NotePoke records the row count of a poke that was written. The bench uses
// this to tell a limited window from a full-table dump.
func (h *Hub) NotePoke(rows, bytes int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pokes++
	h.lastRows = rows
	h.lastBytes = bytes
	if rows > h.maxRows {
		h.maxRows = rows
	}
}

// Stats is the poke accounting since the last reset.
func (h *Hub) Stats() map[string]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return map[string]int{
		"pokes":     h.pokes,
		"lastRows":  h.lastRows,
		"lastBytes": h.lastBytes,
		"maxRows":   h.maxRows,
	}
}

// ResetStats zeroes poke accounting.
func (h *Hub) ResetStats() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pokes = 0
	h.lastRows = 0
	h.lastBytes = 0
	h.maxRows = 0
}

// Pause closes every socket and refuses new ones until d has passed.
// Each refusal is a ServerOverloaded error with a short max backoff, which
// is the signal this client uses to wait and retry. A bare close reconnects
// immediately, so it cannot hold an offline window.
func (h *Hub) Pause(d time.Duration) int {
	if d < 0 {
		d = 0
	}
	h.mu.Lock()
	h.pauseUntil = time.Now().Add(d)
	list := make([]*conn, 0, len(h.conns))
	for c := range h.conns {
		list = append(list, c)
	}
	h.mu.Unlock()
	for _, c := range list {
		_ = c.sendOverload()
		c.ws.Close(websocket.StatusGoingAway, "paused")
	}
	return len(list)
}

// Resume opens the sync endpoint again before the pause expires.
func (h *Hub) Resume() {
	h.mu.Lock()
	h.pauseUntil = time.Time{}
	h.mu.Unlock()
}

func (h *Hub) paused() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.pauseUntil.IsZero() && time.Now().Before(h.pauseUntil)
}

// DropAll closes every sync socket. Clients retry on their own.
func (h *Hub) DropAll() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := len(h.conns)
	for c := range h.conns {
		c.ws.Close(websocket.StatusGoingAway, "dropped")
	}
	return n
}

// syncVersion reads the /sync/v53/connect segment. PocketBase's router
// captures "v53". A handler mounted without a mux (tests) leaves PathValue
// empty, so the URL path is parsed too.
func syncVersion(r *http.Request) string {
	version := r.PathValue("version")
	if version == "" {
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) >= 2 && parts[0] == "sync" {
			version = parts[1]
		}
	}
	return strings.TrimPrefix(version, "v")
}

// ServeHTTP upgrades /sync/v53/connect.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.once.Do(func() { go h.loop() })
	if h.paused() {
		h.rejectPaused(w, r)
		return
	}
	proto := r.Header.Get("Sec-WebSocket-Protocol")
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{proto},
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionDisabled,
	})
	if err != nil {
		log.Printf("sync accept: %v", err)
		return
	}
	ws.SetReadLimit(8 << 20)
	c := &conn{
		h:       h,
		ws:      ws,
		base:    -1,
		version: -1,
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	defer func() {
		cancel()
		h.mu.Lock()
		delete(h.conns, c)
		h.mu.Unlock()
		ws.Close(websocket.StatusNormalClosure, "")
	}()

	version := syncVersion(r)
	if version != strconv.Itoa(wire.ProtocolVersion) {
		c.sendErr("VersionNotSupported", fmt.Sprintf("this server speaks sync protocol %d only", wire.ProtocolVersion))
		return
	}
	q := r.URL.Query()
	c.client = q.Get("clientID")
	c.group = q.Get("clientGroupID")
	c.wsid = q.Get("wsid")
	if c.client == "" || c.group == "" {
		c.sendErr("InvalidConnectionRequest", "clientID and clientGroupID are required")
		return
	}
	lmid, _ := strconv.ParseInt(q.Get("lmid"), 10, 64)
	baseCookie := q.Get("baseCookie")
	if err := h.store.CheckConnect(c.group, c.client, baseCookie, lmid); err != nil {
		kind := "InvalidConnectionRequest"
		if err == store.ErrCookieAhead {
			kind = "InvalidConnectionRequestBaseCookie"
		}
		if err == store.ErrLMIDAhead {
			kind = "InvalidConnectionRequestLastMutationID"
		}
		c.sendErr(kind, err.Error())
		return
	}
	if baseCookie != "" {
		v, err := lexi.Decode(baseCookie)
		if err != nil {
			c.sendErr("InvalidConnectionRequestBaseCookie", err.Error())
			return
		}
		c.base = int64(v)
		c.version = c.base
	}
	if err := c.sendJSON("connected", map[string]any{
		"wsid":      c.wsid,
		"timestamp": time.Now().UnixMilli(),
	}); err != nil {
		return
	}

	initMsg, _, err := wire.DecodeSecProtocol(proto)
	if err != nil {
		c.sendErr("InvalidConnectionRequest", err.Error())
		return
	}
	h.mu.Lock()
	h.conns[c] = struct{}{}
	h.mu.Unlock()

	if len(initMsg) > 0 {
		if err := c.handleInit(initMsg); err != nil {
			if err != errAlreadySent {
				log.Printf("init from header: %v", err)
				c.sendErr("InvalidMessage", err.Error())
			}
			return
		}
	}

	for {
		typ, data, err := ws.Read(ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageText {
			continue
		}
		msg, err := wire.DecodeUpstream(data)
		if err != nil {
			c.sendErr("InvalidMessage", err.Error())
			return
		}
		if err := c.handle(msg); err != nil {
			if err != errAlreadySent {
				log.Printf("sync %s: %v", msg.Type, err)
				c.sendErr("InvalidMessage", err.Error())
			}
			return
		}
	}
}

type conn struct {
	h             *Hub
	ws            *websocket.Conn
	cancel        context.CancelFunc
	group         string
	client        string
	wsid          string
	base          int64
	version       int64
	authoritative bool
	ready         bool
	sendMu        sync.Mutex
	pokeRows      int
	pokeBytes     int
}

func (c *conn) handleInit(parts []json.RawMessage) error {
	if len(parts) < 2 {
		return fmt.Errorf("initConnection is missing a body")
	}
	var typ string
	if err := json.Unmarshal(parts[0], &typ); err != nil {
		return err
	}
	if typ != "initConnection" {
		return fmt.Errorf("sec-protocol message is %s", typ)
	}
	return c.applyInit(parts[1])
}

func (c *conn) handle(msg wire.Message) error {
	switch msg.Type {
	case "initConnection":
		return c.applyInit(msg.Body)
	case "changeDesiredQueries":
		var body struct {
			DesiredQueriesPatch []store.QueryOp `json:"desiredQueriesPatch"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		return c.applyQueries(body.DesiredQueriesPatch)
	case "ping":
		return c.sendJSON("pong", map[string]any{})
	case "push":
		return c.onPush(msg.Body)
	case "pull":
		return c.onPull(msg.Body)
	case "deleteClients":
		return c.onDelete(msg.Body)
	case "ackMutationResponses", "updateAuth", "inspect":
		return nil
	case "closeConnection":
		c.ws.Close(websocket.StatusNormalClosure, "close")
		return nil
	default:
		return fmt.Errorf("unsupported upstream message %s", msg.Type)
	}
}

func (c *conn) applyInit(body json.RawMessage) error {
	var parsed struct {
		DesiredQueriesPatch []store.QueryOp `json:"desiredQueriesPatch"`
		ClientSchema        json.RawMessage `json:"clientSchema"`
		Deleted             *struct {
			ClientIDs      []string `json:"clientIDs"`
			ClientGroupIDs []string `json:"clientGroupIDs"`
		} `json:"deleted"`
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &parsed); err != nil {
			return err
		}
	}
	if len(parsed.ClientSchema) > 0 && string(parsed.ClientSchema) != "null" {
		if err := checkSchema(parsed.ClientSchema); err != nil {
			_ = c.sendErr("SchemaVersionNotSupported", err.Error())
			return errAlreadySent
		}
	}
	if parsed.Deleted != nil {
		_ = c.h.store.DeleteClients(c.group, parsed.Deleted.ClientIDs, parsed.Deleted.ClientGroupIDs)
	}
	if err := c.applyQueries(parsed.DesiredQueriesPatch); err != nil {
		return err
	}
	c.ready = true
	return nil
}

func (c *conn) applyQueries(ops []store.QueryOp) error {
	failed, err := c.h.store.ApplyQueries(c.group, c.client, ops)
	if err != nil {
		return err
	}
	if len(failed) > 0 {
		arr := make([]any, len(failed))
		for i, f := range failed {
			arr[i] = map[string]any{
				"error":   "app",
				"id":      f.Hash,
				"name":    f.Name,
				"message": f.Message,
			}
		}
		if err := c.sendJSON("transformError", arr); err != nil {
			return err
		}
	}
	c.ready = true
	c.h.Kick()
	return nil
}

func (c *conn) onPush(body json.RawMessage) error {
	var parsed struct {
		ClientGroupID string `json:"clientGroupID"`
		Mutations     []struct {
			Type      string  `json:"type"`
			ID        float64 `json:"id"`
			ClientID  string  `json:"clientID"`
			Name      string  `json:"name"`
			Args      []any   `json:"args"`
			Timestamp float64 `json:"timestamp"`
		} `json:"mutations"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return err
	}
	if parsed.ClientGroupID != "" && parsed.ClientGroupID != c.group {
		c.sendErr("InvalidPush", "push client group does not match the connection")
		return fmt.Errorf("client group mismatch")
	}
	muts := make([]store.Mutation, len(parsed.Mutations))
	for i, m := range parsed.Mutations {
		muts[i] = store.Mutation{
			Type:      m.Type,
			ID:        int64(m.ID),
			ClientID:  m.ClientID,
			Name:      m.Name,
			Args:      m.Args,
			Timestamp: int64(m.Timestamp),
		}
	}
	results, err := c.h.store.Push(c.group, muts)
	if err != nil {
		c.sendErr("MutationFailed", err.Error())
		return nil
	}
	wireResults := make([]any, len(results))
	for i, r := range results {
		wireResults[i] = map[string]any{
			"id":     map[string]any{"id": r.ID, "clientID": r.ClientID},
			"result": r.Result,
		}
	}
	if err := c.sendJSON("pushResponse", map[string]any{"mutations": wireResults}); err != nil {
		return err
	}
	c.h.Kick()
	return nil
}

func (c *conn) onPull(body json.RawMessage) error {
	var parsed struct {
		RequestID string `json:"requestID"`
	}
	_ = json.Unmarshal(body, &parsed)
	head, err := c.h.store.Head()
	if err != nil {
		return err
	}
	cookie, err := lexi.Encode(lexi.Version(head))
	if err != nil {
		return err
	}
	lmids, err := c.h.store.GroupLMIDs(c.group)
	if err != nil {
		return err
	}
	if lmids == nil {
		lmids = map[string]int64{}
	}
	return c.sendJSON("pull", map[string]any{
		"cookie":                cookie,
		"requestID":             parsed.RequestID,
		"lastMutationIDChanges": lmids,
	})
}

func (c *conn) onDelete(body json.RawMessage) error {
	var parsed struct {
		ClientIDs      []string `json:"clientIDs"`
		ClientGroupIDs []string `json:"clientGroupIDs"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return err
	}
	if err := c.h.store.DeleteClients(c.group, parsed.ClientIDs, parsed.ClientGroupIDs); err != nil {
		return err
	}
	return c.sendJSON("deleteClients", map[string]any{
		"clientIDs":      parsed.ClientIDs,
		"clientGroupIDs": parsed.ClientGroupIDs,
	})
}

func (c *conn) sync() {
	if !c.ready {
		return
	}
	plan, err := c.h.store.SyncFor(c.group, c.client, c.base)
	if err != nil {
		if err == store.ErrCookieAhead {
			_ = c.sendErr("InvalidConnectionRequestBaseCookie", err.Error())
			c.ws.Close(websocket.StatusPolicyViolation, "cookie")
			return
		}
		if !strings.Contains(err.Error(), "closed") {
			log.Printf("sync plan: %v", err)
		}
		return
	}
	if plan.Empty && c.authoritative && c.base == plan.Version {
		return
	}
	if err := c.writePoke(plan); err != nil {
		if !strings.Contains(err.Error(), "closed") {
			log.Printf("poke: %v", err)
		}
		c.ws.Close(websocket.StatusInternalError, "poke")
		return
	}
	c.h.NotePoke(c.pokeRows, c.pokeBytes)
	c.base = plan.Version
	c.version = plan.Version
	c.authoritative = true
	head, err := c.h.store.Head()
	if err == nil && head > c.version {
		c.sync()
	}
}

func (c *conn) writePoke(plan store.Plan) error {
	// One poke is pokeStart, then binary chunks, then pokeEnd. Hold the
	// send lock across all of them so a second poke cannot start in between.
	// Other downstream messages may still wait and go out before or after.
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	id := fmt.Sprintf("p%d", c.h.seq.Add(1))
	var base any
	if plan.BaseCookie != nil {
		base = *plan.BaseCookie
	}
	part := map[string]any{"pokeID": id}
	if len(plan.Rows) > 0 {
		rows := make([]any, 0, len(plan.Rows))
		for _, p := range plan.Rows {
			if p.Op == "del" {
				rows = append(rows, map[string]any{
					"op": "del", "tableName": p.Table, "id": map[string]any{"id": p.ID},
				})
			} else {
				rows = append(rows, map[string]any{
					"op": "put", "tableName": p.Table, "value": p.Row,
				})
			}
		}
		part["rowsPatch"] = rows
	}
	if len(plan.Got) > 0 {
		part["gotQueriesPatch"] = hashOps(plan.Got)
		part["desiredQueriesPatches"] = map[string]any{c.client: hashOps(plan.Desired)}
	}
	if len(plan.LMIDs) > 0 {
		part["lastMutationIDChanges"] = plan.LMIDs
	}
	if len(plan.Mutations) > 0 {
		mp := make([]any, len(plan.Mutations))
		for i, m := range plan.Mutations {
			mp[i] = map[string]any{
				"op": "put",
				"mutation": map[string]any{
					"id":     map[string]any{"id": m.ID, "clientID": m.ClientID},
					"result": m.Result,
				},
			}
		}
		part["mutationsPatch"] = mp
	}
	var parts []any
	if len(part) > 1 {
		parts = []any{part}
	}
	chunks, err := wire.EncodePokeParts(parts, wire.DefaultChunkBytes)
	if err != nil {
		return err
	}
	if err := c.writeJSON(map[string]any{
		"pokeID":     id,
		"baseCookie": base,
		"timestamp":  time.Now().UnixMilli(),
	}, "pokeStart"); err != nil {
		return err
	}
	for _, ch := range chunks {
		if err := c.writeBin(ch); err != nil {
			return err
		}
	}
	if err := c.writeJSON(map[string]any{"pokeID": id, "cookie": plan.Cookie}, "pokeEnd"); err != nil {
		return err
	}
	nbytes := 0
	for _, ch := range chunks {
		nbytes += len(ch)
	}
	c.pokeRows = len(plan.Rows)
	c.pokeBytes = nbytes
	return nil
}

func hashOps(in []store.HashPatch) []any {
	out := make([]any, len(in))
	for i, h := range in {
		if h.Op == "del" {
			out[i] = map[string]any{"op": "del", "hash": h.Hash}
			continue
		}
		op := map[string]any{"op": "put", "hash": h.Hash}
		if h.TTL != 0 {
			op["ttl"] = h.TTL
		}
		out[i] = op
	}
	return out
}

func (c *conn) sendErr(kind, msg string) error {
	return c.sendJSON("error", map[string]any{
		"kind":    kind,
		"message": msg,
		"origin":  "server",
	})
}

// sendOverload asks the client to wait and retry. maxBackoffMs caps the
// client's 5s default so a paused server is polled about twice a second.
func (c *conn) sendOverload() error {
	return c.sendJSON("error", map[string]any{
		"kind":         "ServerOverloaded",
		"message":      "sync is paused",
		"maxBackoffMs": 500,
		// Backoff errors are only valid with this origin. The client treats
		// a missing origin as fatal and stops retrying.
		"origin": "zeroCache",
	})
}

func (h *Hub) rejectPaused(w http.ResponseWriter, r *http.Request) {
	proto := r.Header.Get("Sec-WebSocket-Protocol")
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{proto},
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionDisabled,
	})
	if err != nil {
		return
	}
	defer ws.Close(websocket.StatusGoingAway, "paused")
	raw, err := wire.Downstream("error", map[string]any{
		"kind":         "ServerOverloaded",
		"message":      "sync is paused",
		"maxBackoffMs": 500,
		"origin":       "zeroCache",
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	_ = ws.Write(ctx, websocket.MessageText, raw)
}

func (c *conn) sendJSON(typ string, body any) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.writeJSON(body, typ)
}

func (c *conn) writeJSON(body any, typ string) error {
	raw, err := wire.Downstream(typ, body)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return c.ws.Write(ctx, websocket.MessageText, raw)
}

func (c *conn) writeBin(b []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return c.ws.Write(ctx, websocket.MessageBinary, b)
}

var errAlreadySent = fmt.Errorf("protocol error already sent")

func checkSchema(raw json.RawMessage) error {
	var schema struct {
		Tables map[string]struct {
			Columns map[string]struct {
				Type string `json:"type"`
			} `json:"columns"`
			PrimaryKey []string `json:"primaryKey"`
		} `json:"tables"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		return err
	}
	need := map[string][]string{
		"author":  {"id", "name"},
		"channel": {"id", "name"},
		"message": {"id", "channelID", "authorID", "body", "createdAt"},
	}
	for table, cols := range need {
		t, ok := schema.Tables[table]
		if !ok {
			return fmt.Errorf("client schema is missing table %s", table)
		}
		if len(t.PrimaryKey) != 1 || t.PrimaryKey[0] != "id" {
			return fmt.Errorf("table %s must use primary key id", table)
		}
		for _, col := range cols {
			if _, ok := t.Columns[col]; !ok {
				return fmt.Errorf("table %s is missing column %s", table, col)
			}
		}
		if table == "message" && t.Columns["createdAt"].Type != "number" {
			return fmt.Errorf("message.createdAt must be a number")
		}
	}
	return nil
}
