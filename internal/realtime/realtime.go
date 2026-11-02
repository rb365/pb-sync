// Package realtime speaks the Instant session protocol over a WebSocket.
// The vendored client (Reactor.js) is the spec: init, add-query, remove-query,
// and transact, plus refresh-ok when a commit touches a subscribed query.
package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/vassili/instant-pb/internal/id"
	"github.com/vassili/instant-pb/internal/perm"
	"github.com/vassili/instant-pb/internal/store"
)

// Hub owns websocket sessions for one store.
type Hub struct {
	store *store.Store
	perm  perm.Checker

	txMu sync.Mutex // commit then fanout, so refreshes stay in tx order

	mu       sync.Mutex
	sessions map[string]*Session
	blocked  map[string]bool
}

// Session is one browser (or test) socket.
type Session struct {
	ID    string
	AppID string

	conn   *websocket.Conn
	authed bool

	mu     sync.Mutex
	subs   map[string]sub
	queue  [][]byte
	notify chan struct{}
	done   chan struct{}
	closed bool
	once   sync.Once
}

type sub struct {
	raw []byte
}

// New builds a hub. A nil checker allows every operation.
func New(st *store.Store, checker perm.Checker) *Hub {
	if checker == nil {
		checker = perm.AllowAll{}
	}
	return &Hub{
		store:    st,
		perm:     checker,
		sessions: map[string]*Session{},
		blocked:  map[string]bool{},
	}
}

// Session is the GET /runtime/session websocket handler.
func (h *Hub) Session(w http.ResponseWriter, r *http.Request) {
	appID := r.URL.Query().Get("app_id")
	if !id.Valid(appID) {
		http.Error(w, "app_id must be a UUID", http.StatusBadRequest)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionDisabled,
	})
	if err != nil {
		log.Printf("instant: websocket accept: %v", err)
		return
	}
	conn.SetReadLimit(8 << 20)

	if h.isBlocked(appID) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":"gated"}`))
		cancel()
		_ = conn.Close(websocket.StatusPolicyViolation, "gated")
		return
	}

	s := &Session{
		ID:     id.New(),
		AppID:  appID,
		conn:   conn,
		subs:   map[string]sub{},
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	h.add(s)
	go s.writeLoop()
	defer h.remove(s.ID)
	defer s.close()

	ctx := context.Background()
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		h.onMessage(s, data)
	}
}

// Health answers after SQLite does. Cold start is measured against this route.
func (h *Hub) Health(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		cors(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := h.store.Ping(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// SignInGuest implements POST /runtime/auth/sign_in_guest.
// Guest users are app_users rows. They are not written as $users triples.
func (h *Hub) SignInGuest(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		cors(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	var body map[string]any
	if err := decodeBody(r, &body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"message": err.Error()})
		return
	}
	appID, _ := body["app-id"].(string)
	if appID == "" {
		appID, _ = body["app_id"].(string)
	}
	email, _ := body["email"].(string)
	user, err := h.store.CreateGuest(appID, email)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"message": err.Error(), "type": "validation-failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": user.ClientJSON()})
}

// VerifyRefreshToken implements POST /runtime/auth/verify_refresh_token.
func (h *Hub) VerifyRefreshToken(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		cors(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	var body map[string]any
	if err := decodeBody(r, &body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"message": err.Error()})
		return
	}
	appID, _ := body["app-id"].(string)
	if appID == "" {
		appID, _ = body["app_id"].(string)
	}
	token, _ := body["refresh-token"].(string)
	if token == "" {
		token, _ = body["refresh_token"].(string)
	}
	user, err := h.store.UserByToken(appID, token)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"type":    "record-not-found",
			"message": "refresh token not found",
			"hint":    map[string]any{"record-type": "app-user"},
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": user.ClientJSON()})
}

// SignOut implements POST /runtime/signout. The client sends snake_case keys.
func (h *Hub) SignOut(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		cors(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	var body map[string]any
	_ = decodeBody(r, &body)
	if body == nil {
		body = map[string]any{}
	}
	appID, _ := body["app_id"].(string)
	if appID == "" {
		appID, _ = body["app-id"].(string)
	}
	token, _ := body["refresh_token"].(string)
	if token == "" {
		token, _ = body["refresh-token"].(string)
	}
	if appID != "" && token != "" {
		_ = h.store.DeleteToken(appID, token)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// DebugGate rejects new sockets for an app without closing sockets already open.
// Enabled only when INSTANT_PB_DEBUG=1, checked on each request.
func (h *Hub) DebugGate(w http.ResponseWriter, r *http.Request) {
	if os.Getenv("INSTANT_PB_DEBUG") != "1" {
		http.NotFound(w, r)
		return
	}
	var body struct {
		AppID  string `json:"app-id"`
		Accept *bool  `json:"accept"`
	}
	if err := decodeBody(r, &body); err != nil || !id.Valid(body.AppID) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"message": "app-id required"})
		return
	}
	h.mu.Lock()
	if body.Accept != nil && !*body.Accept {
		h.blocked[body.AppID] = true
	} else {
		delete(h.blocked, body.AppID)
	}
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// DebugClose drops one session, or every session for an app.
func (h *Hub) DebugClose(w http.ResponseWriter, r *http.Request) {
	if os.Getenv("INSTANT_PB_DEBUG") != "1" {
		http.NotFound(w, r)
		return
	}
	var body struct {
		SessionID string `json:"session-id"`
		AppID     string `json:"app-id"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"message": err.Error()})
		return
	}
	h.mu.Lock()
	var list []*Session
	if body.SessionID != "" {
		if s := h.sessions[body.SessionID]; s != nil {
			list = append(list, s)
		}
	}
	if body.AppID != "" {
		for _, s := range h.sessions {
			if s.AppID == body.AppID {
				list = append(list, s)
			}
		}
	}
	h.mu.Unlock()
	for _, s := range list {
		s.close()
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "closed": len(list)})
}

func (h *Hub) isBlocked(appID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.blocked[appID]
}

func (h *Hub) add(s *Session) {
	h.mu.Lock()
	h.sessions[s.ID] = s
	h.mu.Unlock()
}

func (h *Hub) remove(id string) {
	h.mu.Lock()
	delete(h.sessions, id)
	h.mu.Unlock()
}

func (h *Hub) onMessage(s *Session, data []byte) {
	var msg map[string]json.RawMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		h.writeError(s, nil, 400, "validation-failed", "message is not JSON", nil)
		return
	}
	op := rawString(msg, "op")
	switch op {
	case "init":
		h.onInit(s, msg)
	case "add-query":
		h.onAddQuery(s, msg)
	case "remove-query":
		h.onRemoveQuery(s, msg)
	case "transact":
		h.onTransact(s, msg)
	default:
		h.writeError(s, msg, 400, "not-supported", "op "+op+" is not implemented", map[string]any{"op": op})
	}
}

func (h *Hub) onInit(s *Session, msg map[string]json.RawMessage) {
	appID := rawString(msg, "app-id")
	if appID == "" {
		appID = s.AppID
	}
	if !id.Valid(appID) || (s.AppID != "" && appID != s.AppID) {
		h.writeError(s, msg, 400, "validation-failed", "app-id does not match this socket", nil)
		return
	}
	// AppID is fixed when the socket is accepted. Writing it again races with
	// fanout, which reads AppID from other goroutines.
	if err := h.store.EnsureApp(appID); err != nil {
		h.fail(s, msg, err)
		return
	}
	var user any
	if token := rawString(msg, "refresh-token"); token != "" {
		u, err := h.store.UserByToken(appID, token)
		if err != nil {
			h.writeError(s, msg, 400, "record-not-found", "refresh token not found", map[string]any{"record-type": "app-user"})
			return
		}
		user = u.ClientJSON()
	}
	attrs, err := h.store.ClientAttrs(appID)
	if err != nil {
		h.fail(s, msg, err)
		return
	}
	s.authed = true
	s.enqueue(mustJSON(map[string]any{
		"op":              "init-ok",
		"session-id":      s.ID,
		"client-event-id": rawString(msg, "client-event-id"),
		"auth": map[string]any{
			"app":  map[string]any{"id": appID},
			"user": user,
		},
		"attrs":      attrs,
		"app-status": map[string]any{"status": "active"},
	}))
}

func (h *Hub) onAddQuery(s *Session, msg map[string]json.RawMessage) {
	if !s.authed {
		h.writeError(s, msg, 400, "validation-failed", "send init before add-query", nil)
		return
	}
	q := msg["q"]
	if len(q) == 0 {
		h.writeError(s, msg, 400, "validation-failed", "add-query requires q", nil)
		return
	}
	canon, err := store.CanonicalQuery(q)
	if err != nil {
		h.fail(s, msg, err)
		return
	}
	if err := h.perm.CheckQuery(s.AppID, q); err != nil {
		h.fail(s, msg, err)
		return
	}
	// Hold txMu across the snapshot and the subscribe. Otherwise a commit can
	// fan out after the query ran and before the subscription is visible, and
	// the client is left with a stale add-query-ok and no refresh.
	h.txMu.Lock()
	defer h.txMu.Unlock()

	s.mu.Lock()
	_, exists := s.subs[canon]
	s.mu.Unlock()
	if exists {
		s.enqueue(mustJSON(map[string]any{
			"op":              "add-query-exists",
			"q":               json.RawMessage(q),
			"client-event-id": rawString(msg, "client-event-id"),
		}))
		return
	}
	res, err := h.store.Query(s.AppID, q)
	if err != nil {
		h.fail(s, msg, err)
		return
	}
	s.mu.Lock()
	if _, exists := s.subs[canon]; !exists {
		s.subs[canon] = sub{raw: append([]byte(nil), q...)}
	}
	s.mu.Unlock()
	s.enqueue(mustJSON(map[string]any{
		"op":              "add-query-ok",
		"q":               json.RawMessage(append([]byte(nil), q...)),
		"result":          res.Wire,
		"processed-tx-id": res.TxID,
		"client-event-id": rawString(msg, "client-event-id"),
	}))
}

func (h *Hub) onRemoveQuery(s *Session, msg map[string]json.RawMessage) {
	q := msg["q"]
	if canon, err := store.CanonicalQuery(q); err == nil {
		s.mu.Lock()
		delete(s.subs, canon)
		s.mu.Unlock()
	}
	s.enqueue(mustJSON(map[string]any{
		"op":              "remove-query-ok",
		"q":               json.RawMessage(q),
		"client-event-id": rawString(msg, "client-event-id"),
	}))
}

func (h *Hub) onTransact(s *Session, msg map[string]json.RawMessage) {
	if !s.authed {
		h.writeError(s, msg, 400, "validation-failed", "send init before transact", nil)
		return
	}
	h.txMu.Lock()
	defer h.txMu.Unlock()

	steps := msg["tx-steps"]
	if err := h.perm.CheckTransact(s.AppID, steps); err != nil {
		h.fail(s, msg, err)
		return
	}
	res, err := h.store.TransactJSON(s.AppID, steps)
	if err != nil {
		h.fail(s, msg, err)
		return
	}
	s.enqueue(mustJSON(map[string]any{
		"op":              "transact-ok",
		"tx-id":           res.TxID,
		"client-event-id": rawString(msg, "client-event-id"),
	}))
	h.fanout(s.AppID, res.TxID, res.Touched, res.AttrsChanged)
}

func (h *Hub) fanout(appID string, txID int64, touched map[string]struct{}, attrsChanged bool) {
	h.mu.Lock()
	sessions := make([]*Session, 0, len(h.sessions))
	for _, s := range h.sessions {
		if s.AppID == appID {
			sessions = append(sessions, s)
		}
	}
	h.mu.Unlock()

	var attrs []any
	if attrsChanged {
		var err error
		attrs, err = h.store.ClientAttrs(appID)
		if err != nil {
			log.Printf("instant: attrs: %v", err)
			return
		}
	}
	for _, s := range sessions {
		s.mu.Lock()
		subs := make([][]byte, 0, len(s.subs))
		for _, sub := range s.subs {
			subs = append(subs, sub.raw)
		}
		s.mu.Unlock()

		comps := make([]any, 0, len(subs))
		for _, raw := range subs {
			if !attrsChanged {
				hit, err := h.store.Touches(appID, raw, touched)
				if err != nil {
					log.Printf("instant: touches: %v", err)
					continue
				}
				if !hit {
					continue
				}
			}
			res, err := h.store.Query(appID, raw)
			if err != nil {
				log.Printf("instant: refresh query: %v", err)
				continue
			}
			comps = append(comps, map[string]any{
				"instaql-query":  json.RawMessage(append([]byte(nil), raw...)),
				"instaql-result": res.Wire,
			})
		}
		if len(comps) == 0 {
			continue
		}
		payload := map[string]any{
			"op":              "refresh-ok",
			"processed-tx-id": txID,
			"computations":    comps,
		}
		if attrsChanged {
			payload["attrs"] = attrs
		}
		s.enqueue(mustJSON(payload))
	}
}

func (h *Hub) fail(s *Session, msg map[string]json.RawMessage, err error) {
	var se *store.Error
	if errors.As(err, &se) {
		status := se.Status
		if status == 0 {
			status = 400
		}
		h.writeError(s, msg, status, se.Type, se.Message, se.Hint)
		return
	}
	log.Printf("instant: %v", err)
	h.writeError(s, msg, 500, "error", err.Error(), nil)
}

func (h *Hub) writeError(s *Session, msg map[string]json.RawMessage, status int, typ, message string, hint map[string]any) {
	payload := map[string]any{
		"op":      "error",
		"status":  status,
		"type":    typ,
		"message": message,
	}
	if hint != nil {
		payload["hint"] = hint
	}
	if id := rawString(msg, "client-event-id"); id != "" {
		payload["client-event-id"] = id
	}
	if msg != nil {
		payload["original-event"] = msg
	}
	s.enqueue(mustJSON(payload))
}

func (s *Session) enqueue(b []byte) {
	if len(b) == 0 {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.queue = append(s.queue, b)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *Session) writeLoop() {
	for {
		select {
		case <-s.done:
			_ = s.drain()
			return
		case <-s.notify:
			if err := s.drain(); err != nil {
				s.close()
				return
			}
		}
	}
}

func (s *Session) drain() error {
	for {
		s.mu.Lock()
		if len(s.queue) == 0 {
			s.mu.Unlock()
			return nil
		}
		b := s.queue[0]
		s.queue[0] = nil
		s.queue = s.queue[1:]
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := s.conn.Write(ctx, websocket.MessageText, b)
		cancel()
		if err != nil {
			return err
		}
	}
}

func (s *Session) close() {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		close(s.done)
		_ = s.conn.Close(websocket.StatusGoingAway, "bye")
	})
}

func rawString(msg map[string]json.RawMessage, key string) string {
	if msg == nil {
		return ""
	}
	raw, ok := msg[key]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

func mustJSON(v any) []byte {
	var buf []byte
	var err error
	buf, err = marshal(v)
	if err != nil {
		log.Printf("instant: marshal: %v", err)
		return nil
	}
	return buf
}

func marshal(v any) ([]byte, error) {
	var b []byte
	encBuf := &sliceWriter{}
	enc := json.NewEncoder(encBuf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b = encBuf.b
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return b, nil
}

type sliceWriter struct{ b []byte }

func (w *sliceWriter) Write(p []byte) (int, error) {
	w.b = append(w.b, p...)
	return len(p), nil
}

func cors(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Headers", "*")
	h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	h.Set("Access-Control-Max-Age", "86400")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	cors(w)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func decodeBody(r *http.Request, dest any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(dest); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// About is a plain-text banner for the process root under /_instant.
func (h *Hub) About(w http.ResponseWriter, r *http.Request) {
	cors(w)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "instant-pb is running.\nHealth: /_instant/health\nSession: /runtime/session\n")
}
