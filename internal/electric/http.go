package electric

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/pocketbase/pocketbase/core"
)

const (
	headerOffset   = "electric-offset"
	headerHandle   = "electric-handle"
	headerSchema   = "electric-schema"
	headerCursor   = "electric-cursor"
	headerUpToDate = "electric-up-to-date"
	headerSnapshot = "electric-snapshot"
	exposeHeaders  = "electric-offset, electric-handle, electric-schema, electric-cursor, electric-up-to-date, electric-snapshot, etag"
	cacheShort     = "public, max-age=5, stale-while-revalidate=5"
	cacheLong      = "public, max-age=604800, stale-while-revalidate=86400"
	maxSubsetBody  = 1 << 20
	sseKeepAlive   = 21 * time.Second
)

// Handler serves GET, POST, and DELETE /v1/shape without the PocketBase router.
// Tests use this directly. Bind registers the same handler on the app router.
func (s *Service) Handler(app core.App) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/shape" {
			http.NotFound(w, r)
			return
		}
		s.ServeHTTP(w, r, app)
	})
}

// ServeHTTP implements the Electric shape HTTP API.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request, app core.App) {
	w.Header().Set("Access-Control-Expose-Headers", exposeHeaders)
	w.Header().Add("Vary", "Accept")

	switch r.Method {
	case http.MethodGet:
		s.serveGet(w, r, app)
	case http.MethodPost:
		s.servePost(w, r, app)
	case http.MethodDelete:
		s.serveDelete(w, r, app)
	case http.MethodOptions:
		w.WriteHeader(http.StatusNoContent)
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Service) serveDelete(w http.ResponseWriter, r *http.Request, app core.App) {
	def, handle, err := definitionFromQuery(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if err := s.Invalidate(app, def, handle); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (s *Service) servePost(w http.ResponseWriter, r *http.Request, app core.App) {
	body, err := decodeSubsetBody(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	s.serveSubset(w, r, app, body)
}

func (s *Service) serveGet(w http.ResponseWriter, r *http.Request, app core.App) {
	if isSubsetQuery(r) {
		body, err := subsetFromQuery(r)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		s.serveSubset(w, r, app, body)
		return
	}
	if sseRequested(r) {
		if !queryBool(r, "live") {
			writeErr(w, http.StatusBadRequest, "live_sse requires live=true")
			return
		}
		s.serveSSE(w, r, app)
		return
	}
	s.serveShape(w, r, app)
}

type subsetRequest struct {
	Where   string
	Params  map[string]string
	OrderBy string
	Limit   int
	Offset  int
	HasLim  bool
}

func (s *Service) serveSubset(w http.ResponseWriter, r *http.Request, app core.App, sub subsetRequest) {
	def, handle, err := definitionFromQuery(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	off, err := ParseOffset(r.URL.Query().Get("offset"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if off.Kind == "pos" && handle == "" {
		writeErr(w, http.StatusBadRequest, "handle is required when offset is not -1 or now")
		return
	}
	sh, err := s.Ensure(app, def)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if resp, ok := handleMismatch(off, handle, sh); ok {
		writeMustRefetch(w, resp)
		return
	}
	limit := sub.Limit
	if !sub.HasLim {
		limit = 0
	}
	data, meta, end, err := s.Subset(app, sh, sub.Where, sub.Params, sub.OrderBy, limit, sub.Offset)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	// Reload in case Ensure rotated the handle while building the page.
	if fresh, ferr := loadShape(app, sh.ID); ferr == nil {
		sh = fresh
	}
	payload := map[string]any{"data": data, "metadata": meta}
	raw, err := json.Marshal(payload)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "encode subset")
		return
	}
	setShapeHeaders(w, sh.Handle, end, sh.SchemaJSON, true, "")
	w.Header().Set(headerSnapshot, "true")
	w.Header().Set(headerUpToDate, "")
	w.Header().Set("Cache-Control", cacheShort)
	w.Header().Set("ETag", etag(sh.Handle, "subset", end))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *Service) serveShape(w http.ResponseWriter, r *http.Request, app core.App) {
	def, handle, err := definitionFromQuery(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	off, err := ParseOffset(r.URL.Query().Get("offset"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if off.Kind == "pos" && handle == "" {
		writeErr(w, http.StatusBadRequest, "handle is required when offset is not -1 or now")
		return
	}
	live := queryBool(r, "live")
	sh, err := s.Ensure(app, def)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if resp, ok := handleMismatch(off, handle, sh); ok {
		writeMustRefetch(w, resp)
		return
	}

	deadline := time.Now().Add(s.liveWait())
	var entries []logEntry
	var more bool
	for {
		if r.Context().Err() != nil {
			return
		}
		fresh, ferr := loadShape(app, sh.ID)
		if ferr != nil {
			writeAPIError(w, ferr)
			return
		}
		sh = fresh
		if resp, ok := handleMismatch(off, handle, sh); ok {
			writeMustRefetch(w, resp)
			return
		}
		if off.Kind == "now" {
			entries = nil
			more = false
			break
		}
		armed := s.Hub.arm()
		entries, more, err = s.readLog(app, sh.ID, afterTx(off), s.chunkRows())
		if err != nil {
			writeAPIError(w, err)
			return
		}
		if len(entries) > 0 || !live {
			break
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		if !s.Hub.wait(r.Context(), armed, remaining) {
			if r.Context().Err() != nil {
				return
			}
			if time.Until(deadline) <= 0 {
				break
			}
		}
	}
	if r.Context().Err() != nil {
		return
	}
	caughtUp := !more
	offset := responseOffset(off, entries, sh.endCursor())
	msgs := messagesFromLog(entries)
	if caughtUp {
		msgs = append(msgs, upToDateMessage(""))
	}
	raw, err := json.Marshal(msgs)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "encode shape")
		return
	}
	cursor := ""
	if live {
		cursor = s.NextCursor()
	}
	setShapeHeaders(w, sh.Handle, offset, sh.SchemaJSON, true, cursor)
	if caughtUp {
		w.Header().Set(headerUpToDate, "")
		w.Header().Set("Cache-Control", cacheShort)
	} else {
		w.Header().Set("Cache-Control", cacheLong)
	}
	w.Header().Set("ETag", etag(sh.Handle, off.Raw, offset))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *Service) serveSSE(w http.ResponseWriter, r *http.Request, app core.App) {
	def, handle, err := definitionFromQuery(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	off, err := ParseOffset(r.URL.Query().Get("offset"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if off.Kind == "pos" && handle == "" {
		writeErr(w, http.StatusBadRequest, "handle is required when offset is not -1 or now")
		return
	}
	sh, err := s.Ensure(app, def)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if resp, ok := handleMismatch(off, handle, sh); ok {
		writeMustRefetch(w, resp)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming is not supported")
		return
	}

	offset := responseOffset(off, nil, sh.endCursor())
	setShapeHeaders(w, sh.Handle, offset, sh.SchemaJSON, true, s.NextCursor())
	w.Header().Set(headerUpToDate, "")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	pos := off
	if pos.Kind == "now" {
		writeSSE(w, flusher, upToDateMessage(txOf(sh.endCursor())))
		pos = Offset{Kind: "pos", Tx: txNum(sh.endCursor()), Op: 0, Raw: sh.endCursor()}
	}

	for {
		if r.Context().Err() != nil {
			return
		}
		fresh, ferr := loadShape(app, sh.ID)
		if ferr != nil {
			return
		}
		if fresh.Handle != sh.Handle && pos.Kind == "pos" {
			writeSSE(w, flusher, map[string]any{
				"headers": map[string]any{"control": "must-refetch"},
			})
			return
		}
		sh = fresh
		armed := s.Hub.arm()
		entries, more, err := s.readLog(app, sh.ID, afterTx(pos), s.chunkRows())
		if err != nil {
			return
		}
		for _, entry := range entries {
			writeSSE(w, flusher, messageFromEntry(entry))
			pos = Offset{Kind: "pos", Tx: entry.Tx, Op: 0, Raw: FormatPos(entry.Tx)}
		}
		if len(entries) > 0 {
			// The TypeScript client only applies an SSE batch when it sees
			// up-to-date, and it advances the offset from global_last_seen_lsn.
			writeSSE(w, flusher, upToDateMessage(strconv.FormatInt(pos.Tx, 10)))
			if more {
				continue
			}
		}
		if !s.Hub.wait(r.Context(), armed, sseKeepAlive) {
			if r.Context().Err() != nil {
				return
			}
			_, _ = io.WriteString(w, ": keep-alive\n\n")
			flusher.Flush()
		}
	}
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, msg any) {
	raw, err := json.Marshal(msg)
	if err != nil {
		return
	}
	_, _ = io.WriteString(w, "data: ")
	_, _ = w.Write(raw)
	_, _ = io.WriteString(w, "\n\n")
	flusher.Flush()
}

func setShapeHeaders(w http.ResponseWriter, handle, offset, schema string, withSchema bool, cursor string) {
	w.Header().Set(headerOffset, offset)
	w.Header().Set(headerHandle, handle)
	if withSchema && schema != "" {
		w.Header().Set(headerSchema, schema)
	}
	if cursor != "" {
		w.Header().Set(headerCursor, cursor)
	}
}

func etag(handle, start, end string) string {
	return `"` + handle + ":" + start + ":" + end + `"`
}

func responseOffset(req Offset, entries []logEntry, end string) string {
	if len(entries) > 0 {
		return FormatPos(entries[len(entries)-1].Tx)
	}
	if req.Kind == "start" || req.Kind == "now" {
		if end == "" {
			return "0_0"
		}
		return end
	}
	if req.Raw != "" {
		return req.Raw
	}
	return end
}

func afterTx(off Offset) int64 {
	switch off.Kind {
	case "start":
		return -1
	case "now":
		return int64(^uint64(0) >> 1)
	default:
		return off.Tx
	}
}

func handleMismatch(off Offset, handle string, sh *Shape) (string, bool) {
	if off.Kind != "pos" {
		return "", false
	}
	if handle == "" {
		return "", false
	}
	if handle != sh.Handle {
		return sh.Handle, true
	}
	if sh.MinTx > 0 && off.Tx < sh.MinTx {
		return sh.Handle, true
	}
	return "", false
}

func messagesFromLog(entries []logEntry) []any {
	out := make([]any, 0, len(entries)+1)
	for _, e := range entries {
		out = append(out, messageFromEntry(e))
	}
	return out
}

func messageFromEntry(e logEntry) map[string]any {
	msg := map[string]any{
		"headers": map[string]any{
			"operation":   e.Op,
			"lsn":         strconv.FormatInt(e.Tx, 10),
			"op_position": 0,
		},
		"key":   e.Key,
		"value": json.RawMessage(nonEmptyJSON(e.Value)),
	}
	if e.OldValue != "" && e.OldValue != "null" {
		msg["old_value"] = json.RawMessage(e.OldValue)
	}
	return msg
}

func upToDateMessage(lsn string) map[string]any {
	h := map[string]any{"control": "up-to-date"}
	if lsn != "" {
		h["global_last_seen_lsn"] = lsn
	}
	return map[string]any{"headers": h}
}

func nonEmptyJSON(s string) string {
	if s == "" {
		return "{}"
	}
	return s
}

func txOf(end string) string {
	n := txNum(end)
	if n < 0 {
		return "0"
	}
	return strconv.FormatInt(n, 10)
}

func txNum(end string) int64 {
	raw := strings.TrimSuffix(end, "_0")
	if i := strings.IndexByte(raw, '_'); i >= 0 {
		raw = raw[:i]
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func writeMustRefetch(w http.ResponseWriter, handle string) {
	w.Header().Set(headerHandle, handle)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusConflict)
	_, _ = w.Write([]byte(`[{"headers":{"control":"must-refetch"}}]`))
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"message": msg})
}

func writeAPIError(w http.ResponseWriter, err error) {
	var se *statusError
	if errors.As(err, &se) {
		if se.status == http.StatusConflict {
			writeMustRefetch(w, se.handle)
			return
		}
		writeErr(w, se.status, se.msg)
		return
	}
	writeErr(w, http.StatusInternalServerError, err.Error())
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func definitionFromQuery(r *http.Request) (Definition, string, error) {
	q := r.URL.Query()
	table := normalizeTable(q.Get("table"))
	if table == "" {
		return Definition{}, "", badRequest("table is required")
	}
	if q.Get("offset") == "" && r.Method != http.MethodDelete {
		return Definition{}, "", badRequest("offset is required")
	}
	cols, err := ParseColumns(q.Get("columns"))
	if err != nil {
		return Definition{}, "", badRequest(err.Error())
	}
	params := map[string]string{}
	for key, values := range q {
		if !strings.HasPrefix(key, "params[") || !strings.HasSuffix(key, "]") || len(values) == 0 {
			continue
		}
		name := key[len("params[") : len(key)-1]
		params[name] = values[0]
	}
	if raw := q.Get("params"); raw != "" && len(params) == 0 {
		parsed, err := parseParamObject(json.RawMessage(raw))
		if err != nil {
			return Definition{}, "", badRequest("invalid params")
		}
		params = parsed
	}
	def := Definition{
		Table:   table,
		Where:   q.Get("where"),
		Params:  params,
		Columns: cols,
		Replica: strings.ToLower(q.Get("replica")),
		LogMode: strings.ToLower(q.Get("log")),
	}
	return def, q.Get("handle"), nil
}

func normalizeTable(name string) string {
	name = strings.TrimSpace(name)
	name = strings.Trim(name, `"`)
	lower := strings.ToLower(name)
	for _, prefix := range []string{"public.", "main."} {
		if strings.HasPrefix(lower, prefix) {
			name = name[len(prefix):]
			name = strings.Trim(name, `"`)
			break
		}
	}
	return name
}

func isSubsetQuery(r *http.Request) bool {
	q := r.URL.Query()
	for _, key := range []string{"subset__where", "subset__limit", "subset__offset", "subset__order_by", "subset__params"} {
		if q.Has(key) {
			return true
		}
	}
	return false
}

func subsetFromQuery(r *http.Request) (subsetRequest, error) {
	q := r.URL.Query()
	sub := subsetRequest{Where: q.Get("subset__where"), OrderBy: q.Get("subset__order_by"), Params: map[string]string{}}
	if raw := q.Get("subset__limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return sub, badRequest("invalid subset__limit")
		}
		sub.Limit = n
		sub.HasLim = true
	}
	if raw := q.Get("subset__offset"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return sub, badRequest("invalid subset__offset")
		}
		sub.Offset = n
	}
	if raw := q.Get("subset__params"); raw != "" {
		params, err := parseParamObject(json.RawMessage(raw))
		if err != nil {
			return sub, badRequest("invalid subset__params")
		}
		sub.Params = params
	}
	return sub, nil
}

func decodeSubsetBody(r *http.Request) (subsetRequest, error) {
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxSubsetBody+1))
	if err != nil {
		return subsetRequest{}, badRequest("invalid subset body")
	}
	if len(raw) > maxSubsetBody {
		return subsetRequest{}, &statusError{status: http.StatusRequestEntityTooLarge, msg: "subset body is too large"}
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return subsetRequest{Params: map[string]string{}}, nil
	}
	var body struct {
		Where   string          `json:"where"`
		Params  json.RawMessage `json:"params"`
		OrderBy string          `json:"order_by"`
		Limit   *int            `json:"limit"`
		Offset  *int            `json:"offset"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return subsetRequest{}, badRequest("invalid subset body")
	}
	sub := subsetRequest{Where: body.Where, OrderBy: body.OrderBy, Params: map[string]string{}}
	if len(body.Params) > 0 && string(body.Params) != "null" {
		params, err := parseParamObject(body.Params)
		if err != nil {
			return sub, badRequest("invalid subset params")
		}
		sub.Params = params
	}
	if body.Limit != nil {
		if *body.Limit < 0 {
			return sub, badRequest("invalid subset limit")
		}
		sub.Limit = *body.Limit
		sub.HasLim = true
	}
	if body.Offset != nil {
		if *body.Offset < 0 {
			return sub, badRequest("invalid subset offset")
		}
		sub.Offset = *body.Offset
	}
	return sub, nil
}

func parseParamObject(raw json.RawMessage) (map[string]string, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		switch t := v.(type) {
		case string:
			out[k] = t
		case nil:
			out[k] = ""
		default:
			b, err := json.Marshal(t)
			if err != nil {
				return nil, err
			}
			out[k] = strings.Trim(string(b), `"`)
		}
	}
	return out, nil
}

func queryBool(r *http.Request, key string) bool {
	switch strings.ToLower(r.URL.Query().Get(key)) {
	case "1", "t", "true", "yes":
		return true
	default:
		return false
	}
}

func sseRequested(r *http.Request) bool {
	return queryBool(r, "live_sse") || queryBool(r, "experimental_live_sse")
}
