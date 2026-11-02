package electric

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/core"

	_ "github.com/pocketbase/pocketbase/migrations"
)

func newTestApp(t *testing.T) core.App {
	t.Helper()
	app := core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir()})
	if err := app.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := app.RunAllMigrations(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.ResetBootstrapState() })
	return app
}

func newItemsApp(t *testing.T) (core.App, *Service) {
	t.Helper()
	app := newTestApp(t)
	svc := NewService()
	if err := svc.EnsureTables(app); err != nil {
		t.Fatal(err)
	}
	Bind(app, svc)
	col := core.NewBaseCollection("items")
	col.Fields.Add(
		&core.TextField{Name: "title", Required: true},
		&core.TextField{Name: "status"},
		&core.BoolField{Name: "done"},
		&core.NumberField{Name: "priority", OnlyInt: true},
		&core.DateField{Name: "created"},
	)
	if err := app.Save(col); err != nil {
		t.Fatal(err)
	}
	return app, svc
}

func saveItem(t *testing.T, app core.App, id, title, status string, done bool, priority int, created string) {
	t.Helper()
	col, err := app.FindCollectionByNameOrId("items")
	if err != nil {
		t.Fatal(err)
	}
	rec := core.NewRecord(col)
	rec.Id = id
	rec.Set("title", title)
	rec.Set("status", status)
	rec.Set("done", done)
	rec.Set("priority", priority)
	if created != "" {
		rec.Set("created", created)
	}
	if err := app.Save(rec); err != nil {
		t.Fatal(err)
	}
}

func updateItem(t *testing.T, app core.App, id string, set func(*core.Record)) {
	t.Helper()
	rec, err := app.FindRecordById("items", id)
	if err != nil {
		t.Fatal(err)
	}
	set(rec)
	if err := app.Save(rec); err != nil {
		t.Fatal(err)
	}
}

func deleteItem(t *testing.T, app core.App, id string) {
	t.Helper()
	rec, err := app.FindRecordById("items", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Delete(rec); err != nil {
		t.Fatal(err)
	}
}

func shapeURL(q url.Values) string {
	if q.Get("table") == "" {
		q.Set("table", "items")
	}
	if q.Get("offset") == "" {
		q.Set("offset", "-1")
	}
	return "/v1/shape?" + q.Encode()
}

func doShape(t *testing.T, svc *Service, app core.App, rawURL string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, rawURL, nil)
	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, req, app)
	return rec
}

func decodeMsgs(t *testing.T, body string) []map[string]any {
	t.Helper()
	var msgs []map[string]any
	if err := json.Unmarshal([]byte(body), &msgs); err != nil {
		t.Fatalf("decode body %s: %v", body, err)
	}
	return msgs
}

func headersOf(msg map[string]any) map[string]any {
	h, _ := msg["headers"].(map[string]any)
	return h
}

func valueOf(msg map[string]any) map[string]any {
	v, _ := msg["value"].(map[string]any)
	return v
}

func TestSnapshotAndResume(t *testing.T) {
	app, svc := newItemsApp(t)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "first", "open", true, 2, "2026-01-01 00:00:00.000Z")
	saveItem(t, app, "bbbbbbbbbbbbbbb", "second", "closed", false, 9, "2026-01-02 00:00:00.000Z")

	res := doShape(t, svc, app, shapeURL(url.Values{}))
	if res.Code != 200 {
		t.Fatalf("status %d body %s", res.Code, res.Body.String())
	}
	if res.Header().Get("electric-handle") == "" || res.Header().Get("electric-offset") == "" {
		t.Fatalf("missing cursor headers: %v", res.Header())
	}
	if res.Header().Get("electric-schema") == "" {
		t.Fatal("missing electric-schema")
	}
	if _, ok := res.Header()["Electric-Up-To-Date"]; !ok {
		t.Fatal("missing electric-up-to-date")
	}
	if !strings.Contains(res.Header().Get("Cache-Control"), "max-age=5") {
		t.Fatalf("cache control %s", res.Header().Get("Cache-Control"))
	}
	msgs := decodeMsgs(t, res.Body.String())
	if len(msgs) != 3 {
		t.Fatalf("messages %#v", msgs)
	}
	if headersOf(msgs[0])["operation"] != "insert" || valueOf(msgs[0])["title"] != "first" {
		t.Fatalf("first message %#v", msgs[0])
	}
	if valueOf(msgs[0])["done"] != "t" || valueOf(msgs[1])["done"] != "f" {
		t.Fatalf("bool encoding %#v %#v", msgs[0], msgs[1])
	}
	if valueOf(msgs[0])["priority"] != "2" {
		t.Fatalf("priority %#v", valueOf(msgs[0])["priority"])
	}
	if headersOf(msgs[2])["control"] != "up-to-date" {
		t.Fatalf("tail %#v", msgs[2])
	}
	handle := res.Header().Get("electric-handle")
	offset := res.Header().Get("electric-offset")
	if offset == "-1" || offset == "" {
		t.Fatalf("offset stayed at %q", offset)
	}

	saveItem(t, app, "ccccccccccccccc", "third", "open", false, 1, "2026-01-03 00:00:00.000Z")
	res = doShape(t, svc, app, shapeURL(url.Values{"handle": {handle}, "offset": {offset}}))
	if res.Code != 200 {
		t.Fatalf("resume %d %s", res.Code, res.Body.String())
	}
	msgs = decodeMsgs(t, res.Body.String())
	if len(msgs) != 2 || valueOf(msgs[0])["title"] != "third" {
		t.Fatalf("resume messages %#v", msgs)
	}
	if res.Header().Get("electric-offset") == offset {
		t.Fatal("offset did not advance")
	}
}

func TestWhereColumnsAndPK(t *testing.T) {
	app, svc := newItemsApp(t)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "keep", "open", false, 1, "")
	saveItem(t, app, "bbbbbbbbbbbbbbb", "drop", "closed", false, 1, "")

	res := doShape(t, svc, app, shapeURL(url.Values{
		"where":     {"status = $1"},
		"params[1]": {"open"},
		"columns":   {"id,title"},
	}))
	if res.Code != 200 {
		t.Fatalf("status %d %s", res.Code, res.Body.String())
	}
	msgs := decodeMsgs(t, res.Body.String())
	if len(msgs) != 2 || valueOf(msgs[0])["title"] != "keep" {
		t.Fatalf("filtered %#v", msgs)
	}
	if _, ok := valueOf(msgs[0])["status"]; ok {
		t.Fatalf("column leaked %#v", valueOf(msgs[0]))
	}
	var schema map[string]any
	if err := json.Unmarshal([]byte(res.Header().Get("electric-schema")), &schema); err != nil {
		t.Fatal(err)
	}
	if _, ok := schema["title"]; !ok || len(schema) != 2 {
		t.Fatalf("schema %#v", schema)
	}

	res = doShape(t, svc, app, shapeURL(url.Values{"columns": {"title"}}))
	if res.Code != 400 {
		t.Fatalf("expected 400 for missing pk, got %d %s", res.Code, res.Body.String())
	}
}

func TestLivePollUnblocks(t *testing.T) {
	app, svc := newItemsApp(t)
	svc.LiveWait = 2 * time.Second
	res := doShape(t, svc, app, shapeURL(url.Values{}))
	handle := res.Header().Get("electric-handle")
	offset := res.Header().Get("electric-offset")

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		q := url.Values{"handle": {handle}, "offset": {offset}, "live": {"true"}}
		req := httptest.NewRequest(http.MethodGet, shapeURL(q), nil)
		rec := httptest.NewRecorder()
		svc.ServeHTTP(rec, req, app)
		done <- rec
	}()
	time.Sleep(80 * time.Millisecond)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "live", "open", false, 4, "")

	select {
	case rec := <-done:
		if rec.Code != 200 {
			t.Fatalf("live %d %s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("electric-cursor") == "" {
			t.Fatal("live response missing electric-cursor")
		}
		msgs := decodeMsgs(t, rec.Body.String())
		if len(msgs) != 2 || valueOf(msgs[0])["title"] != "live" {
			t.Fatalf("live messages %#v", msgs)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("live poll did not unblock")
	}
}

func TestMustRefetchAndDelete(t *testing.T) {
	app, svc := newItemsApp(t)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "one", "open", false, 1, "")
	res := doShape(t, svc, app, shapeURL(url.Values{}))
	handle := res.Header().Get("electric-handle")
	offset := res.Header().Get("electric-offset")

	res = doShape(t, svc, app, shapeURL(url.Values{"handle": {"nope"}, "offset": {offset}}))
	if res.Code != 409 {
		t.Fatalf("bad handle %d %s", res.Code, res.Body.String())
	}
	if res.Header().Get("electric-handle") != handle {
		t.Fatalf("409 handle %s", res.Header().Get("electric-handle"))
	}
	msgs := decodeMsgs(t, res.Body.String())
	if headersOf(msgs[0])["control"] != "must-refetch" {
		t.Fatalf("409 body %#v", msgs)
	}

	req := httptest.NewRequest(http.MethodDelete, shapeURL(url.Values{"handle": {handle}, "offset": {"-1"}}), nil)
	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, req, app)
	if rec.Code != 202 {
		t.Fatalf("delete %d %s", rec.Code, rec.Body.String())
	}
	res = doShape(t, svc, app, shapeURL(url.Values{"handle": {handle}, "offset": {offset}}))
	if res.Code != 409 {
		t.Fatalf("after delete %d %s", res.Code, res.Body.String())
	}
	if res.Header().Get("electric-handle") == handle {
		t.Fatal("handle was not rotated")
	}
}

func TestReplicaUpdateDeleteAndMoveOut(t *testing.T) {
	app, svc := newItemsApp(t)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "one", "open", false, 1, "")
	res := doShape(t, svc, app, shapeURL(url.Values{
		"where":     {"status = $1"},
		"params[1]": {"open"},
		"replica":   {"full"},
	}))
	handle := res.Header().Get("electric-handle")
	offset := res.Header().Get("electric-offset")

	updateItem(t, app, "aaaaaaaaaaaaaaa", func(rec *core.Record) {
		rec.Set("title", "renamed")
	})
	res = doShape(t, svc, app, shapeURL(url.Values{
		"where":     {"status = $1"},
		"params[1]": {"open"},
		"replica":   {"full"},
		"handle":    {handle},
		"offset":    {offset},
	}))
	msgs := decodeMsgs(t, res.Body.String())
	if headersOf(msgs[0])["operation"] != "update" {
		t.Fatalf("update %#v", msgs)
	}
	old, _ := msgs[0]["old_value"].(map[string]any)
	if old["title"] != "one" || valueOf(msgs[0])["title"] != "renamed" {
		t.Fatalf("old_value %#v", msgs[0])
	}
	offset = res.Header().Get("electric-offset")

	updateItem(t, app, "aaaaaaaaaaaaaaa", func(rec *core.Record) {
		rec.Set("status", "closed")
	})
	res = doShape(t, svc, app, shapeURL(url.Values{
		"where":     {"status = $1"},
		"params[1]": {"open"},
		"replica":   {"full"},
		"handle":    {handle},
		"offset":    {offset},
	}))
	msgs = decodeMsgs(t, res.Body.String())
	if headersOf(msgs[0])["operation"] != "delete" {
		t.Fatalf("move-out %#v", msgs)
	}
	offset = res.Header().Get("electric-offset")

	deleteItem(t, app, "aaaaaaaaaaaaaaa")
	// The row already left the shape, so the delete is a no-op for this where.
	res = doShape(t, svc, app, shapeURL(url.Values{
		"where":     {"status = $1"},
		"params[1]": {"open"},
		"replica":   {"full"},
		"handle":    {handle},
		"offset":    {offset},
	}))
	msgs = decodeMsgs(t, res.Body.String())
	if len(msgs) != 1 || headersOf(msgs[0])["control"] != "up-to-date" {
		t.Fatalf("expected no-op delete, %#v", msgs)
	}
}

func TestOffsetNowAndChangesOnly(t *testing.T) {
	app, svc := newItemsApp(t)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "old", "open", false, 1, "")

	res := doShape(t, svc, app, shapeURL(url.Values{"log": {"changes_only"}}))
	msgs := decodeMsgs(t, res.Body.String())
	if len(msgs) != 1 || headersOf(msgs[0])["control"] != "up-to-date" {
		t.Fatalf("changes_only snapshot %#v", msgs)
	}
	if res.Header().Get("electric-offset") != "0_0" {
		t.Fatalf("changes_only offset %s", res.Header().Get("electric-offset"))
	}
	handle := res.Header().Get("electric-handle")

	res = doShape(t, svc, app, shapeURL(url.Values{"offset": {"now"}}))
	msgs = decodeMsgs(t, res.Body.String())
	if len(msgs) != 1 || headersOf(msgs[0])["control"] != "up-to-date" {
		t.Fatalf("now %#v", msgs)
	}
	if res.Header().Get("electric-offset") == "-1" {
		t.Fatal("now did not leave -1")
	}

	saveItem(t, app, "bbbbbbbbbbbbbbb", "new", "open", false, 3, "")
	res = doShape(t, svc, app, shapeURL(url.Values{
		"log":    {"changes_only"},
		"handle": {handle},
		"offset": {"0_0"},
	}))
	msgs = decodeMsgs(t, res.Body.String())
	if len(msgs) != 2 || valueOf(msgs[0])["title"] != "new" {
		t.Fatalf("changes_only follow %#v", msgs)
	}
}

func TestSubsetAndChunking(t *testing.T) {
	app, svc := newItemsApp(t)
	svc.ChunkRows = 2
	saveItem(t, app, "aaaaaaaaaaaaaaa", "a", "open", false, 1, "2026-01-01 00:00:00.000Z")
	saveItem(t, app, "bbbbbbbbbbbbbbb", "b", "open", false, 5, "2026-01-02 00:00:00.000Z")
	saveItem(t, app, "ccccccccccccccc", "c", "open", false, 9, "2026-01-03 00:00:00.000Z")

	res := doShape(t, svc, app, shapeURL(url.Values{}))
	if res.Code != 200 {
		t.Fatalf("chunk %d %s", res.Code, res.Body.String())
	}
	if _, ok := res.Header()["Electric-Up-To-Date"]; ok {
		t.Fatal("partial chunk should not be up-to-date")
	}
	if !strings.Contains(res.Header().Get("Cache-Control"), "max-age=604800") {
		t.Fatalf("historical cache %s", res.Header().Get("Cache-Control"))
	}
	msgs := decodeMsgs(t, res.Body.String())
	if len(msgs) != 2 {
		t.Fatalf("chunk len %d %#v", len(msgs), msgs)
	}
	handle := res.Header().Get("electric-handle")
	offset := res.Header().Get("electric-offset")
	res = doShape(t, svc, app, shapeURL(url.Values{"handle": {handle}, "offset": {offset}}))
	msgs = decodeMsgs(t, res.Body.String())
	if len(msgs) != 2 || headersOf(msgs[1])["control"] != "up-to-date" {
		t.Fatalf("second chunk %#v", msgs)
	}

	sub := shapeURL(url.Values{
		"log":              {"changes_only"},
		"subset__order_by": {"priority DESC"},
		"subset__limit":    {"1"},
		"subset__where":    {"status = $1"},
		"subset__params":   {`{"1":"open"}`},
	})
	res = doShape(t, svc, app, sub)
	if res.Code != 200 {
		t.Fatalf("subset %d %s", res.Code, res.Body.String())
	}
	if res.Header().Get("electric-snapshot") != "true" {
		t.Fatal("missing electric-snapshot")
	}
	if res.Header().Get("electric-schema") == "" || res.Header().Get("electric-offset") == "" {
		t.Fatal("subset missing shape headers")
	}
	var page struct {
		Data []map[string]any `json:"data"`
		Meta map[string]any   `json:"metadata"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Data) != 1 || valueOf(page.Data[0])["title"] != "c" {
		t.Fatalf("subset page %#v", page.Data)
	}
	if page.Meta["snapshot_mark"] == nil || page.Meta["database_lsn"] == nil {
		t.Fatalf("metadata %#v", page.Meta)
	}
}

func TestSSEStream(t *testing.T) {
	app, svc := newItemsApp(t)
	saveItem(t, app, "aaaaaaaaaaaaaaa", "seed", "open", false, 1, "")
	ts := httptest.NewServer(svc.Handler(app))
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+shapeURL(url.Values{
		"live":     {"true"},
		"live_sse": {"true"},
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		b, _ := io.ReadAll(res.Body)
		t.Fatalf("sse %d %s", res.StatusCode, b)
	}
	if !strings.Contains(res.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("content type %s", res.Header.Get("Content-Type"))
	}
	if res.Header.Get("electric-cursor") == "" || res.Header.Get("electric-offset") == "" {
		t.Fatalf("sse headers %v", res.Header)
	}
	bodyCh := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(res.Body)
		bodyCh <- string(b)
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	var body string
	select {
	case body = <-bodyCh:
	case <-time.After(2 * time.Second):
		t.Fatal("sse body did not close")
	}
	if !strings.Contains(body, `"operation":"insert"`) || !strings.Contains(body, "up-to-date") {
		t.Fatalf("sse body %s", body)
	}
	if !strings.Contains(body, "global_last_seen_lsn") {
		t.Fatalf("sse missing lsn %s", body)
	}
}

func TestConcurrentShapeLog(t *testing.T) {
	app, svc := newItemsApp(t)
	res := doShape(t, svc, app, shapeURL(url.Values{}))
	if res.Code != 200 {
		t.Fatalf("open %d %s", res.Code, res.Body.String())
	}
	col, err := app.FindCollectionByNameOrId("items")
	if err != nil {
		t.Fatal(err)
	}
	const n = 80
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec := core.NewRecord(col)
			rec.Id = fmt.Sprintf("z%014d", i)
			rec.Set("title", rec.Id)
			rec.Set("status", "open")
			rec.Set("done", false)
			rec.Set("priority", i)
			if err := app.Save(rec); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	res = doShape(t, svc, app, shapeURL(url.Values{}))
	if res.Code != 200 {
		t.Fatalf("reread %d %s", res.Code, res.Body.String())
	}
	msgs := decodeMsgs(t, res.Body.String())
	keys := map[string]struct{}{}
	for _, msg := range msgs {
		if headersOf(msg)["operation"] != "insert" {
			continue
		}
		keys[fmt.Sprint(msg["key"])] = struct{}{}
	}
	if len(keys) != n {
		t.Fatalf("logged %d of %d inserts", len(keys), n)
	}
}

func TestMissingOffsetAndInjection(t *testing.T) {
	app, svc := newItemsApp(t)
	res := doShape(t, svc, app, "/v1/shape?table=items")
	if res.Code != 400 {
		t.Fatalf("missing offset %d", res.Code)
	}
	res = doShape(t, svc, app, shapeURL(url.Values{"where": {"title = 'x'; DROP TABLE items"}}))
	if res.Code != 400 {
		t.Fatalf("injection %d %s", res.Code, res.Body.String())
	}
	res = doShape(t, svc, app, shapeURL(url.Values{"table": {"nope"}}))
	if res.Code != 404 {
		t.Fatalf("missing table %d %s", res.Code, res.Body.String())
	}
}
