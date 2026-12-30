package main

// The thin write path: savepoints in a group-commit batch, queued calls, the
// thin record API, direct statements and checkpoints off the writer.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"

	pbsync "pbsync/sync"
)

// held returns a method "test.hold" that keeps the writer busy until release
// is called, so that the calls sent meanwhile are one batch.
func held(eng *pbsync.Engine) (release func()) {
	ch := make(chan struct{})
	eng.Method("test.hold", func(*pbsync.MethodCtx, pbsync.Args) (any, error) { <-ch; return nil, nil })
	return gosync.OnceFunc(func() { close(ch) })
}

// A failing call of a batch takes back only its own writes: the others
// commit, no method runs twice, and PocketBase's hooks see success for the
// records that were committed and an error for those that were not.
func TestBatchSavepoints(t *testing.T) {
	var release func()
	var mu gosync.Mutex
	runs := map[string]int{}
	ts := newTestServer(t, pbsync.Options{GroupCommit: 16, Timing: true}, 9, 4, 2, func(eng *pbsync.Engine) {
		release = held(eng)
		eng.Method("test.save", func(c *pbsync.MethodCtx, a pbsync.Args) (any, error) {
			mu.Lock()
			runs[c.CallID]++
			mu.Unlock()
			col, err := c.App.FindCachedCollectionByNameOrId("messages")
			if err != nil {
				return nil, err
			}
			m := core.NewRecord(col)
			m.Load(map[string]any{"conversation": cid(1), "author": c.User, "text": a.Str("text")})
			if err := c.App.Save(m); err != nil {
				return nil, err
			}
			if _, err := c.Insert("messages", pbsync.Values{"conversation": cid(1), "author": c.User, "text": a.Str("text") + " thin"}); err != nil {
				return nil, err
			}
			switch a.Str("how") {
			case "error":
				return nil, pbsync.BadRequest("failed on purpose")
			case "panic":
				panic("on purpose")
			}
			return m.Id, nil
		})
	})
	t.Cleanup(release)
	succeeded, failed := map[string]int{}, map[string]int{}
	ts.app.OnRecordAfterCreateSuccess("messages").BindFunc(func(e *core.RecordEvent) error {
		mu.Lock()
		defer mu.Unlock()
		succeeded[e.Record.GetString("text")]++
		return e.Next()
	})
	ts.app.OnRecordAfterCreateError("messages").BindFunc(func(e *core.RecordErrorEvent) error {
		mu.Lock()
		defer mu.Unlock()
		failed[e.Record.GetString("text")]++
		return e.Next()
	})
	first := dial(t, ts, uid(9))
	first.send(map[string]any{"t": "call", "id": "hold", "m": "test.hold"})
	time.Sleep(100 * time.Millisecond)
	how := []string{"", "error", "", "panic", "", "error", "", ""}
	var cs []*client
	for i, h := range how {
		c := dial(t, ts, uid(i+1))
		c.send(map[string]any{"t": "call", "id": fmt.Sprintf("s%d", i), "m": "test.save", "args": map[string]any{"text": fmt.Sprintf("text %d", i), "how": h}})
		cs = append(cs, c)
	}
	time.Sleep(200 * time.Millisecond)
	release()
	for i, h := range how {
		id, txt := fmt.Sprintf("s%d", i), fmt.Sprintf("text %d", i)
		a := cs[i].waitAck(id)
		if (a.err != nil) != (h != "") {
			t.Errorf("call %d (%q): %+v", i, h, a.err)
		}
		want := map[bool]int{true: 2, false: 0}[h == ""]
		if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text LIKE {:t}", dbx.Params{"t": txt + "%"}); n != want {
			t.Errorf("call %d (%q) left %d messages, want %d", i, h, n, want)
		}
		if n := countRows(t, ts, "SELECT count(*) FROM _calls WHERE id = {:id}", dbx.Params{"id": id}); n != want/2 {
			t.Errorf("call %d (%q) left %d _calls rows, want %d", i, h, n, want/2)
		}
	}
	first.call("test.barrier", nil) // the hooks of failed calls run just after the batch
	mu.Lock()
	defer mu.Unlock()
	for i, h := range how {
		id, txt := fmt.Sprintf("s%d", i), fmt.Sprintf("text %d", i)
		if runs[id] != 1 {
			t.Errorf("call %d ran %d times", i, runs[id])
		}
		ok := map[bool]int{true: 1, false: 0}[h == ""]
		if succeeded[txt] != ok || failed[txt] != 1-ok {
			t.Errorf("call %d (%q): %d success and %d error hooks", i, h, succeeded[txt], failed[txt])
		}
	}
	tm := ts.eng.Timing(false)
	if tm.Replays != 0 {
		t.Errorf("%d batches ran again", tm.Replays)
	}
	if tm.Transactions >= tm.Calls {
		t.Errorf("%d calls in %d transactions: there was no batch to test", tm.Calls, tm.Transactions)
	}
}

// When a call breaks the transaction itself, the calls of its batch run again
// one by one, and those that can succeed do so once.
func TestBatchBrokenTransaction(t *testing.T) {
	var release func()
	ts := newTestServer(t, pbsync.Options{GroupCommit: 16, Timing: true}, 9, 4, 2, func(eng *pbsync.Engine) {
		release = held(eng)
		eng.Method("test.break", func(c *pbsync.MethodCtx, _ pbsync.Args) (any, error) {
			_, err := c.App.DB().NewQuery("ROLLBACK").Execute()
			return nil, errors.Join(err, errors.New("broken"))
		})
		eng.Method("test.saveFail", func(c *pbsync.MethodCtx, _ pbsync.Args) (any, error) {
			col, err := c.App.FindCachedCollectionByNameOrId("messages")
			if err != nil {
				return nil, err
			}
			m := core.NewRecord(col)
			m.Load(map[string]any{"conversation": cid(1), "author": c.User, "text": "saved and failed"})
			if err := c.App.Save(m); err != nil {
				return nil, err
			}
			return nil, pbsync.BadRequest("failed on purpose")
		})
	})
	t.Cleanup(release)
	var told atomic.Int32 // after-error hooks of the record that test.saveFail saved
	ts.app.OnRecordAfterCreateError("messages").BindFunc(func(e *core.RecordErrorEvent) error {
		if e.Record.GetString("text") == "saved and failed" {
			told.Add(1)
		}
		return e.Next()
	})
	first := dial(t, ts, uid(9))
	first.send(map[string]any{"t": "call", "id": "hold", "m": "test.hold"})
	time.Sleep(100 * time.Millisecond)
	var cs []*client
	for i := 0; i < 5; i++ {
		c := dial(t, ts, uid(i+1))
		m, args := "messages.send", map[string]any{"conversation": cid(1), "text": fmt.Sprintf("broken %d", i)}
		switch i {
		case 1:
			m, args = "test.saveFail", nil
		case 2:
			m, args = "test.break", nil
		}
		c.send(map[string]any{"t": "call", "id": fmt.Sprintf("b%d", i), "m": m, "args": args})
		cs = append(cs, c)
		time.Sleep(20 * time.Millisecond) // in this order in the batch: the failed call before the break
	}
	time.Sleep(200 * time.Millisecond)
	release()
	for i, c := range cs {
		if a := c.waitAck(fmt.Sprintf("b%d", i)); (a.err != nil) != (i == 1 || i == 2) {
			t.Errorf("call %d: %+v", i, a.err)
		}
	}
	if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text LIKE 'broken %'", nil); n != 3 {
		t.Errorf("%d messages, want 3", n)
	}
	if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text = 'saved and failed'", nil); n != 0 {
		t.Errorf("the failed call left %d messages", n)
	}
	// The failed call saved its record twice, in the batch and alone, and each
	// time the record's hooks hear of the failure: also in the batch, whose
	// transaction broke after the call had been rolled back to its savepoint.
	first.call("test.barrier", nil)
	if n := told.Load(); n != 2 {
		t.Errorf("%d after-error hooks for the record of the failed call, want 2", n)
	}
	if tm := ts.eng.Timing(false); tm.Replays != 1 {
		t.Errorf("%d batches ran again, want 1", tm.Replays)
	}
}

// With QueueCalls the calls of one connection share transactions, still run
// in the order they were sent, and are all answered: results, errors and repeated ids.
func TestQueueCalls(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{GroupCommit: 16, QueueCalls: 8, Timing: true}, 2, 2, 2, nil)
	c := dial(t, ts, uid(1))
	c.subWait("conv", "conversation", map[string]any{"conversation": cid(1)})
	const n = 60
	for i := 0; i < n; i++ {
		args := map[string]any{"conversation": cid(1), "text": fmt.Sprintf("q%02d", i)}
		if i%10 == 7 {
			args["text"] = "" // refused by the method
		}
		if i%10 == 8 {
			args["text"] = 5 // refused before
		}
		c.send(map[string]any{"t": "call", "id": fmt.Sprintf("q%d", i), "m": "messages.send", "args": args})
	}
	twin := dial(t, ts, uid(1)) // (the test client accepts only one answer per id)
	twin.send(map[string]any{"t": "call", "id": "q0", "m": "messages.send", "args": map[string]any{"conversation": cid(1), "text": "again"}})
	for i := 0; i < n; i++ {
		a, bad := c.waitAck(fmt.Sprintf("q%d", i)), i%10 == 7 || i%10 == 8
		if (a.err != nil) != bad {
			t.Errorf("call %d: %+v", i, a.err)
		}
	}
	if a, b := c.waitAck("q0"), twin.waitAck("q0"); string(a.result) != string(b.result) {
		t.Errorf("a repeated call got %s, the first %s", b.result, a.result)
	}
	var texts []string
	if err := ts.app.DB().NewQuery("SELECT json_extract(new, '$.text') FROM _changes WHERE tbl = 'messages' ORDER BY seq").Column(&texts); err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := 0; i < n; i++ {
		if i%10 != 7 && i%10 != 8 {
			want = append(want, fmt.Sprintf("q%02d", i))
		}
	}
	if fmt.Sprint(texts) != fmt.Sprint(want) {
		t.Errorf("written in the order %v", texts)
	}
	tm := ts.eng.Timing(false)
	t.Logf("%d calls in %d transactions", tm.Calls, tm.Transactions)
	if tm.Transactions >= tm.Calls {
		t.Errorf("%d calls in %d transactions", tm.Calls, tm.Transactions)
	}
	checkSub(t, ts, c, "conv", "conversation", map[string]any{"conversation": cid(1)})
	ts.checkVerify()
}

// inMethod runs fn as a method body and returns its error.
type bodies struct {
	mu gosync.Mutex
	fn func(c *pbsync.MethodCtx) error
	c  *client
}

func newBodies(t *testing.T, opts pbsync.Options) (*testServer, *bodies) {
	b := &bodies{}
	ts := newTestServer(t, opts, 2, 2, 1, func(eng *pbsync.Engine) {
		eng.Method("test.body", func(c *pbsync.MethodCtx, _ pbsync.Args) (any, error) { return nil, b.fn(c) })
	})
	b.c = dial(t, ts, uid(1))
	return ts, b
}

func (b *bodies) run(fn func(c *pbsync.MethodCtx) error) *wireErr {
	b.c.t.Helper()
	b.fn = fn
	return b.c.call("test.body", nil).err
}

func thingsCollection(t *testing.T, app core.App) *core.Collection {
	t.Helper()
	convs, err := app.FindCollectionByNameOrId("conversations")
	if err != nil {
		t.Fatal(err)
	}
	c := core.NewBaseCollection("things")
	c.Fields.Add(
		&core.TextField{Name: "name", Required: true, Min: 2, Max: 5},
		&core.TextField{Name: "code", Pattern: "^[A-Z]+$"},
		&core.TextField{Name: "auto", AutogeneratePattern: "x[0-9]{6}"},
		&core.TextField{Name: "slug", Required: true, AutogeneratePattern: "s[0-9]{6}"},
		&core.TextField{Name: "secret", Hidden: true},
		&core.NumberField{Name: "count", Min: types.Pointer(-1.0), Max: types.Pointer(10.0), OnlyInt: true},
		&core.NumberField{Name: "ratio"},
		&core.BoolField{Name: "on"},
		&core.DateField{Name: "at"},
		&core.SelectField{Name: "color", Values: []string{"red", "blue"}, MaxSelect: 1},
		&core.SelectField{Name: "colors", Values: []string{"red", "blue", "green"}, MaxSelect: 2},
		&core.RelationField{Name: "conv", CollectionId: convs.Id, MaxSelect: 1},
		&core.RelationField{Name: "convs", CollectionId: convs.Id, MaxSelect: 2},
		&core.JSONField{Name: "data", MaxSize: 50},
		&core.GeoPointField{Name: "place"},
		&core.EmailField{Name: "mail"},
		&core.AutodateField{Name: "created", OnCreate: true},
		&core.AutodateField{Name: "updated", OnCreate: true, OnUpdate: true},
	)
	if err := app.Save(c); err != nil {
		t.Fatal(err)
	}
	return c
}

// What the thin API accepts is stored as App.Save stores it, and what
// App.Save refuses the thin API refuses.
func TestThinChecks(t *testing.T) {
	ts, b := newBodies(t, pbsync.Options{})
	thingsCollection(t, ts.app)
	big := strings.Repeat("a", 60)
	valid := []pbsync.Values{
		{"name": "ab"},
		{"name": "äöüßé", "code": "AB", "auto": "mine", "count": 10, "ratio": 1.5, "on": true, "at": "2026-01-02 03:04:05.000Z"},
		{"name": "abc", "color": "red", "colors": []string{"blue", "red"}, "conv": cid(1), "convs": []string{cid(1), cid(2)}},
		{"name": "abc", "color": "", "colors": []string{}, "conv": "", "convs": []string(nil), "data": nil, "count": 0, "on": false, "at": ""},
		{"name": "abc", "data": map[string]any{"a": []any{1, "x\"<"}}, "place": map[string]any{"lon": 1.5, "lat": -2}, "count": int64(-1)},
		{"name": "abc", "data": "text", "colors": []string{"blue", "blue"}, "ratio": 1e20},
		{"id": "abcdefghijklmno", "name": "abc"},
	}
	invalid := []struct {
		field string
		v     pbsync.Values
	}{
		{"name", pbsync.Values{}},
		{"name", pbsync.Values{"name": ""}},
		{"name", pbsync.Values{"name": "a"}},
		{"name", pbsync.Values{"name": "abcdef"}},
		{"code", pbsync.Values{"name": "abc", "code": "ab"}},
		{"count", pbsync.Values{"name": "abc", "count": 1.5}},
		{"count", pbsync.Values{"name": "abc", "count": 11}},
		{"count", pbsync.Values{"name": "abc", "count": -2}},
		{"color", pbsync.Values{"name": "abc", "color": "green"}},
		{"colors", pbsync.Values{"name": "abc", "colors": []string{"green", "pink"}}},
		{"colors", pbsync.Values{"name": "abc", "colors": []string{"red", "green", "blue"}}},
		{"conv", pbsync.Values{"name": "abc", "conv": "nosuchrecord000"}},
		{"convs", pbsync.Values{"name": "abc", "convs": []string{cid(1), "nosuchrecord000"}}},
		{"convs", pbsync.Values{"name": "abc", "convs": []string{cid(1), cid(2), cid(3)}}},
		{"data", pbsync.Values{"name": "abc", "data": big}},
		{"place", pbsync.Values{"name": "abc", "place": map[string]any{"lon": 200, "lat": 0}}},
		{"id", pbsync.Values{"id": "ABCDEFGHIJKLMNO", "name": "abc"}},
		{"id", pbsync.Values{"id": "short", "name": "abc"}},
	}
	// PocketBase converts these, the thin API refuses them.
	wrongType := []struct {
		field string
		v     pbsync.Values
	}{
		{"name", pbsync.Values{"name": 123}},
		{"on", pbsync.Values{"name": "abc", "on": "true"}},
		{"count", pbsync.Values{"name": "abc", "count": "1"}},
		{"at", pbsync.Values{"name": "abc", "at": "yesterday"}},
		{"conv", pbsync.Values{"name": "abc", "conv": []string{cid(1)}}},
		{"convs", pbsync.Values{"name": "abc", "convs": cid(1)}},
		{"mail", pbsync.Values{"name": "abc", "mail": "a@example.com"}},
	}
	save := func(c *pbsync.MethodCtx, v pbsync.Values) (string, error) {
		col, err := c.App.FindCollectionByNameOrId("things")
		if err != nil {
			return "", err
		}
		r := core.NewRecord(col)
		r.Load(v)
		return r.Id, c.App.Save(r)
	}
	logged := func(c *pbsync.MethodCtx, id string) map[string]any {
		var s string
		if err := c.App.DB().NewQuery("SELECT json_object('id', id, 'name', name, 'code', code, 'auto', auto, 'count', count, 'ratio', ratio, 'on', \"on\"," +
			" 'at', at, 'color', color, 'colors', colors, 'conv', conv, 'convs', convs, 'data', data, 'place', place, 'mail', mail, 'secret', secret," +
			" 'types', typeof(count) || typeof(ratio) || typeof(\"on\") || typeof(at) || typeof(data) || typeof(colors), 'created', length(created), 'updated', length(updated))" +
			" FROM things WHERE id = {:id}").Bind(dbx.Params{"id": id}).Row(&s); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		m := map[string]any{}
		_ = json.Unmarshal([]byte(s), &m)
		return m
	}
	for i, v := range valid {
		if err := b.run(func(c *pbsync.MethodCtx) error {
			id, err := c.Insert("things", v)
			if err != nil {
				return err
			}
			thin := logged(c, id)
			if v["id"] != nil {
				if _, err := c.Delete("things", id); err != nil {
					return err
				}
			}
			id2, err := save(c, v)
			if err != nil {
				return fmt.Errorf("App.Save: %w", err)
			}
			full := logged(c, id2)
			if v["id"] == nil {
				if len(id) != 15 || id == id2 {
					return fmt.Errorf("id %q", id)
				}
				delete(thin, "id")
				delete(full, "id")
			}
			if v["auto"] == nil {
				if a, _ := thin["auto"].(string); len(a) != 7 || a[0] != 'x' {
					return fmt.Errorf("auto = %q", a)
				}
				delete(thin, "auto")
				delete(full, "auto")
			}
			if fmt.Sprint(thin) != fmt.Sprint(full) {
				return fmt.Errorf("stored differently:\nthin %v\nSave %v", thin, full)
			}
			return nil
		}); err != nil {
			t.Errorf("valid %d %v: %v", i, v, err)
		}
	}
	before := countRows(t, ts, "SELECT count(*) FROM things", nil)
	for _, x := range invalid {
		if err := b.run(func(c *pbsync.MethodCtx) error { _, err := save(c, x.v); return err }); err == nil {
			t.Errorf("App.Save accepts %v", x.v)
		}
	}
	for _, x := range append(invalid, wrongType...) {
		err := b.run(func(c *pbsync.MethodCtx) error { _, err := c.Insert("things", x.v); return err })
		if err == nil || err.Code != "invalid" || !strings.HasPrefix(err.Message, "things."+x.field+": ") {
			t.Errorf("Insert %v: %+v", x.v, err)
		}
		if x.v["id"] != nil || len(x.v) == 0 {
			continue
		}
		up := pbsync.Values{x.field: x.v[x.field]}
		err = b.run(func(c *pbsync.MethodCtx) error {
			id, err := c.Insert("things", pbsync.Values{"name": "abc"})
			if err != nil {
				return errors.New("insert")
			}
			_, err = c.Update("things", id, up)
			return err
		})
		if err == nil || err.Code != "invalid" || !strings.HasPrefix(err.Message, "things."+x.field+": ") {
			t.Errorf("Update %v: %+v", up, err)
		}
	}
	if n := countRows(t, ts, "SELECT count(*) FROM things", nil); n != before {
		t.Errorf("refused values left %d records", n-before)
	}
	for name, fn := range map[string]func(c *pbsync.MethodCtx) error{
		"blank generated text": func(c *pbsync.MethodCtx) error {
			id, err := c.Insert("things", pbsync.Values{"name": "abc"})
			if err != nil {
				return nil
			}
			_, err = c.Update("things", id, pbsync.Values{"slug": ""})
			return err
		},
		"unknown field": func(c *pbsync.MethodCtx) error {
			_, err := c.Insert("things", pbsync.Values{"name": "abc", "nope": 1})
			return err
		},
		"hidden field": func(c *pbsync.MethodCtx) error {
			_, err := c.Insert("things", pbsync.Values{"name": "abc", "secret": "x"})
			return err
		},
		"unknown match":      func(c *pbsync.MethodCtx) error { _, err := c.All("things", pbsync.Values{"nope": 1}); return err },
		"unknown collection": func(c *pbsync.MethodCtx) error { _, err := c.Get("nope", "x"); return err },
		"view":               func(c *pbsync.MethodCtx) error { _, err := c.Get("inbox_last", "x"); return err },
		"system collection":  func(c *pbsync.MethodCtx) error { _, err := c.Get("_superusers", "x"); return err },
		"new id": func(c *pbsync.MethodCtx) error {
			_, err := c.Update("things", "x", pbsync.Values{"id": "y"})
			return err
		},
		"insert a user":   func(c *pbsync.MethodCtx) error { _, err := c.Insert("users", pbsync.Values{"name": "x"}); return err },
		"delete a user":   func(c *pbsync.MethodCtx) error { _, err := c.Delete("users", uid(2)); return err },
		"delete a target": func(c *pbsync.MethodCtx) error { _, err := c.Delete("conversations", cid(1)); return err },
	} {
		if b.run(fn) == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// Reading, updating and deleting through the thin API.
func TestThinReadWrite(t *testing.T) {
	ts, b := newBodies(t, pbsync.Options{Direct: true})
	thingsCollection(t, ts.app)
	var kept *pbsync.MethodCtx
	if err := b.run(func(c *pbsync.MethodCtx) error {
		kept = c
		id, err := c.Insert("things", pbsync.Values{"name": "one", "count": 3, "on": true, "colors": []string{"red"}, "data": map[string]int{"a": 1}, "conv": cid(1)})
		if err != nil {
			return err
		}
		if _, err := c.Insert("things", pbsync.Values{"name": "two", "on": true}); err != nil {
			return err
		}
		// the update moves this one, and nothing else, to now
		if _, err := c.App.DB().NewQuery("UPDATE things SET created = '2020-01-01 00:00:00.000Z', updated = '2020-01-01 00:00:00.000Z'").Execute(); err != nil {
			return err
		}
		r, err := c.Get("things", id)
		if err != nil {
			return err
		}
		var colors []string
		var data map[string]int
		if err := errors.Join(r.JSON("colors", &colors), r.JSON("data", &data)); err != nil {
			return err
		}
		if r.ID() != id || r.Str("name") != "one" || r.Num("count") != 3 || !r.Bool("on") || r.Str("conv") != cid(1) || fmt.Sprint(colors, data) != "[red] map[a:1]" {
			return fmt.Errorf("read %+v", r)
		}
		if r, err := c.Get("things", "nope"); r != nil || err != nil {
			return fmt.Errorf("missing record: %v %v", r, err)
		}
		if rs, err := c.All("things", pbsync.Values{"on": true}); len(rs) != 2 || err != nil {
			return fmt.Errorf("all: %v %v", rs, err)
		}
		if r, err := c.First("things", pbsync.Values{"on": true, "name": "two"}); r == nil || r.Str("name") != "two" || err != nil {
			return fmt.Errorf("first: %v %v", r, err)
		}
		if r, err := c.First("things", pbsync.Values{"name": "three"}); r != nil || err != nil {
			return fmt.Errorf("first without a match: %v %v", r, err)
		}
		if ok, err := c.Update("things", id, pbsync.Values{"count": 4, "on": false}); !ok || err != nil {
			return fmt.Errorf("update: %v %v", ok, err)
		}
		if ok, err := c.Update("things", "nope", pbsync.Values{"count": 4}); ok || err != nil {
			return fmt.Errorf("update of nothing: %v %v", ok, err)
		}
		r, err = c.Get("things", id)
		if err != nil || r.Num("count") != 4 || r.Bool("on") || r.Str("name") != "one" || r.Str("created")[:4] != "2020" || r.Str("updated")[:4] == "2020" {
			return fmt.Errorf("after the update: %+v %v", r, err)
		}
		if ok, err := c.Delete("things", id); !ok || err != nil {
			return fmt.Errorf("delete: %v %v", ok, err)
		}
		if ok, err := c.Delete("things", id); ok || err != nil {
			return fmt.Errorf("delete again: %v %v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := kept.Get("things", "x"); err == nil {
		t.Error("the context works after the method has ended")
	}
}

// Prepared statements and what the thin API knows of a collection follow
// changes of the collection made while the server runs, and a change that is rolled back.
func TestThinSchemaChange(t *testing.T) {
	ts, b := newBodies(t, pbsync.Options{Direct: true, GroupCommit: 8})
	things := thingsCollection(t, ts.app)
	insert := func(v pbsync.Values) *wireErr {
		return b.run(func(c *pbsync.MethodCtx) error {
			id, err := c.Insert("things", v)
			if err == nil {
				_, err = c.Get("things", id)
			}
			return err
		})
	}
	if err := insert(pbsync.Values{"name": "abc", "code": "AB"}); err != nil {
		t.Fatal(err)
	}
	name := things.Fields.GetByName("name").(*core.TextField)
	name.Max = 20
	things.Fields.RemoveByName("code")
	things.Fields.Add(&core.TextField{Name: "extra", Required: true})
	if err := ts.app.Save(things); err != nil {
		t.Fatal(err)
	}
	if err := insert(pbsync.Values{"name": "abc"}); err == nil || err.Code != "invalid" {
		t.Errorf("a field that is now required is missing: %+v", err)
	}
	if err := insert(pbsync.Values{"name": "abcdefghij", "extra": "x"}); err != nil {
		t.Errorf("new limit and field: %v", err)
	}
	if err := insert(pbsync.Values{"name": "abc", "extra": "x", "code": "AB"}); err == nil {
		t.Error("a field that was removed is accepted")
	}
	// A method that changes the collection, uses it, and fails.
	if err := b.run(func(c *pbsync.MethodCtx) error {
		col, err := c.App.FindCollectionByNameOrId("things")
		if err != nil {
			return err
		}
		col.Fields.Add(&core.TextField{Name: "later"})
		if err := c.App.Save(col); err != nil {
			return err
		}
		if _, err := c.Insert("things", pbsync.Values{"name": "abc", "extra": "x", "later": "y"}); err != nil {
			return fmt.Errorf("in the same transaction: %w", err)
		}
		return pbsync.BadRequest("on purpose")
	}); err == nil || err.Code != "bad_request" {
		t.Fatalf("%+v", err)
	}
	if err := insert(pbsync.Values{"name": "abc", "extra": "x"}); err != nil {
		t.Errorf("after a change that was rolled back: %v", err)
	}
	if err := b.run(func(c *pbsync.MethodCtx) error {
		col, err := c.App.FindCollectionByNameOrId("things")
		if err != nil {
			return err
		}
		col.Fields.RemoveByName("extra")
		if err := c.App.Save(col); err != nil {
			return err
		}
		if _, err := c.Insert("things", pbsync.Values{"name": "abc"}); err != nil {
			return err
		}
		return pbsync.BadRequest("on purpose")
	}); err == nil || err.Code != "bad_request" {
		t.Fatalf("%+v", err)
	}
	if err := insert(pbsync.Values{"name": "abc", "extra": "x"}); err != nil {
		t.Errorf("after the removal of a field was rolled back: %v", err)
	}
	if err := insert(pbsync.Values{"name": "abc", "extra": "x", "later": "y"}); err == nil {
		t.Error("a field of a change that was rolled back is accepted")
	}
}

// With Checkpoint the write connection makes no checkpoints of its own, and
// the log is still copied and written from the start again.
func TestCheckpoints(t *testing.T) {
	ts, b := newBodies(t, pbsync.Options{Checkpoint: true})
	var auto int
	if err := ts.app.NonconcurrentDB().NewQuery("PRAGMA wal_autocheckpoint").Row(&auto); err != nil || auto != 0 {
		t.Fatalf("wal_autocheckpoint = %d, %v", auto, err)
	}
	pages := func(db dbx.Builder) (log, copied int) {
		var busy int
		if err := db.NewQuery("PRAGMA wal_checkpoint(NOOP)").Row(&busy, &log, &copied); err != nil {
			t.Fatal(err)
		}
		return log, copied
	}
	text := strings.Repeat("0123456789", 490)
	total, most := 0, int64(0)
	for total < 40_000 { // pages of 4 kB, at least: one for the row and one for its log entry
		if err := b.run(func(c *pbsync.MethodCtx) error {
			for i := 0; i < 500; i++ {
				if _, err := c.Insert("messages", pbsync.Values{"conversation": cid(1), "author": c.User, "text": text}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		total += 1000
		if st, err := os.Stat(filepath.Join(ts.app.DataDir(), "data.db-wal")); err == nil {
			most = max(most, st.Size())
		}
	}
	t.Logf("the log grew to %d MB", most>>20)
	if most > 130<<20 {
		t.Errorf("the log grew to %d MB", most>>20)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		log, copied := pages(ts.app.ConcurrentDB())
		if log-copied < 1000 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d pages in the log, %d copied", log, copied)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A login writes nothing, so it does not wait for a method that keeps the writer busy.
func TestLoginDuringSlowMethod(t *testing.T) {
	var release func()
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, func(eng *pbsync.Engine) { release = held(eng) })
	t.Cleanup(release)
	c := dial(t, ts, uid(1))
	c.send(map[string]any{"t": "call", "id": "hold", "m": "test.hold"})
	time.Sleep(100 * time.Millisecond)
	done := make(chan int, 1)
	go func() {
		code, _ := ts.rest("POST", "/api/collections/users/auth-with-password", "", map[string]any{"identity": "agent0002@bench.test", "password": "benchpass123"})
		done <- code
	}()
	select {
	case code := <-done:
		if code != 200 {
			t.Errorf("login: %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Error("the login waits for the method")
		release()
		<-done
	}
	release()
	c.waitAck("hold")
}

// A list too large for the connection's buffer is sent in pieces, and arrives whole.
func TestLargeList(t *testing.T) {
	ts, b := newBodies(t, pbsync.Options{})
	if err := b.run(func(c *pbsync.MethodCtx) error {
		for i := 0; i < 300; i++ {
			if _, err := c.Insert("messages", pbsync.Values{"conversation": cid(1), "author": c.User, "text": fmt.Sprint(i, strings.Repeat("ä", 500))}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	args := map[string]any{"conversation": cid(1)}
	for i := 0; i < 3; i++ {
		c := dial(t, ts, uid(2))
		c.subWait("small", "inbox", map[string]any{"workspace": workspaceID})
		c.subWait("large", "conversation", args)
		checkSub(t, ts, c, "large", "conversation", args)
		c.call("messages.send", map[string]any{"conversation": cid(1), "text": "one more"})
		checkSub(t, ts, c, "large", "conversation", args)
	}
}
