package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

var update = flag.Bool("update", false, "write testdata/demo.gen.ts instead of comparing it")

const demoTypes = "testdata/demo.gen.ts"

// TestDemoTypes checks that the committed types of the demo are up to date.
// After a change of the demo or the generator, from server/:
//
//	go test -run TestDemoTypes -update .
func TestDemoTypes(t *testing.T) {
	app := core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir(), DBConnect: nativeConnect})
	if err := app.Bootstrap(); err != nil { // a fresh data directory, as for the command `types`
		t.Fatal(err)
	}
	defer app.ResetBootstrapState()
	if err := ensureSchema(app); err != nil {
		t.Fatal(err)
	}
	eng := pbsync.New(app, pbsync.Options{OpenRead: nativeOpenRead})
	registerDemo(eng)
	src, warnings, err := eng.TypeScript()
	if err != nil || len(warnings) > 0 {
		t.Fatal(err, warnings)
	}
	if *update {
		if err := os.WriteFile(demoTypes, src, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(demoTypes)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(src, want) {
		t.Errorf("%s is out of date: run  go test -run TestDemoTypes -update .\ngenerated:\n%s", demoTypes, src)
	}
}

// tsc type-checks a file; it skips the test when tsc is not installed.
func tsc(t *testing.T, file string) (out string, ok bool) {
	t.Helper()
	bin, err := exec.LookPath("tsc")
	if err != nil {
		t.Skip("tsc is not installed")
	}
	b, err := exec.Command(bin, "--noEmit", "--strict", file).CombinedOutput()
	return string(b), err == nil
}

// The React example must use the generated types, not a copy that has drifted
// (go generate copies the file).
func TestExampleTypes(t *testing.T) {
	want, err := os.ReadFile(demoTypes)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile("../examples/react-helpdesk/src/pbsync.gen.ts")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("examples/react-helpdesk/src/pbsync.gen.ts differs from testdata/demo.gen.ts: run go generate")
	}
}

func TestDemoTypesCompile(t *testing.T) {
	if out, ok := tsc(t, demoTypes); !ok {
		t.Fatal(out)
	}
}

func TestWriteTypes(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 1, 1, 1, nil)
	file := filepath.Join(t.TempDir(), "gen.ts")
	var out bytes.Buffer
	if err := writeTypes(ts.eng, "", &out); err != nil || !strings.HasPrefix(out.String(), "// Code generated") {
		t.Fatalf("%v %q", err, out.String())
	}
	if err := os.WriteFile(file, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeTypes(ts.eng, file, nil); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(file); !bytes.Equal(got, out.Bytes()) {
		t.Fatalf("wrote %q", got)
	}
	// an up-to-date file is not written: a read-only one would fail for a
	// normal user, and the modification time shows it for root
	past := seedNow().Add(-1e12)
	if err := os.Chtimes(file, past, past); err != nil {
		t.Fatal(err)
	}
	if err := writeTypes(ts.eng, file, nil); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(file); !st.ModTime().Equal(past) {
		t.Error("an up-to-date file was written")
	}
}

// clientRows subscribes with the real JavaScript client and returns what it
// gives the application, as JSON. It skips the test without Node.
func clientRows(t *testing.T, ts *testServer, user, query string, args any) string {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	lib, err := filepath.Abs("web/pbsync.js")
	if err != nil {
		t.Fatal(err)
	}
	const script = `
const [lib, url, token, query, args] = process.argv.slice(1);
const { connect } = await import("file://" + lib);
const client = connect({ url, token });
client.subscribe(query, JSON.parse(args), ({ data, error }) => {
  if (error) { console.error(error); process.exit(1); }
  console.log(JSON.stringify(data, null, 1));
  client.close();
});`
	a, _ := json.Marshal(args)
	cmd := exec.Command(node, "--input-type=module", "-e", script, "--", lib, ts.url, ts.token(user), query, string(a))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v: %s", err, stderr.String())
	}
	return string(out)
}

// checkRows compiles the generated types together with the rows of queries as
// literals of those types: tsc then reports a wrong type, a missing property
// and one that the types do not know.
func checkRows(t *testing.T, src []byte, rows map[string]string) (string, bool) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "gen.ts"), src, 0o644); err != nil {
		t.Fatal(err)
	}
	b := "import type { Schema } from \"./gen\";\n"
	for q, r := range rows {
		b += fmt.Sprintf("export const %s: Array<Schema[\"queries\"][%q][\"row\"]> = %s;\n", q, q, r)
	}
	file := filepath.Join(dir, "rows.ts")
	if err := os.WriteFile(file, []byte(b), 0o644); err != nil {
		t.Fatal(err)
	}
	return tsc(t, file)
}

// The demo's row types are what the client builds.
func TestDemoRowsMatchTypes(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 3, nil)
	// a message without an author: the One child is null
	ts.exec("UPDATE messages SET author = '' WHERE id = (SELECT max(id) FROM messages WHERE conversation = '"+cid(1)+"')", nil)
	src, _, err := ts.eng.TypeScript()
	if err != nil {
		t.Fatal(err)
	}
	inbox := clientRows(t, ts, uid(2), "inbox", map[string]any{"workspace": ws1})
	conv := clientRows(t, ts, uid(2), "conversation", map[string]any{"conversation": cid(1)})
	if !strings.Contains(conv, `"author": null`) || !strings.Contains(conv, `"author": {`) {
		t.Fatalf("the rows do not have both kinds of author: %s", conv)
	}
	if out, ok := checkRows(t, src, map[string]string{"inbox": inbox, "conversation": conv}); !ok {
		t.Fatal(out)
	}
	// the check does find a difference
	for _, bad := range []string{strings.Replace(inbox, `"subject"`, `"topic"`, 1), strings.Replace(inbox, `"internal": false`, `"internal": 0`, 1)} {
		if _, ok := checkRows(t, src, map[string]string{"inbox": bad}); ok || bad == inbox {
			t.Error("a wrong row passed")
		}
	}
}

// Every PocketBase field type: the generated type against what the engine
// sends, for a row with values and one that holds the columns' defaults.
func TestFieldTypes(t *testing.T) {
	ts := &testServer{t: t}
	app := core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir(), DBConnect: nativeConnect})
	if err := app.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := ensureSchema(app); err != nil {
		t.Fatal(err)
	}
	if err := seed(app, 1, 1, 1); err != nil {
		t.Fatal(err)
	}
	users, _ := app.FindCollectionByNameOrId("users")
	fields := []struct {
		f     core.Field
		value any
		ts    string // expected type
		sent  string // expected JSON of value and of the default
		empty string
	}{
		{&core.TextField{Name: "text"}, `a "b"`, `string`, `"a \"b\""`, `""`},
		{&core.EditorField{Name: "editor"}, "<p>x</p>", `string`, `"<p>x</p>"`, `""`},
		{&core.EmailField{Name: "email"}, "a@bench.test", `string`, `"a@bench.test"`, `""`},
		{&core.URLField{Name: "url"}, "https://example.com", `string`, `"https://example.com"`, `""`},
		{&core.NumberField{Name: "number"}, 1.5, `number`, `1.5`, `0`},
		{&core.BoolField{Name: "bool"}, true, `boolean`, `true`, `false`},
		{&core.DateField{Name: "date"}, "2026-01-02 03:04:05.000Z", `string`, `"2026-01-02 03:04:05.000Z"`, `""`},
		{&core.AutodateField{Name: "autodate", OnCreate: true}, nil, `string`, ``, ``},
		{&core.SelectField{Name: "select_one", Values: []string{"b", "a \"q\""}, MaxSelect: 1}, `a "q"`, `"b" | "a \"q\"" | ""`, `"a \"q\""`, `""`},
		{&core.SelectField{Name: "select_req", Values: []string{"x", "y"}, MaxSelect: 1, Required: true}, "y", `"x" | "y"`, `"y"`, ``},
		{&core.SelectField{Name: "select_many", Values: []string{"x", "y"}, MaxSelect: 2}, []string{"y", "x"}, `Array<"x" | "y">`, `["y","x"]`, `[]`},
		{&core.RelationField{Name: "relation_one", CollectionId: users.Id, MaxSelect: 1}, uid(1), `string`, `"` + uid(1) + `"`, `""`},
		{&core.RelationField{Name: "relation_many", CollectionId: users.Id, MaxSelect: 3}, []string{uid(1)}, `Array<string>`, `["` + uid(1) + `"]`, `[]`},
		{&core.FileField{Name: "file_one", MaxSelect: 1}, "f.txt", `string`, `"f.txt"`, `""`},
		{&core.FileField{Name: "file_many", MaxSelect: 3}, []string{"f.txt", "g.txt"}, `Array<string>`, `["f.txt","g.txt"]`, `[]`},
		{&core.JSONField{Name: "json"}, map[string]any{"k": []any{1, nil}}, `unknown`, `{"k":[1,null]}`, `null`},
		{&core.GeoPointField{Name: "geo_point"}, map[string]any{"lon": 1.5, "lat": 2}, `{ lon: number; lat: number }`, `{"lon":1.5,"lat":2}`, `{"lon":0,"lat":0}`},
	}
	col := core.NewBaseCollection("everything")
	var names []string
	for _, f := range fields {
		col.Fields.Add(f.f)
		names = append(names, f.f.GetName())
	}
	if err := app.Save(col); err != nil {
		t.Fatal(err)
	}
	full, empty := core.NewRecord(col), core.NewRecord(col)
	for _, f := range fields {
		if f.value != nil {
			full.Set(f.f.GetName(), f.value)
		}
	}
	empty.Set("select_req", "x")
	for _, r := range []*core.Record{full, empty} {
		if err := app.SaveNoValidate(r); err != nil { // the files do not exist
			t.Fatal(err)
		}
	}

	eng := pbsync.New(app, pbsync.Options{OpenRead: nativeOpenRead})
	pbsync.Query(eng, "all", func(*pbsync.QueryCtx, struct{}) (*pbsync.Node, error) {
		return pbsync.From("everything").Fields(names...).Node(), nil
	})
	if err := eng.Start(); err != nil {
		t.Fatal(err)
	}
	r, err := apis.NewRouter(app)
	if err != nil {
		t.Fatal(err)
	}
	r.GET("/sync", eng.HandleWS)
	mux, err := r.BuildMux()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(func() { srv.Close(); eng.Stop(); _ = app.ResetBootstrapState() })
	ts.app, ts.eng, ts.url = app, eng, "ws"+strings.TrimPrefix(srv.URL, "http")+"/sync"

	src, _, err := eng.TypeScript()
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, ts, uid(1))
	c.subWait("s", "all", nil)
	_, store := c.store("s")
	for _, f := range fields {
		name := f.f.GetName()
		if want := "\n      " + name + ": " + f.ts + ";\n"; !strings.Contains(string(src), want) {
			t.Errorf("no %q in\n%s", want, src)
		}
		for id, want := range map[string]string{full.Id: f.sent, empty.Id: f.empty} {
			if got, _ := json.Marshal(store[0][id].row[name]); want != "" && !sameJSON(got, want) {
				t.Errorf("%s is sent as %s, want %s", name, got, want)
			}
		}
	}
	rows := clientRows(t, ts, uid(1), "all", struct{}{})
	if out, ok := checkRows(t, src, map[string]string{"all": rows}); !ok {
		t.Fatalf("%s\n%s", out, rows)
	}
}

func sameJSON(a []byte, b string) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	ax, _ := json.Marshal(x)
	by, _ := json.Marshal(y)
	return bytes.Equal(ax, by)
}
