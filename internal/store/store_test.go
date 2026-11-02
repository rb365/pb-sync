package store_test

import (
	"testing"

	"github.com/pocketbase/pocketbase/core"
	_ "github.com/pocketbase/pocketbase/migrations"
	"zero-pocketbase/internal/chat"
	"zero-pocketbase/internal/lexi"
	"zero-pocketbase/internal/store"
)

func testStore(t *testing.T) *store.Store {
	t.Helper()
	app := core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir()})
	if err := app.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := app.RunAllMigrations(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.ResetBootstrapState() })
	reg := chat.Registry{}
	st := store.New(app, reg, reg)
	if err := st.Ensure(); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestMutateAndDiff(t *testing.T) {
	st := testStore(t)
	if err := chat.Seed(st); err != nil {
		t.Fatal(err)
	}
	head, err := st.Head()
	if err != nil || head < 1 {
		t.Fatalf("head %d err %v", head, err)
	}
	failed, err := st.ApplyQueries("g1", "c1", []store.QueryOp{{
		Op:   "put",
		Hash: "h-channels",
		Name: "channel.list",
		Args: []any{},
	}})
	if err != nil || len(failed) > 0 {
		t.Fatalf("queries %v %v", failed, err)
	}
	plan, err := st.SyncFor("g1", "c1", -1)
	if err != nil {
		t.Fatal(err)
	}
	if plan.BaseCookie != nil {
		t.Fatalf("base cookie %+v", plan.BaseCookie)
	}
	if plan.Empty || len(plan.Rows) == 0 {
		t.Fatalf("expected rows, %+v", plan.Got)
	}
	var channels int
	for _, row := range plan.Rows {
		if row.Table == "channel" && row.Op == "put" {
			channels++
		}
	}
	if channels != 3 {
		t.Fatalf("channels %d", channels)
	}
	cookie, _ := lexi.Encode(lexi.Version(plan.Version))
	if plan.Cookie != cookie {
		t.Fatalf("cookie %s vs %s", plan.Cookie, cookie)
	}

	// Caught up: same cookie, empty patch.
	again, err := st.SyncFor("g1", "c1", plan.Version)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Empty || again.Version != plan.Version {
		t.Fatalf("expected empty catch-up, empty=%v ver=%d rows=%d", again.Empty, again.Version, len(again.Rows))
	}

	res, err := st.Push("g1", []store.Mutation{{
		Type:     "custom",
		ID:       1,
		ClientID: "c1",
		Name:     "message.send",
		Args: []any{map[string]any{
			"id": "msg000000000001", "channelID": "general", "authorID": "ada",
			"body": "from the test", "createdAt": float64(1_800_000_000_000),
		}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res[0].Result["data"]; !ok {
		t.Fatalf("result %#v", res[0].Result)
	}
	dup, err := st.Push("g1", []store.Mutation{{
		Type: "custom", ID: 1, ClientID: "c1", Name: "message.send",
		Args: []any{map[string]any{"id": "msg000000000001"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if dup[0].Result["error"] != "alreadyProcessed" {
		t.Fatalf("dup %#v", dup[0].Result)
	}
	ooo, err := st.Push("g1", []store.Mutation{{
		Type: "custom", ID: 9, ClientID: "c1", Name: "message.send", Args: []any{},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if ooo[0].Result["error"] != "oooMutation" {
		t.Fatalf("ooo %#v", ooo[0].Result)
	}

	failed, err = st.ApplyQueries("g1", "c1", []store.QueryOp{{
		Op: "put", Hash: "h-msgs", Name: "message.byChannel",
		Args: []any{map[string]any{"channelID": "general"}},
	}})
	if err != nil || len(failed) > 0 {
		t.Fatalf("msg query %v %v", failed, err)
	}
	next, err := st.SyncFor("g1", "c1", plan.Version)
	if err != nil {
		t.Fatal(err)
	}
	if next.Version <= plan.Version {
		t.Fatalf("version did not advance: %d -> %d", plan.Version, next.Version)
	}
	if next.LMIDs["c1"] != 1 {
		t.Fatalf("lmid %#v", next.LMIDs)
	}
	found := false
	var nmsg int
	for _, row := range next.Rows {
		if row.Table == "message" && row.Op == "put" {
			nmsg++
			if row.Row["id"] == "msg000000000001" {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("new message missing from poke")
	}
	if nmsg > 120 {
		t.Fatalf("shipped %d messages, want at most 120", nmsg)
	}
}

func TestUnknownMutatorConsumesLMID(t *testing.T) {
	st := testStore(t)
	res, err := st.Push("g", []store.Mutation{{
		Type: "custom", ID: 1, ClientID: "c", Name: "nope",
		Args: []any{map[string]any{}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Result["error"] != "app" {
		t.Fatalf("%#v", res[0].Result)
	}
	again, err := st.Push("g", []store.Mutation{{
		Type: "custom", ID: 1, ClientID: "c", Name: "nope", Args: []any{},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if again[0].Result["error"] != "alreadyProcessed" {
		t.Fatalf("%#v", again[0].Result)
	}
}
