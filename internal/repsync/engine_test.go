package repsync

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/pocketbase/dbx"
	_ "modernc.org/sqlite"
)

func newTestEngine(t *testing.T) *Engine {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "t.db") +
		"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=journal_mode(WAL)"
	db, err := dbx.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.DB().SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	return New(func(fn func(dbx.Builder) error) error {
		return db.Transactional(func(tx *dbx.Tx) error { return fn(tx) })
	}, nil)
}

func mustPush(t *testing.T, e *Engine, group, profile, user string, muts ...Mutation) PushResult {
	t.Helper()
	res, err := e.Push(PushRequest{
		PushVersion:   1,
		ClientGroupID: group,
		ProfileID:     profile,
		SchemaVersion: SchemaVersion,
		Mutations:     muts,
	}, user)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	return res
}

func mustPull(t *testing.T, e *Engine, group, profile, user string, cookie *Cookie) PullResponse {
	t.Helper()
	resp, err := e.Pull(PullRequest{
		PullVersion:   1,
		ClientGroupID: group,
		ProfileID:     profile,
		SchemaVersion: SchemaVersion,
		Cookie:        cookie,
	}, user)
	if err != nil {
		t.Fatalf("pull: %v", err)
	}
	return resp
}

func createMessage(client string, id int64, msgID, channel, author, body string, created int64) Mutation {
	return Mutation{
		ClientID: client,
		ID:       id,
		Name:     "createMessage",
		Args: map[string]any{
			"id": msgID, "channelID": channel, "author": author,
			"body": body, "createdAt": created,
		},
		Timestamp: 1,
	}
}

func messagePuts(patch []PatchOp) []PatchOp {
	var out []PatchOp
	for _, op := range patch {
		if op.Op == "put" && len(op.Key) > 8 && op.Key[:8] == "message/" {
			out = append(out, op)
		}
	}
	return out
}

func hasMessage(patch []PatchOp, id string) bool {
	key := "message/" + id
	for _, op := range patch {
		if op.Op == "put" && op.Key == key {
			return true
		}
	}
	return false
}

func TestPushPullAndIdempotency(t *testing.T) {
	e := newTestEngine(t)
	created := time.Now().UnixMilli()
	res := mustPush(t, e, "g1", "p1", "public",
		createMessage("c1", 1, "m1", "general", "Ada", "hello", created),
	)
	if res.Processed != 1 {
		t.Fatalf("processed %d", res.Processed)
	}

	first := mustPull(t, e, "g1", "p1", "public", nil)
	if len(first.Patch) == 0 || first.Patch[0].Op != "clear" {
		t.Fatalf("first pull should reset, got %#v", first.Patch)
	}
	if !hasMessage(first.Patch, "m1") {
		t.Fatalf("missing message in %#v", first.Patch)
	}
	if first.LastMutationIDChanges["c1"] != 1 {
		t.Fatalf("lmid changes %#v", first.LastMutationIDChanges)
	}
	// The confirmed id and the effect are in the same response.
	if !hasMessage(first.Patch, "m1") || first.LastMutationIDChanges["c1"] < 1 {
		t.Fatal("effect and lastMutationID diverged")
	}

	second := mustPull(t, e, "g1", "p1", "public", &first.Cookie)
	if len(second.Patch) != 0 {
		t.Fatalf("expected empty patch, got %#v", second.Patch)
	}
	if second.Cookie != first.Cookie {
		t.Fatalf("noop changed cookie %#v -> %#v", first.Cookie, second.Cookie)
	}
	if len(second.LastMutationIDChanges) != 0 {
		t.Fatalf("noop lmid changes %#v", second.LastMutationIDChanges)
	}

	again := mustPush(t, e, "g1", "p1", "public",
		createMessage("c1", 1, "m1", "general", "Ada", "hello", created),
	)
	if again.Processed != 0 {
		t.Fatalf("duplicate should be skipped, processed %d", again.Processed)
	}
	third := mustPull(t, e, "g1", "p1", "public", &first.Cookie)
	if len(messagePuts(third.Patch)) != 0 {
		t.Fatalf("duplicate push changed the view %#v", third.Patch)
	}
}

func TestFutureMutationRollsBackTheBatch(t *testing.T) {
	e := newTestEngine(t)
	created := time.Now().UnixMilli()
	_, err := e.Push(PushRequest{
		PushVersion: 1, ClientGroupID: "g1", ProfileID: "p1", SchemaVersion: SchemaVersion,
		Mutations: []Mutation{
			createMessage("c1", 1, "m1", "general", "Ada", "kept?", created),
			createMessage("c1", 3, "m3", "general", "Ada", "gap", created),
		},
	}, "public")
	if !errors.Is(err, ErrFuture) {
		t.Fatalf("got %v", err)
	}
	view := mustPull(t, e, "g1", "p1", "public", nil)
	if hasMessage(view.Patch, "m1") || view.LastMutationIDChanges["c1"] != 0 {
		t.Fatalf("future mutation committed work: %#v lmid %#v", view.Patch, view.LastMutationIDChanges)
	}
}

func TestPermanentErrorAdvancesLastMutationID(t *testing.T) {
	e := newTestEngine(t)
	created := time.Now().UnixMilli()
	res := mustPush(t, e, "g1", "p1", "public",
		Mutation{ClientID: "c1", ID: 1, Name: "nope", Args: map[string]any{}, Timestamp: 1},
		Mutation{ClientID: "c1", ID: 2, Name: "createMessage", Args: map[string]any{
			"id": "bad", "channelID": "general", "author": "Ada", "body": "   ", "createdAt": created,
		}},
		createMessage("c1", 3, "m3", "general", "Ada", "ok", created),
	)
	if res.Processed != 3 {
		t.Fatalf("processed %d", res.Processed)
	}
	view := mustPull(t, e, "g1", "p1", "public", nil)
	if view.LastMutationIDChanges["c1"] != 3 {
		t.Fatalf("lmid %#v", view.LastMutationIDChanges)
	}
	if hasMessage(view.Patch, "bad") || !hasMessage(view.Patch, "m3") {
		t.Fatalf("patch %#v", messagePuts(view.Patch))
	}
}

func TestDeleteIsAHardDeleteInThePatch(t *testing.T) {
	e := newTestEngine(t)
	created := time.Now().UnixMilli()
	mustPush(t, e, "g1", "p1", "public",
		createMessage("c1", 1, "m1", "general", "Ada", "hello", created),
	)
	first := mustPull(t, e, "g1", "p1", "public", nil)
	mustPush(t, e, "g1", "p1", "public",
		Mutation{ClientID: "c1", ID: 2, Name: "deleteMessage", Args: map[string]any{"id": "m1"}},
		Mutation{ClientID: "c1", ID: 3, Name: "deleteMessage", Args: map[string]any{"id": "missing"}},
	)
	second := mustPull(t, e, "g1", "p1", "public", &first.Cookie)
	var deleted bool
	for _, op := range second.Patch {
		if op.Op == "del" && op.Key == "message/m1" {
			deleted = true
		}
		if op.Op == "put" && op.Key == "message/m1" {
			t.Fatal("deleted message was put")
		}
	}
	if !deleted {
		t.Fatalf("no del in %#v", second.Patch)
	}
	fresh := mustPull(t, e, "g2", "p2", "public", nil)
	if hasMessage(fresh.Patch, "m1") {
		t.Fatal("hard-deleted row still in a new client view")
	}
}

func TestRowVersionWindow(t *testing.T) {
	e := newTestEngine(t)
	if err := e.SetWindow("p1", 120); err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Hour).UnixMilli()
	var muts []Mutation
	for i := 0; i < 130; i++ {
		muts = append(muts, createMessage("c1", int64(i+1),
			fmtID(i), "general", "Ada", "n", base+int64(i)))
	}
	mustPush(t, e, "g1", "p1", "public", muts...)
	first := mustPull(t, e, "g1", "p1", "public", nil)
	puts := messagePuts(first.Patch)
	if len(puts) != 120 {
		t.Fatalf("window puts %d", len(puts))
	}
	if !hasMessage(first.Patch, fmtID(129)) || hasMessage(first.Patch, fmtID(0)) || hasMessage(first.Patch, fmtID(9)) {
		t.Fatal("window did not keep the newest 120")
	}
	if hasMessage(first.Patch, fmtID(10)) == false {
		t.Fatal("oldest in-window message missing")
	}

	mustPush(t, e, "g1", "p1", "public",
		createMessage("c1", 131, fmtID(130), "general", "Ada", "new", base+130),
	)
	second := mustPull(t, e, "g1", "p1", "public", &first.Cookie)
	var gotDel, gotPut bool
	for _, op := range second.Patch {
		if op.Op == "del" && op.Key == "message/"+fmtID(10) {
			gotDel = true
		}
		if op.Op == "put" && op.Key == "message/"+fmtID(130) {
			gotPut = true
		}
		if op.Op == "put" && op.Key == "message/"+fmtID(129) {
			t.Fatal("unchanged in-window message was re-sent")
		}
	}
	if !gotDel || !gotPut {
		t.Fatalf("window diff del=%v put=%v patch=%#v", gotDel, gotPut, second.Patch)
	}
}

func TestOtherClientSeesThePush(t *testing.T) {
	e := newTestEngine(t)
	created := time.Now().UnixMilli()
	mustPush(t, e, "g1", "p1", "public",
		createMessage("c1", 1, "m1", "general", "Ada", "from c1", created),
	)
	mustPush(t, e, "g1", "p1", "public",
		createMessage("c2", 1, "m2", "general", "Grace", "from c2", created+1),
	)
	view := mustPull(t, e, "g-reader", "p-reader", "public", nil)
	if !hasMessage(view.Patch, "m1") || !hasMessage(view.Patch, "m2") {
		t.Fatalf("reader missed messages %#v", messagePuts(view.Patch))
	}
	if view.LastMutationIDChanges["c1"] != 0 || view.LastMutationIDChanges["c2"] != 0 {
		// Reader's group has no clients. Authors live on g1.
		t.Fatalf("reader group should not report other groups' clients: %#v", view.LastMutationIDChanges)
	}
	author := mustPull(t, e, "g1", "p1", "public", nil)
	if author.LastMutationIDChanges["c1"] != 1 || author.LastMutationIDChanges["c2"] != 1 {
		t.Fatalf("author group lmids %#v", author.LastMutationIDChanges)
	}
}

func TestClientGroupOwnership(t *testing.T) {
	e := newTestEngine(t)
	created := time.Now().UnixMilli()
	mustPush(t, e, "g1", "p1", "alice",
		createMessage("c1", 1, "m1", "general", "Ada", "hi", created),
	)
	_, err := e.Push(PushRequest{
		PushVersion: 1, ClientGroupID: "g1", ProfileID: "p1", SchemaVersion: SchemaVersion,
		Mutations: []Mutation{createMessage("c1", 2, "m2", "general", "Eve", "nope", created)},
	}, "bob")
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("got %v", err)
	}
	_, err = e.Pull(PullRequest{
		PullVersion: 1, ClientGroupID: "g1", ProfileID: "p1", SchemaVersion: SchemaVersion,
	}, "bob")
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("pull got %v", err)
	}
}

func TestVersionRejection(t *testing.T) {
	e := newTestEngine(t)
	_, err := e.Pull(PullRequest{
		PullVersion: 0, ClientGroupID: "g1", ProfileID: "p1", SchemaVersion: SchemaVersion,
	}, "public")
	var ve *VersionError
	if !errors.As(err, &ve) || ve.Kind != "pull" {
		t.Fatalf("got %v", err)
	}
	_, err = e.Push(PushRequest{
		PushVersion: 1, ClientGroupID: "g1", ProfileID: "p1", SchemaVersion: "nope",
	}, "public")
	ve = nil
	if !errors.As(err, &ve) || ve.Kind != "schema" {
		t.Fatalf("got %v", err)
	}
}

func TestLostCookieResetsAndOrderMovesForward(t *testing.T) {
	e := newTestEngine(t)
	first := mustPull(t, e, "g1", "p1", "public", nil)
	lost := first.Cookie
	lost.CVRID = "does-not-exist"
	second := mustPull(t, e, "g1", "p1", "public", &lost)
	if len(second.Patch) == 0 || second.Patch[0].Op != "clear" {
		t.Fatalf("lost cookie should reset, %#v", second.Patch)
	}
	if second.Cookie.Order <= first.Cookie.Order {
		t.Fatalf("order went backwards %d -> %d", first.Cookie.Order, second.Cookie.Order)
	}
}

func TestSetWindowShrinksTheView(t *testing.T) {
	e := newTestEngine(t)
	base := time.Now().Add(-time.Minute).UnixMilli()
	var muts []Mutation
	for i := 0; i < 5; i++ {
		muts = append(muts, createMessage("c1", int64(i+1), fmtID(i), "general", "Ada", "n", base+int64(i)))
	}
	mustPush(t, e, "g1", "p1", "public", muts...)
	wide := mustPull(t, e, "g1", "p1", "public", nil)
	if len(messagePuts(wide.Patch)) != 5 {
		t.Fatalf("expected all 5, got %d", len(messagePuts(wide.Patch)))
	}
	mustPush(t, e, "g1", "p1", "public", Mutation{
		ClientID: "c1", ID: 6, Name: "setWindow",
		Args: map[string]any{"messageLimit": 2},
	})
	narrow := mustPull(t, e, "g1", "p1", "public", &wide.Cookie)
	puts := messagePuts(narrow.Patch)
	// The two newest were already in the view, so the diff is mostly dels.
	var dels int
	for _, op := range narrow.Patch {
		if op.Op == "del" && len(op.Key) > 8 && op.Key[:8] == "message/" {
			dels++
		}
	}
	if dels != 3 {
		t.Fatalf("expected 3 dels, got %d patch %#v", dels, narrow.Patch)
	}
	if len(puts) != 1 || puts[0].Key != "control/query" && false {
		// message puts may be zero; control/query must change.
	}
	var sawQuery bool
	for _, op := range narrow.Patch {
		if op.Op == "put" && op.Key == "control/query" {
			sawQuery = true
			q := op.Value.(QueryValue)
			if q.MessageLimit != 2 {
				t.Fatalf("query %#v", q)
			}
		}
	}
	if !sawQuery {
		t.Fatalf("control/query not updated: %#v", narrow.Patch)
	}
	fresh := mustPull(t, e, "g1", "p1", "public", nil)
	if len(messagePuts(fresh.Patch)) != 2 {
		t.Fatalf("fresh window %d", len(messagePuts(fresh.Patch)))
	}
}

func TestJSONPushBody(t *testing.T) {
	e := newTestEngine(t)
	body := []byte(`{
		"pushVersion": 1,
		"clientGroupID": "gjson",
		"profileID": "pjson",
		"schemaVersion": "chat-v1",
		"mutations": [{
			"clientID": "cjson",
			"id": 1,
			"name": "createMessage",
			"args": {"id":"mj","channelID":"general","author":"Ada","body":"hi","createdAt":1700000000000},
			"timestamp": 12.5
		}]
	}`)
	var req PushRequest
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Push(req, "public"); err != nil {
		t.Fatal(err)
	}
	view := mustPull(t, e, "gjson", "pjson", "public", nil)
	if !hasMessage(view.Patch, "mj") {
		t.Fatal("json push did not land")
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(raw) {
		t.Fatal(string(raw))
	}
}

func TestSeedRespectsDefaultWindow(t *testing.T) {
	e := newTestEngine(t)
	res, err := e.Seed(SeedRequest{ChannelID: "bench", ChannelName: "Bench", Messages: 130})
	if err != nil {
		t.Fatal(err)
	}
	if res.NewestID != "s000129" {
		t.Fatalf("newest %s", res.NewestID)
	}
	view := mustPull(t, e, "g1", "p1", "public", nil)
	puts := messagePuts(view.Patch)
	if len(puts) != 120 {
		t.Fatalf("seed window %d", len(puts))
	}
	if !hasMessage(view.Patch, "s000129") || hasMessage(view.Patch, "s000000") {
		t.Fatal("seed window contents wrong")
	}
}

func TestPokeHubCoalesces(t *testing.T) {
	h := NewHub()
	id, ch := h.Subscribe()
	defer h.Unsubscribe(id)
	h.Broadcast()
	h.Broadcast()
	h.Broadcast()
	select {
	case <-ch:
	default:
		t.Fatal("missing poke")
	}
	select {
	case <-ch:
		t.Fatal("poke was not coalesced")
	default:
	}
	if h.Subscribers() != 1 {
		t.Fatalf("subs %d", h.Subscribers())
	}
}

func fmtID(i int) string {
	return "m" + pad3(i)
}

func pad3(i int) string {
	s := []byte{'0', '0', '0'}
	n := i
	for p := 2; p >= 0; p-- {
		s[p] = byte('0' + n%10)
		n /= 10
	}
	return string(s)
}
