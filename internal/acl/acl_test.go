package acl

import (
	"testing"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

func TestDecide(t *testing.T) {
	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Cleanup()
	if err := Ensure(app); err != nil {
		t.Fatal(err)
	}

	owner := newUser(t, app, "ada@sable.test")
	reader := newUser(t, app, "bea@sable.test")
	stranger := newUser(t, app, "cy@sable.test")
	ownerToken := tokenOf(t, owner)
	readerToken := tokenOf(t, reader)
	strangerToken := tokenOf(t, stranger)

	open, err := Decide(app, "chat/general", "", false)
	if err != nil || !open.Allow || open.ReadOnly {
		t.Fatalf("missing doc: %+v %v", open, err)
	}
	forced, err := Decide(app, "chat/general", ownerToken, true)
	if err != nil || !forced.Allow || !forced.ReadOnly || forced.UserID != owner.Id {
		t.Fatalf("force read: %+v", forced)
	}
	stale, err := Decide(app, "chat/general", "not-a-jwt", false)
	if err != nil || !stale.Allow || stale.UserID != "" {
		t.Fatalf("stale token on public room: %+v %v", stale, err)
	}

	col, err := app.FindCollectionByNameOrId(CollectionName)
	if err != nil {
		t.Fatal(err)
	}
	rec := core.NewRecord(col)
	rec.Set("name", "chat/secret")
	rec.Set("public", false)
	rec.Set("owner", owner.Id)
	rec.Set("writers", []string{owner.Id})
	rec.Set("readers", []string{reader.Id})
	if err := app.Save(rec); err != nil {
		t.Fatal(err)
	}

	if got, err := Decide(app, "chat/secret", "", false); err != nil || got.Allow || got.Code != 4401 {
		t.Fatalf("anon private: %+v %v", got, err)
	}
	if got, err := Decide(app, "chat/secret", "not-a-jwt", false); err != nil || got.Allow || got.Code != 4401 {
		t.Fatalf("bad token private: %+v %v", got, err)
	}
	if got, err := Decide(app, "chat/secret", ownerToken, false); err != nil || !got.Allow || got.ReadOnly {
		t.Fatalf("owner: %+v %v", got, err)
	}
	if got, err := Decide(app, "chat/secret", readerToken, false); err != nil || !got.Allow || !got.ReadOnly {
		t.Fatalf("reader: %+v %v", got, err)
	}
	if got, err := Decide(app, "chat/secret", strangerToken, false); err != nil || got.Allow || got.Code != 4403 {
		t.Fatalf("stranger: %+v %v", got, err)
	}

	pub := core.NewRecord(col)
	pub.Set("name", "wiki/open")
	pub.Set("public", true)
	pub.Set("owner", owner.Id)
	if err := app.Save(pub); err != nil {
		t.Fatal(err)
	}
	if got, err := Decide(app, "wiki/open", "", false); err != nil || !got.Allow || got.ReadOnly {
		t.Fatalf("public row: %+v %v", got, err)
	}
	if got, err := Decide(app, "wiki/open", strangerToken, false); err != nil || !got.Allow || got.ReadOnly {
		t.Fatalf("public member-or-not: %+v %v", got, err)
	}
}

func newUser(t *testing.T, app core.App, email string) *core.Record {
	t.Helper()
	users, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		t.Fatal(err)
	}
	rec := core.NewRecord(users)
	rec.SetEmail(email)
	rec.SetPassword("correct-horse-battery")
	if err := app.Save(rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

func tokenOf(t *testing.T, rec *core.Record) string {
	t.Helper()
	tok, err := rec.NewAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	return tok
}
