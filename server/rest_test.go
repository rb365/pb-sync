package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

// PocketBase's record API must not be a way around the methods (sync/rest.go).

func (ts *testServer) rest(method, path, token string, body any) (int, map[string]any) {
	ts.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	base := "http" + strings.TrimSuffix(strings.TrimPrefix(ts.url, "ws"), "/sync")
	req, _ := http.NewRequest(method, base+path, rd)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		ts.t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

type restTry struct {
	method, path, token string
	body                any
}

var signup = map[string]any{"email": "stranger@example.test", "password": "stranger12345", "passwordConfirm": "stranger12345", "name": "Stranger"}

func TestRESTIsClosed(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 2, 2, nil)
	agent := ts.token(uid(2))
	spoof := map[string]any{"conversation": cid(1), "author": uid(1), "text": "spoofed by agent 2", "internal": true}
	msg := ts.ids("messages")[0]
	n := len(ts.ids("messages"))

	// The baseline's rules (serve --sync=off) are the hole: agent 2 writes an
	// internal note as agent 1, and a stranger signs up and lists the users.
	if err := applyRules(ts.app, "join"); err != nil {
		t.Fatal(err)
	}
	if code, rec := ts.rest("POST", "/api/collections/messages/records", agent, spoof); code != 200 || rec["author"] != uid(1) {
		t.Fatalf("with the baseline's rules the spoofed create should succeed: %d %v", code, rec)
	}
	n++

	// What Start does closes it on every path.
	if err := ts.eng.LockREST(); err != nil {
		t.Fatal(err)
	}
	for _, a := range []restTry{
		{"POST", "/api/collections/messages/records", agent, spoof},
		{"GET", "/api/collections/messages/records", agent, nil},
		{"GET", "/api/collections/messages/records/" + msg, agent, nil},
		{"PATCH", "/api/collections/messages/records/" + msg, agent, map[string]any{"text": "edited"}},
		{"DELETE", "/api/collections/messages/records/" + msg, agent, nil},
		{"GET", "/api/collections/conversations/records", agent, nil},
		{"GET", "/api/collections/inbox_last/records", agent, nil},
		{"GET", "/api/collections/roles/records", agent, nil},
		{"POST", "/api/collections/roles/records", agent, map[string]any{"user": uid(2), "role": "admin", "scope": "w1"}},
		{"GET", "/api/collections/users/records", agent, nil},
		{"PATCH", "/api/collections/users/records/" + uid(2), agent, map[string]any{"name": "renamed"}},
		{"POST", "/api/collections/users/records", "", signup},
	} {
		if code, body := ts.rest(a.method, a.path, a.token, a.body); code != 403 {
			t.Errorf("%s %s: got %d %v, want 403", a.method, a.path, code, body)
		}
	}
	if got := len(ts.ids("messages")); got != n {
		t.Errorf("%d messages, want %d", got, n)
	}

	// Logging in and refreshing the token are not record API calls.
	code, auth := ts.rest("POST", "/api/collections/users/auth-with-password", "", map[string]any{"identity": "agent0002@bench.test", "password": "benchpass123"})
	tok, _ := auth["token"].(string)
	if code != 200 || tok == "" {
		t.Fatalf("login: %d %v", code, auth)
	}
	if code, body := ts.rest("POST", "/api/collections/users/auth-refresh", tok, nil); code != 200 {
		t.Errorf("auth-refresh: %d %v", code, body)
	}

	// Superusers keep the REST API (the dashboard uses it).
	su, err := ts.app.FindCollectionByNameOrId(core.CollectionNameSuperusers)
	if err != nil {
		t.Fatal(err)
	}
	root := core.NewRecord(su)
	root.SetEmail("root@example.test")
	root.SetPassword("rootpass12345")
	if err := ts.app.Save(root); err != nil {
		t.Fatal(err)
	}
	rootTok, err := root.NewAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	if code, body := ts.rest("GET", "/api/collections/messages/records", rootTok, nil); code != 200 {
		t.Errorf("superuser list: %d %v", code, body)
	}

	// The sync socket is unaffected.
	c := dial(t, ts, uid(2))
	c.subWait("conv", "conversation", map[string]any{"conversation": cid(1)})
}

// Start itself closes the API: a new PocketBase "users" collection lets anyone sign up.
func TestRESTIsClosedAtStart(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 2, 1, 1, nil)
	if code, body := ts.rest("POST", "/api/collections/users/records", "", signup); code != 403 {
		t.Errorf("signup: got %d %v, want 403", code, body)
	}
	if code, body := ts.rest("GET", "/api/collections/users/records/"+uid(1), ts.token(uid(1)), nil); code != 403 {
		t.Errorf("view own record: got %d %v, want 403", code, body)
	}
}

// Options.OpenREST leaves a collection's rules to the application.
func TestRESTOpenCollection(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{OpenREST: []string{"users"}}, 2, 1, 1, nil)
	if code, body := ts.rest("POST", "/api/collections/users/records", "", signup); code != 200 {
		t.Errorf("signup with users open: got %d %v, want 200", code, body)
	}
	if code, body := ts.rest("GET", "/api/collections/messages/records", ts.token(uid(1)), nil); code != 403 {
		t.Errorf("messages: got %d %v, want 403", code, body)
	}
}
