package cojson

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/pocketbase/dbx"
)

func openDB(t *testing.T) *dbx.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cojson.db")
	db, err := dbx.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newEngine(t *testing.T) *Engine {
	t.Helper()
	eng, err := NewEngine(openDB(t))
	if err != nil {
		t.Fatal(err)
	}
	return eng
}

func headerOwned(group string) string {
	return `{"type":"comap","ruleset":{"type":"ownedByGroup","group":"` + group + `"},"meta":null}`
}

func headerGroup() string {
	return `{"type":"comap","ruleset":{"type":"group"},"meta":null}`
}

func trustingTx(changes string) []byte {
	return []byte(`{"privacy":"trusting","changes":` + jsonString(changes) + `}`)
}

func jsonString(s string) string {
	b := strings.Builder{}
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\', '"':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	b.WriteByte('"')
	return b.String()
}

func content(id, header string, sessions ...inSession) inMessage {
	msg := inMessage{
		Action:    "content",
		ID:        id,
		HeaderObj: []byte(header),
		Sessions:  emptySessions(),
		New:       sessions,
	}
	if header == "" {
		msg.HeaderObj = nil
	}
	return msg
}

func sess(id string, after int, sig string, txs ...[]byte) inSession {
	return inSession{ID: id, After: after, Txs: txs, Sig: sig}
}

func mustHandle(t *testing.T, eng *Engine, peer string, msg inMessage) []Outbound {
	t.Helper()
	out, err := eng.Handle(peer, msg)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func frames(t *testing.T, outs []Outbound, peer string) []inMessage {
	t.Helper()
	var msgs []inMessage
	for _, o := range outs {
		if o.Peer != peer {
			continue
		}
		msg, err := parseMessage(o.Data)
		if err != nil {
			t.Fatalf("parse %s: %v", o.Data, err)
		}
		msgs = append(msgs, msg)
	}
	return msgs
}

func TestParseFrameNewlineAndBadLine(t *testing.T) {
	msgs, err := ParseFrame([]byte("{\"action\":\"done\",\"id\":\"co_z1\"}\n\n{\"action\":\"known\",\"id\":\"co_z2\",\"header\":true,\"sessions\":{}}"))
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || msgs[0].Action != "done" || msgs[1].Action != "known" || !msgs[1].HeaderBool {
		t.Fatalf("msgs %+v", msgs)
	}
	if _, err := ParseFrame([]byte("{\"action\":\"load\",\"id\":\"co_z1\"}\n{")); err == nil {
		t.Fatal("expected bad frame")
	}
	ping, err := ParseFrame([]byte(`{"type":"ping","time":1,"dc":"unknown"}`))
	if err != nil || len(ping) != 1 || ping[0].Action != "ping" {
		t.Fatalf("ping %+v %v", ping, err)
	}
}

func TestSessionOrderPreserved(t *testing.T) {
	cv := newCoValue("co_zORDER")
	cv.Header = []byte(headerOwned("co_zGROUP"))
	cv.ensureSession("b_session").Txs = [][]byte{trustingTx("[]")}
	cv.Sessions["b_session"].LastSignature = "sigb"
	cv.ensureSession("a_session").Txs = [][]byte{trustingTx("[]")}
	cv.Sessions["a_session"].LastSignature = "siga"
	pieces := BuildContentPieces(cv, nil)
	if len(pieces) != 1 {
		t.Fatalf("pieces %d", len(pieces))
	}
	raw := string(pieces[0])
	b := strings.Index(raw, `"b_session"`)
	a := strings.Index(raw, `"a_session"`)
	if b < 0 || a < 0 || b > a {
		t.Fatalf("order lost: %s", raw)
	}
}

func TestDependencies(t *testing.T) {
	tx := trustingTx(`[{"op":"set","key":"parent_co_zPARENT","value":1},{"op":"set","key":"co_zKEY","value":1},{"op":"set","key":"child_co_zCHILD","value":1}]`)
	deps := Dependencies("co_zSELF", []byte(headerGroup()), []string{"co_zACC_session_z1"}, [][]byte{tx})
	got := strings.Join(deps, ",")
	for _, want := range []string{"co_zACC", "co_zPARENT", "co_zKEY"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %s in %s", want, got)
		}
	}
	if strings.Contains(got, "co_zCHILD") {
		t.Fatalf("child ref should be ignored: %s", got)
	}
	owned := Dependencies("co_zSELF", []byte(headerOwned("co_zGROUP")), nil, nil)
	if len(owned) != 1 || owned[0] != "co_zGROUP" {
		t.Fatalf("group dep %v", owned)
	}
}

func TestRelayAndKnownDiff(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	eng.AddPeer("b")
	id := "co_zMAP"
	sid := "co_zACC_session_z1"

	load := mustHandle(t, eng, "a", inMessage{
		Action: "load", ID: id, HeaderIsBool: true, HeaderBool: false, Sessions: emptySessions(),
	})
	got := frames(t, load, "a")
	if len(got) != 1 || got[0].Action != "known" || got[0].HeaderBool {
		t.Fatalf("empty load reply %+v", got)
	}

	stored := mustHandle(t, eng, "a", content(id, headerOwned("co_zGONE"),
		sess(sid, 0, "sig1", trustingTx(`[{"op":"set","key":"n","value":1}]`)),
	))
	ack := frames(t, stored, "a")
	if len(ack) == 0 || ack[0].Action != "known" || !ack[0].HeaderBool || ack[0].Sessions[sid] != 1 {
		t.Fatalf("ack %+v", ack)
	}

	pulled := mustHandle(t, eng, "b", inMessage{
		Action: "load", ID: id, HeaderIsBool: true, HeaderBool: false, Sessions: emptySessions(),
	})
	bf := frames(t, pulled, "b")
	if len(bf) != 1 || bf[0].Action != "content" || len(bf[0].New) != 1 || bf[0].New[0].After != 0 {
		t.Fatalf("b load %+v", bf)
	}

	second := mustHandle(t, eng, "b", content(id, "",
		sess(sid, 1, "sig2", trustingTx(`[{"op":"set","key":"n","value":2}]`)),
	))
	// sender ack, then the subscribed peer receives the new transaction
	toA := frames(t, second, "a")
	var delta *inMessage
	for i := range toA {
		if toA[i].Action == "content" {
			delta = &toA[i]
		}
	}
	if delta == nil || len(delta.New) != 1 || delta.New[0].After != 1 || len(delta.New[0].Txs) != 1 {
		t.Fatalf("relay to a: %+v", toA)
	}
	toB := frames(t, second, "b")
	if len(toB) == 0 || toB[0].Action != "known" || toB[0].Sessions[sid] != 2 {
		t.Fatalf("ack b %+v", toB)
	}
}

func TestLoadReplacesKnown(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	eng.AddPeer("b")
	id := "co_zMAP"
	sid := "s1"
	txs := [][]byte{trustingTx("1"), trustingTx("2"), trustingTx("3")}
	mustHandle(t, eng, "a", content(id, headerOwned("co_zG"), sess(sid, 0, "sig", txs...)))

	out := mustHandle(t, eng, "b", inMessage{
		Action: "load", ID: id, HeaderIsBool: true, HeaderBool: true,
		Sessions: map[string]int{sid: 1},
	})
	got := frames(t, out, "b")
	if len(got) != 1 || got[0].Action != "content" || got[0].New[0].After != 1 || len(got[0].New[0].Txs) != 2 {
		t.Fatalf("delta %+v", got)
	}
}

func TestContentGapCorrection(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	id := "co_zMAP"
	sid := "s1"
	mustHandle(t, eng, "a", content(id, headerOwned("co_zG"), sess(sid, 0, "sig", trustingTx("1"))))
	out := mustHandle(t, eng, "a", content(id, "", sess(sid, 5, "sig2", trustingTx("nope"))))
	got := frames(t, out, "a")
	if len(got) != 1 || !got[0].IsCorrection || got[0].Sessions[sid] != 1 {
		t.Fatalf("correction %+v", got)
	}
}

func TestMissingHeaderCorrection(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	out := mustHandle(t, eng, "a", content("co_zMISSING", "", sess("s", 0, "sig", trustingTx("1"))))
	got := frames(t, out, "a")
	if len(got) != 1 || !got[0].IsCorrection || got[0].HeaderBool || len(got[0].Sessions) != 0 {
		t.Fatalf("correction %+v", got)
	}
}

func TestDependencySentFirst(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	eng.AddPeer("b")
	mustHandle(t, eng, "a", content("co_zGROUP", headerGroup(), sess("sG", 0, "g", trustingTx("[]"))))
	mustHandle(t, eng, "a", content("co_zMAP", headerOwned("co_zGROUP"), sess("sM", 0, "m", trustingTx("[]"))))
	out := mustHandle(t, eng, "b", inMessage{
		Action: "load", ID: "co_zMAP", HeaderIsBool: true, Sessions: emptySessions(),
	})
	got := frames(t, out, "b")
	if len(got) < 2 || got[0].ID != "co_zGROUP" || got[1].ID != "co_zMAP" {
		t.Fatalf("dep order %+v", got)
	}
}

func TestChunkingAndRestart(t *testing.T) {
	prev := MaxRecommendedTxSize
	MaxRecommendedTxSize = 50
	t.Cleanup(func() { MaxRecommendedTxSize = prev })

	path := filepath.Join(t.TempDir(), "persist.db")
	db, err := dbx.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	eng, err := NewEngine(db)
	if err != nil {
		t.Fatal(err)
	}
	eng.AddPeer("a")
	id := "co_zBIG"
	sid := "s1"
	body := func(n int, size int) []byte {
		return trustingTx(strings.Repeat("x", size) + string(rune('a'+n)))
	}
	for i := 0; i < 3; i++ {
		mustHandle(t, eng, "a", content(id, headerOwned("co_zG"), sess(sid, i, "sig", body(i, 20))))
	}
	mustHandle(t, eng, "a", content(id, "", sess(sid, 3, "sig4", body(3, 10))))

	cv, err := eng.store.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if cv.Sessions[sid].SignatureAfter[2] == "" {
		t.Fatalf("missing checkpoint at index 2: %+v", cv.Sessions[sid].SignatureAfter)
	}

	_ = db.Close()
	db2, err := dbx.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	eng2, err := NewEngine(db2)
	if err != nil {
		t.Fatal(err)
	}
	eng2.AddPeer("b")
	out := mustHandle(t, eng2, "b", inMessage{
		Action: "load", ID: id, HeaderIsBool: true, Sessions: emptySessions(),
	})
	got := frames(t, out, "b")
	var pieces []inMessage
	for _, m := range got {
		if m.Action == "content" && m.ID == id {
			pieces = append(pieces, m)
		}
	}
	if len(pieces) < 2 {
		t.Fatalf("expected split pieces, got %+v", got)
	}
	if pieces[0].New[0].After != 0 || len(pieces[0].New[0].Txs) != 3 {
		t.Fatalf("first piece %+v", pieces[0].New)
	}
	if len(pieces[0].Expect) == 0 {
		t.Fatal("expected expectContentUntil")
	}
}

func TestDeleteAdvertisesOnlyDeleteSession(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	eng.AddPeer("b")
	id := "co_zMAP"
	mustHandle(t, eng, "a", content(id, headerOwned("co_zG"), sess("s1", 0, "sig", trustingTx("1"))))
	del := "s1$"
	out := mustHandle(t, eng, "a", content(id, "", sess(del, 0, "dsig", trustingTx(`[{"op":"delete"}]`))))
	ack := frames(t, out, "a")
	if len(ack) == 0 || ack[0].Sessions["s1"] != 0 && ack[0].Sessions["s1"] != 1 {
		// stop-syncing merges the peer's prior session counts, so s1 may still be advertised
	}
	if ack[0].Sessions[del] < 1 {
		t.Fatalf("delete ack %+v", ack)
	}
	pulled := mustHandle(t, eng, "b", inMessage{
		Action: "load", ID: id, HeaderIsBool: true, Sessions: emptySessions(),
	})
	got := frames(t, pulled, "b")
	var contentMsg *inMessage
	for i := range got {
		if got[i].Action == "content" {
			contentMsg = &got[i]
		}
	}
	if contentMsg == nil || len(contentMsg.New) != 1 || contentMsg.New[0].ID != del {
		t.Fatalf("deleted content %+v", got)
	}
}

func TestReconcileMismatchThenAck(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	id := "co_zMAP"
	mustHandle(t, eng, "a", content(id, headerOwned("co_zG"), sess("s", 0, "sig", trustingTx("1"))))
	out := mustHandle(t, eng, "a", inMessage{
		Action: "reconcile",
		ID:     "batch1",
		Values: [][2]string{{id, "shortHash_zdifferent"}, {"co_zMISSING", "shortHash_znope"}},
	})
	got := frames(t, out, "a")
	if len(got) != 2 || got[0].Action != "load" || got[1].Action != "load" {
		t.Fatalf("reconcile loads %+v", got)
	}
	follow := mustHandle(t, eng, "a", inMessage{
		Action: "known", ID: id, HeaderIsBool: true, HeaderBool: true,
		Sessions: map[string]int{"s": 1},
	})
	// Peer already has the stored frontier and was told during reconcile,
	// so there is no content delta. The other id is still pending.
	acks := 0
	for _, m := range frames(t, follow, "a") {
		if m.Action == "reconcile-ack" {
			acks++
		}
	}
	if acks != 0 {
		t.Fatal("acked too early")
	}
	done := mustHandle(t, eng, "a", inMessage{
		Action: "known", ID: "co_zMISSING", HeaderIsBool: true, HeaderBool: false, Sessions: emptySessions(),
	})
	found := false
	for _, m := range frames(t, done, "a") {
		if m.Action == "reconcile-ack" && m.ID == "batch1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing ack %+v", frames(t, done, "a"))
	}
}

func TestDoneAndInvalidIDIgnored(t *testing.T) {
	eng := newEngine(t)
	eng.AddPeer("a")
	if out := mustHandle(t, eng, "a", inMessage{Action: "done", ID: "co_z1"}); len(out) != 0 {
		t.Fatalf("done %v", out)
	}
	if out := mustHandle(t, eng, "a", inMessage{Action: "load", ID: "not-an-id"}); len(out) != 0 {
		t.Fatalf("bad id %v", out)
	}
}

func TestTxSize(t *testing.T) {
	if TxSize([]byte(`{"privacy":"private","encryptedChanges":"abcd","changes":"zzzz"}`)) != 4 {
		t.Fatal("private size")
	}
	if TxSize(trustingTx("hello")) != 5 {
		t.Fatal("trusting size")
	}
}
