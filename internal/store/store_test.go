package store

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
)

const testApp = "11111111-1111-4111-8111-111111111111"

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "instant.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func blobAttr(id, etype, label, checked string, unique, indexed bool) map[string]any {
	return map[string]any{
		"id":                id,
		"value-type":        "blob",
		"cardinality":       "one",
		"forward-identity":  []any{id + "-ident", etype, label},
		"unique?":           unique,
		"index?":            indexed,
		"checked-data-type": checked,
	}
}

func refAttr(id, fwdEtype, fwdLabel, revEtype, revLabel, card string, unique bool) map[string]any {
	return map[string]any{
		"id":               id,
		"value-type":       "ref",
		"cardinality":      card,
		"forward-identity": []any{id + "-fwd", fwdEtype, fwdLabel},
		"reverse-identity": []any{id + "-rev", revEtype, revLabel},
		"unique?":          unique,
		"index?":           false,
	}
}

func mustTx(t *testing.T, s *Store, steps []any) TxResult {
	t.Helper()
	res, err := s.Transact(testApp, steps)
	if err != nil {
		t.Fatalf("transact: %v", err)
	}
	return res
}

func mustQuery(t *testing.T, s *Store, q any) Result {
	t.Helper()
	raw, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	res, err := s.Query(testApp, raw)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	return res
}

func entitiesWith(triples []Triple, attrID string) map[string]bool {
	out := map[string]bool{}
	for _, t := range triples {
		if t.AttrID == attrID {
			out[t.EntityID] = true
		}
	}
	return out
}

func valueOf(triples []Triple, eid, attrID string) (any, bool) {
	for _, t := range triples {
		if t.EntityID == eid && t.AttrID == attrID {
			return t.Value, true
		}
	}
	return nil, false
}

func TestEncodeCanonicalNumbersAndMaps(t *testing.T) {
	a, _, err := EncodeValue(map[string]any{"b": float64(2), "a": float64(1)})
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := EncodeValue(map[string]any{"a": int64(1), "b": json.Number("2")})
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("canonical mismatch %s vs %s", a, b)
	}
	if a != `{"a":1,"b":2}` {
		t.Fatalf("got %s", a)
	}
}

func TestQueryOrderLimitAndWhere(t *testing.T) {
	s := testStore(t)
	const (
		msgID   = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
		bodyID  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2"
		created = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3"
		m1      = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1"
		m2      = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2"
		m3      = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb3"
	)
	mustTx(t, s, []any{
		[]any{"add-attr", blobAttr(msgID, "messages", "id", "", true, true)},
		[]any{"add-attr", blobAttr(bodyID, "messages", "body", "string", false, false)},
		[]any{"add-attr", blobAttr(created, "messages", "createdAt", "number", false, true)},
		[]any{"add-triple", m1, msgID, m1},
		[]any{"add-triple", m1, bodyID, "one"},
		[]any{"add-triple", m1, created, 1},
		[]any{"add-triple", m2, msgID, m2},
		[]any{"add-triple", m2, bodyID, "two"},
		[]any{"add-triple", m2, created, 2},
		[]any{"add-triple", m3, msgID, m3},
		[]any{"add-triple", m3, bodyID, "three"},
		[]any{"add-triple", m3, created, 3},
	})

	res := mustQuery(t, s, map[string]any{
		"messages": map[string]any{
			"$": map[string]any{
				"where": map[string]any{"createdAt": map[string]any{"$gt": 1}},
				"order": map[string]any{"createdAt": "desc"},
				"limit": 1,
			},
		},
	})
	got := entitiesWith(res.Triples, msgID)
	if len(got) != 1 || !got[m3] {
		t.Fatalf("expected only m3, got %#v", got)
	}
	if v, ok := valueOf(res.Triples, m3, bodyID); !ok || v != "three" {
		t.Fatalf("body = %#v", v)
	}

	orRes := mustQuery(t, s, map[string]any{
		"messages": map[string]any{
			"$": map[string]any{
				"where": map[string]any{"or": []any{
					map[string]any{"body": "one"},
					map[string]any{"body": "three"},
				}},
			},
		},
	})
	orGot := entitiesWith(orRes.Triples, msgID)
	if len(orGot) != 2 || !orGot[m1] || !orGot[m3] {
		t.Fatalf("or query = %#v", orGot)
	}
}

func TestNestedLinkAndRefWhere(t *testing.T) {
	s := testStore(t)
	const (
		pid     = "cccccccc-cccc-4ccc-8ccc-ccccccccccc1"
		pname   = "cccccccc-cccc-4ccc-8ccc-ccccccccccc2"
		mid     = "dddddddd-dddd-4ddd-8ddd-ddddddddddd1"
		mbody   = "dddddddd-dddd-4ddd-8ddd-ddddddddddd2"
		mcreate = "dddddddd-dddd-4ddd-8ddd-ddddddddddd3"
		mauth   = "dddddddd-dddd-4ddd-8ddd-ddddddddddd4"
		profile = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee1"
		msg     = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee2"
		other   = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee3"
		prof2   = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee4"
	)
	mustTx(t, s, []any{
		[]any{"add-attr", blobAttr(pid, "profiles", "id", "", true, true)},
		[]any{"add-attr", blobAttr(pname, "profiles", "name", "string", true, false)},
		[]any{"add-attr", blobAttr(mid, "messages", "id", "", true, true)},
		[]any{"add-attr", blobAttr(mbody, "messages", "body", "string", false, false)},
		[]any{"add-attr", blobAttr(mcreate, "messages", "createdAt", "number", false, true)},
		[]any{"add-attr", refAttr(mauth, "messages", "author", "profiles", "messages", "one", false)},
		[]any{"add-triple", profile, pid, profile},
		[]any{"add-triple", profile, pname, "Ada"},
		[]any{"add-triple", prof2, pid, prof2},
		[]any{"add-triple", prof2, pname, "Bea"},
		[]any{"add-triple", msg, mid, msg},
		[]any{"add-triple", msg, mbody, "hello"},
		[]any{"add-triple", msg, mcreate, 10},
		[]any{"add-triple", msg, mauth, profile},
		[]any{"add-triple", other, mid, other},
		[]any{"add-triple", other, mbody, "nope"},
		[]any{"add-triple", other, mcreate, 11},
		[]any{"add-triple", other, mauth, prof2},
	})

	res := mustQuery(t, s, map[string]any{
		"messages": map[string]any{
			"$": map[string]any{
				"where": map[string]any{"author": profile},
				"order": map[string]any{"createdAt": "desc"},
			},
			"author": map[string]any{},
		},
	})
	msgs := entitiesWith(res.Triples, mid)
	if len(msgs) != 1 || !msgs[msg] {
		t.Fatalf("messages = %#v", msgs)
	}
	if v, ok := valueOf(res.Triples, profile, pname); !ok || v != "Ada" {
		t.Fatalf("author name = %#v ok=%v", v, ok)
	}
	if entitiesWith(res.Triples, pid)[prof2] {
		t.Fatal("unrelated profile was included")
	}

	rev := mustQuery(t, s, map[string]any{
		"profiles": map[string]any{
			"$": map[string]any{"where": map[string]any{"messages": msg}},
		},
	})
	profs := entitiesWith(rev.Triples, pid)
	if len(profs) != 1 || !profs[profile] {
		t.Fatalf("reverse where = %#v", profs)
	}
}

func TestCardinalityUniqueRollbackDeleteLookupMerge(t *testing.T) {
	s := testStore(t)
	const (
		pid   = "ffffffff-ffff-4fff-8fff-fffffffffff1"
		pname = "ffffffff-ffff-4fff-8fff-fffffffffff2"
		pmeta = "ffffffff-ffff-4fff-8fff-fffffffffff3"
		mid   = "ffffffff-ffff-4fff-8fff-fffffffffff4"
		mauth = "ffffffff-ffff-4fff-8fff-fffffffffff5"
		ada   = "12121212-1212-4121-8121-121212121212"
		bea   = "34343434-3434-4343-8343-343434343434"
		msg   = "56565656-5656-4565-8565-565656565656"
	)
	meta := map[string]any{
		"id":                pmeta,
		"value-type":        "blob",
		"cardinality":       "one",
		"forward-identity":  []any{"meta-ident-0000-4000-8000-000000000001", "profiles", "meta"},
		"checked-data-type": "json",
	}
	mustTx(t, s, []any{
		[]any{"add-attr", blobAttr(pid, "profiles", "id", "", true, true)},
		[]any{"add-attr", blobAttr(pname, "profiles", "name", "string", true, true)},
		[]any{"add-attr", meta},
		[]any{"add-attr", blobAttr(mid, "messages", "id", "", true, true)},
		[]any{"add-attr", refAttr(mauth, "messages", "author", "profiles", "messages", "one", false)},
		[]any{"add-triple", ada, pid, ada, map[string]any{"mode": "create"}},
		[]any{"add-triple", ada, pname, "Ada", map[string]any{"mode": "create"}},
		[]any{"add-triple", ada, pmeta, map[string]any{"a": 1, "b": map[string]any{"c": 1}}},
	})

	_, err := s.Transact(testApp, []any{
		[]any{"add-triple", bea, pid, bea, map[string]any{"mode": "create"}},
		[]any{"add-triple", bea, pname, "Ada", map[string]any{"mode": "create"}},
	})
	var se *Error
	if !errors.As(err, &se) || se.Type != "record-not-unique" {
		t.Fatalf("unique error = %v", err)
	}
	if ok, _ := s.HasEntity(testApp, bea); ok {
		t.Fatal("failed unique transaction was committed")
	}

	mustTx(t, s, []any{
		[]any{"add-triple", ada, pname, "Ada Lovelace"},
		[]any{"deep-merge-triple", ada, pmeta, map[string]any{"b": map[string]any{"d": 2}, "e": 3}},
		[]any{"add-triple", msg, mid, msg},
		[]any{"add-triple", msg, mauth, []any{pname, "Ada Lovelace"}},
	})
	res := mustQuery(t, s, map[string]any{"profiles": map[string]any{}})
	if v, _ := valueOf(res.Triples, ada, pname); v != "Ada Lovelace" {
		t.Fatalf("replaced name = %#v", v)
	}
	metaVal, _ := valueOf(res.Triples, ada, pmeta)
	mb, _ := json.Marshal(metaVal)
	var got map[string]any
	if err := json.Unmarshal(mb, &got); err != nil {
		t.Fatal(err)
	}
	if got["a"] == nil || got["e"] == nil {
		t.Fatalf("merge = %#v", got)
	}
	b, _ := got["b"].(map[string]any)
	if b["c"] == nil || b["d"] == nil {
		t.Fatalf("deep merge b = %#v", got["b"])
	}

	_, err = s.Transact(testApp, []any{
		[]any{"add-triple", ada, pname, "nope", map[string]any{"mode": "create"}},
	})
	if !errors.As(err, &se) {
		t.Fatalf("mode create on existing entity: %v", err)
	}

	mustTx(t, s, []any{
		[]any{"retract-triple", msg, mauth, ada},
	})
	afterUnlink := mustQuery(t, s, map[string]any{"messages": map[string]any{}})
	if _, ok := valueOf(afterUnlink.Triples, msg, mauth); ok {
		t.Fatal("unlink left the ref triple")
	}
	if _, ok := valueOf(afterUnlink.Triples, msg, mid); !ok {
		t.Fatal("unlink removed the message")
	}

	mustTx(t, s, []any{
		[]any{"add-triple", msg, mauth, ada},
		[]any{"delete-entity", ada},
	})
	left := mustQuery(t, s, map[string]any{
		"messages": map[string]any{},
		"profiles": map[string]any{},
	})
	if entitiesWith(left.Triples, pid)[ada] {
		t.Fatal("profile survived delete")
	}
	if _, ok := valueOf(left.Triples, msg, mauth); ok {
		t.Fatal("incoming ref survived delete-entity")
	}
	if _, ok := valueOf(left.Triples, msg, mid); !ok {
		t.Fatal("message was deleted along with the author")
	}
}

func TestAddAttrIdempotentAndLookup(t *testing.T) {
	s := testStore(t)
	attr := blobAttr("abababab-abab-4aba-8aba-abababababab", "notes", "id", "", true, true)
	mustTx(t, s, []any{[]any{"add-attr", attr}})
	res := mustTx(t, s, []any{[]any{"add-attr", attr}})
	if !res.AttrsChanged {
		// Same id is a no-op and does not mark attrs changed.
	}
	attrs, err := s.ClientAttrs(testApp)
	if err != nil {
		t.Fatal(err)
	}
	if len(attrs) != 1 {
		b, _ := json.MarshalIndent(attrs, "", "  ")
		t.Fatalf("attrs = %d\n%s", len(attrs), b)
	}
	dup := blobAttr("cdcdcdcd-cdcd-4cdc-8cdc-cdcdcdcdcdcd", "notes", "id", "", true, true)
	_, err = s.Transact(testApp, []any{[]any{"add-attr", dup}})
	var se *Error
	if !errors.As(err, &se) {
		t.Fatalf("duplicate forward identity: %v", err)
	}
}

func TestLikeNullAndIn(t *testing.T) {
	s := testStore(t)
	const (
		idA  = "aaaaaaaa-1111-4111-8111-aaaaaaaaaaa1"
		name = "aaaaaaaa-1111-4111-8111-aaaaaaaaaaa2"
		e1   = "bbbbbbbb-1111-4111-8111-bbbbbbbbbbb1"
		e2   = "bbbbbbbb-1111-4111-8111-bbbbbbbbbbb2"
	)
	mustTx(t, s, []any{
		[]any{"add-attr", blobAttr(idA, "items", "id", "", true, true)},
		[]any{"add-attr", blobAttr(name, "items", "name", "string", false, false)},
		[]any{"add-triple", e1, idA, e1},
		[]any{"add-triple", e1, name, "Alpha"},
		[]any{"add-triple", e2, idA, e2},
	})
	like := mustQuery(t, s, map[string]any{
		"items": map[string]any{"$": map[string]any{"where": map[string]any{"name": map[string]any{"$ilike": "alp%"}}}},
	})
	if !entitiesWith(like.Triples, idA)[e1] || entitiesWith(like.Triples, idA)[e2] {
		t.Fatalf("like = %#v", entitiesWith(like.Triples, idA))
	}
	nulls := mustQuery(t, s, map[string]any{
		"items": map[string]any{"$": map[string]any{"where": map[string]any{"name": map[string]any{"$isNull": true}}}},
	})
	got := entitiesWith(nulls.Triples, idA)
	if !got[e2] || got[e1] {
		t.Fatalf("null = %#v", got)
	}
	in := mustQuery(t, s, map[string]any{
		"items": map[string]any{"$": map[string]any{"where": map[string]any{"name": map[string]any{"$in": []any{"Alpha", "Nope"}}}}},
	})
	if !entitiesWith(in.Triples, idA)[e1] {
		t.Fatal("missing $in match")
	}
	ne := mustQuery(t, s, map[string]any{
		"items": map[string]any{"$": map[string]any{"where": map[string]any{"name": map[string]any{"$ne": "Alpha"}}}},
	})
	if !entitiesWith(ne.Triples, idA)[e2] || entitiesWith(ne.Triples, idA)[e1] {
		t.Fatalf("$ne = %#v", entitiesWith(ne.Triples, idA))
	}
}

func TestUnknownOrderIsEmpty(t *testing.T) {
	s := testStore(t)
	res := mustQuery(t, s, map[string]any{
		"messages": map[string]any{"$": map[string]any{"order": map[string]any{"createdAt": "desc"}, "limit": 10}},
	})
	if len(res.Triples) != 0 {
		t.Fatalf("unknown order attr returned %#v", res.Triples)
	}
}

func TestNestedWhereErrors(t *testing.T) {
	s := testStore(t)
	mustTx(t, s, []any{
		[]any{"add-attr", blobAttr("aaaaaaaa-2222-4222-8222-aaaaaaaaaaa1", "messages", "id", "", true, true)},
		[]any{"add-attr", blobAttr("aaaaaaaa-2222-4222-8222-aaaaaaaaaaa2", "messages", "author", "json", false, false)},
	})
	raw, _ := json.Marshal(map[string]any{
		"messages": map[string]any{"$": map[string]any{"where": map[string]any{"author": map[string]any{"name": "Ada"}}}},
	})
	res, err := s.Query(testApp, raw)
	var se *Error
	if !errors.As(err, &se) {
		b, _ := json.Marshal(res.Wire)
		t.Fatalf("expected validation error, got %v wire=%s", err, b)
	}
}
