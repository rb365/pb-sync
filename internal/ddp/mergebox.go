package ddp

import (
	"reflect"
	"slices"

	"pocketddp/internal/ejson"
)

// Snapshot is collection -> document id -> fields.
type Snapshot map[string]map[string]map[string]any

// View is the set of documents one subscription currently contributes.
// Order lists document ids for collections that must use addedBefore.
// A nil Order entry means the collection is unordered.
type View struct {
	Docs  Snapshot
	Order map[string][]string
}

func cloneMap(in map[string]any) map[string]any {
	if in == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneSnapshot(in Snapshot) Snapshot {
	if in == nil {
		return Snapshot{}
	}
	out := make(Snapshot, len(in))
	for col, docs := range in {
		out[col] = make(map[string]map[string]any, len(docs))
		for id, fields := range docs {
			out[col][id] = cloneMap(fields)
		}
	}
	return out
}

func diffFields(old, next map[string]any) (changed map[string]any, cleared []string) {
	if old == nil {
		old = map[string]any{}
	}
	if next == nil {
		next = map[string]any{}
	}
	for k, v := range next {
		prev, ok := old[k]
		if !ok || !reflect.DeepEqual(prev, v) {
			if changed == nil {
				changed = map[string]any{}
			}
			changed[k] = v
		}
	}
	for k := range old {
		if _, ok := next[k]; !ok {
			cleared = append(cleared, k)
		}
	}
	slices.Sort(cleared)
	return changed, cleared
}

func putFields(msg map[string]any, fields map[string]any) {
	if len(fields) == 0 {
		return
	}
	encoded := ejson.Encode(fields)
	msg["fields"] = encoded
}

func changedMessage(collection, id string, fields map[string]any, cleared []string) map[string]any {
	msg := map[string]any{
		"msg":        "changed",
		"collection": collection,
		"id":         id,
	}
	putFields(msg, fields)
	if len(cleared) > 0 {
		msg["cleared"] = cleared
	}
	return msg
}

// diffOrdered computes addedBefore / movedBefore / changed / removed so the
// client's list matches nextIDs. before is the id of the following document,
// or nil to place the document at the end. Documents are inserted from the
// left only once their successor is already present, which matches the DDP rule
// that `before` refers to a document the client already has (or null).
func diffOrdered(collection string, prevIDs []string, prevFields map[string]map[string]any, nextIDs []string, nextFields map[string]map[string]any) (msgs []map[string]any, ids []string, fields map[string]map[string]any) {
	nextSet := make(map[string]struct{}, len(nextIDs))
	for _, id := range nextIDs {
		nextSet[id] = struct{}{}
	}
	cur := make([]string, 0, len(prevIDs))
	fields = make(map[string]map[string]any, len(nextIDs))
	for _, id := range prevIDs {
		if _, ok := nextSet[id]; !ok {
			msgs = append(msgs, map[string]any{
				"msg":        "removed",
				"collection": collection,
				"id":         id,
			})
			continue
		}
		cur = append(cur, id)
		fields[id] = cloneMap(prevFields[id])
	}

	for i, id := range nextIDs {
		pos := indexOf(cur, id)
		nf := cloneMap(nextFields[id])
		if pos == -1 {
			var before any
			if i < len(cur) {
				before = cur[i]
			}
			cur = insertAt(cur, i, id)
			fields[id] = nf
			msg := map[string]any{
				"msg":        "addedBefore",
				"collection": collection,
				"id":         id,
				"before":     before,
			}
			putFields(msg, nf)
			msgs = append(msgs, msg)
			continue
		}
		if ch, cl := diffFields(fields[id], nf); len(ch) > 0 || len(cl) > 0 {
			msgs = append(msgs, changedMessage(collection, id, ch, cl))
		}
		fields[id] = nf
		if pos != i {
			cur = append(cur[:pos], cur[pos+1:]...)
			var before any
			if i < len(cur) {
				before = cur[i]
			}
			cur = insertAt(cur, i, id)
			msgs = append(msgs, map[string]any{
				"msg":        "movedBefore",
				"collection": collection,
				"id":         id,
				"before":     before,
			})
		}
	}
	return msgs, cur, fields
}

func indexOf(ids []string, id string) int {
	for i, v := range ids {
		if v == id {
			return i
		}
	}
	return -1
}

func insertAt(ids []string, i int, id string) []string {
	if i >= len(ids) {
		return append(ids, id)
	}
	ids = append(ids, "")
	copy(ids[i+1:], ids[i:])
	ids[i] = id
	return ids
}
