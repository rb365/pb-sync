package sync

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// Tracked lookups. A query function that decides from a field of some row
// (the workspace of a conversation) reads it with QueryCtx.Field, and is run
// again when that value changes, as after a change of the user's roles.
//
// What a run read is kept per client subscription, because the function's
// result is per user. A log entry costs one map lookup by table, and for a
// table with looked-up fields a comparison of each such field's old and new
// value (one or two fields; the number of rows and subscriptions does not
// matter). Only an entry that changes one goes on to the subscriptions.

// lookupKey names a looked-up value: a field of a row.
type lookupKey struct{ table, id, field string }

// lookupVal is the value as the change log renders it.
type lookupVal struct {
	found bool // false: there is no such row
	raw   string
}

type lookup struct {
	key lookupKey
	val lookupVal
}

func valueOf(r row, field string) lookupVal {
	if r == nil {
		return lookupVal{}
	}
	return lookupVal{true, string(r[field])}
}

// Field reads one field of a row, by collection name and record id, and has
// the function run again when it changes, or when the row appears or is
// deleted. found is false when there is no such row. The value is as in JSON:
// string, float64, bool, nil, or a slice or map.
//
// The collection must be a synced one and the field not hidden; anything else
// panics, which ends the subscription with an internal error and logs why.
func (c *QueryCtx) Field(table, id, field string) (value any, found bool) {
	t := c.e.schema[table]
	if t == nil {
		panic(fmt.Sprintf("QueryCtx.Field: %q is not a synced collection", table))
	}
	if _, ok := t.render[field]; !ok {
		panic(fmt.Sprintf("QueryCtx.Field: %s has no visible field %q", table, field))
	}
	if c.e.trackField(table, field) {
		c.newField = true
	}
	r, err := c.sn.field(t, id, field)
	if err != nil {
		panic(fmt.Errorf("QueryCtx.Field: %w", err))
	}
	v := valueOf(r, field)
	c.lookups = append(c.lookups, lookup{lookupKey{table, id, field}, v})
	if v.found {
		_ = json.Unmarshal(r[field], &value)
	}
	return value, v.found
}

// FieldStr is Field for text and single relation fields ("" for other values).
func (c *QueryCtx) FieldStr(table, id, field string) (value string, found bool) {
	v, found := c.Field(table, id, field)
	value, _ = v.(string)
	return value, found
}

// field reads one field of a row, rendered as in the log; nil: no such row.
func (s *snap) field(t *tableInfo, id, field string) (row, error) {
	var obj []byte
	err := s.tx.QueryRow("SELECT "+t.jsonExpr("t", []string{field})+" FROM "+quoteIdent(t.name)+" t WHERE t.id = ?", id).Scan(&obj)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return parseRow(obj)
}

// trackField adds a field to those the loop watches; true if it is new. The
// map is replaced, not changed: the loop reads it without a lock. It never
// shrinks, but only holds fields named in the application's code.
func (e *Engine) trackField(table, field string) bool {
	if slices.Contains((*e.tracked.Load())[table], field) {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	old := *e.tracked.Load()
	if slices.Contains(old[table], field) {
		return false
	}
	m := map[string][]string{}
	for t, fs := range old {
		m[t] = fs
	}
	m[table] = append(slices.Clone(m[table]), field)
	e.tracked.Store(&m)
	return true
}

// loopLookups is the loop's side.
type loopLookups struct {
	subs map[lookupKey]map[*connSub]lookupVal // with the value each has seen

	// For resume: a client that was away may have a tree resolved from a value
	// that has changed since. changedAt has the last change of each value, for
	// changes after forgot; since has the position from which a field is watched.
	changedAt map[lookupKey]uint64
	forgot    uint64
	since     map[[2]string]uint64 // by table and field
	seen      *map[string][]string // the watched fields since was last updated from
}

func newLoopLookups() loopLookups {
	return loopLookups{subs: map[lookupKey]map[*connSub]lookupVal{}, changedAt: map[lookupKey]uint64{}, since: map[[2]string]uint64{}}
}

// maxChangedAt bounds changedAt, which a new row adds to like a changed one.
// When it is full the loop forgets it, and older clients get a reset.
const maxChangedAt = 10000

// watch returns the watched fields for the entries after from. Call it once
// the iteration's snapshot is fixed: whoever adds a field reads its value
// after adding it, so a change this iteration misses was visible to them.
func (l *loopLookups) watch(e *Engine, from uint64) map[string][]string {
	if t := e.tracked.Load(); t != l.seen {
		l.seen = t
		for table, fields := range *t {
			for _, f := range fields {
				if _, ok := l.since[[2]string{table, f}]; !ok {
					l.since[[2]string{table, f}] = from
				}
			}
		}
	}
	return *l.seen
}

// note adds to changed the watched values an entry changes. A later entry of
// the batch overwrites an earlier one: what counts is the value at the end.
func (l *loopLookups) note(en *entry, fields []string, changed map[lookupKey]lookupVal) map[lookupKey]lookupVal {
	for _, f := range fields {
		if (en.old == nil) == (en.new == nil) && bytes.Equal(en.old[f], en.new[f]) {
			continue
		}
		if changed == nil {
			changed = map[lookupKey]lookupVal{}
		}
		if len(l.changedAt) >= maxChangedAt {
			l.changedAt, l.forgot = map[lookupKey]uint64{}, en.seq
		}
		k := lookupKey{en.tbl, en.id, f}
		changed[k], l.changedAt[k] = valueOf(en.new, f), en.seq
	}
	return changed
}

// affected returns the client subscriptions that have seen another value.
func (l *loopLookups) affected(changed map[lookupKey]lookupVal) map[*connSub]struct{} {
	if len(changed) == 0 {
		return nil
	}
	out := map[*connSub]struct{}{}
	for k, v := range changed {
		for cs, seen := range l.subs[k] {
			if seen != v {
				out[cs] = struct{}{}
			}
		}
	}
	return out
}

// changedSince reports whether one of the values may have changed after since.
func (l *loopLookups) changedSince(ls []lookup, since, pos uint64) bool {
	if since == pos {
		return false
	}
	for _, x := range ls {
		from, ok := l.since[[2]string{x.key.table, x.key.field}]
		if !ok || since < from || since < l.forgot || since < l.changedAt[x.key] {
			return true
		}
	}
	return false
}

// set replaces what a subscription depends on; nil when it ends.
func (l *loopLookups) set(cs *connSub, ls []lookup) {
	replaceLookups(l.subs, cs, cs.lookups, ls)
	cs.lookups = ls
}

// replaceLookups moves x from the keys of old to those of ls.
func replaceLookups[T comparable](m map[lookupKey]map[T]lookupVal, x T, old, ls []lookup) {
	for _, o := range old {
		delete(m[o.key], x)
		if len(m[o.key]) == 0 {
			delete(m, o.key)
		}
	}
	for _, n := range ls {
		if m[n.key] == nil {
			m[n.key] = map[T]lookupVal{}
		}
		m[n.key][x] = n.val
	}
}
