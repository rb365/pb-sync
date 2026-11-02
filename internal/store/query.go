package store

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Query runs an InstaQL document and returns the triples the client needs.
// The vendored client re-executes InstaQL locally (Reactor.dataForQuery), so
// the wire format is join-rows of triples, not an object tree. Top-level
// where, order, and limit are applied here. One level of links is guaranteed;
// nesting is walked up to four levels. Child limits are applied too, and ref
// triples that point at a dropped child are removed so the client does not
// invent empty shells.
func (s *Store) Query(appID string, raw json.RawMessage) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureApp(appID); err != nil {
		return Result{}, err
	}
	idx, err := loadAttrs(s.db, appID)
	if err != nil {
		return Result{}, err
	}
	ex := &exec{q: s.db, app: appID, idx: idx}
	triples, err := ex.run(raw)
	if err != nil {
		return Result{}, err
	}
	txID, err := maxTx(s.db, appID)
	if err != nil {
		return Result{}, err
	}
	return Result{Wire: joinResult(triples), Triples: triples, TxID: txID}, nil
}

// Touches reports whether a subscribed query reads any of the etypes a
// transaction just wrote. Link labels pull in the etype on the other side,
// so a channels-only subscription still refreshes when messages.channel changes.
func (s *Store) Touches(appID string, raw json.RawMessage, touched map[string]struct{}) (bool, error) {
	if len(touched) == 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	idx, err := loadAttrs(s.db, appID)
	if err != nil {
		return false, err
	}
	deps, err := queryDeps(idx, raw)
	if err != nil {
		return false, err
	}
	for et := range deps {
		if _, ok := touched[et]; ok {
			return true, nil
		}
	}
	return false, nil
}

func joinResult(triples []Triple) any {
	row := make([]any, len(triples))
	for i, t := range triples {
		row[i] = []any{t.EntityID, t.AttrID, t.Value, t.CreatedAt}
	}
	return []any{
		map[string]any{
			"data": map[string]any{
				"datalog-result": map[string]any{
					"join-rows": []any{row},
				},
			},
			"child-nodes": []any{},
		},
	}
}

type qform struct {
	where      json.RawMessage
	orderLabel string
	orderDir   string
	limit      int
	offset     int
	paged      bool
}

type qnode struct {
	name  string
	form  qform
	links []qnode
}

type entity struct {
	id        string
	idCreated int64
}

type exec struct {
	q   rowQuery
	app string
	idx *attrIndex
}

func (e *exec) run(raw json.RawMessage) ([]Triple, error) {
	nodes, err := parseTop(raw)
	if err != nil {
		return nil, err
	}
	var all []Triple
	seen := map[string]struct{}{}
	for _, n := range nodes {
		ts, _, err := e.eval(n, n.name, nil, 0)
		if err != nil {
			return nil, err
		}
		for _, t := range ts {
			k := t.EntityID + "\x00" + t.AttrID + "\x00" + t.ValueJSON
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			all = append(all, t)
		}
	}
	return all, nil
}

func (e *exec) eval(node qnode, etype string, only map[string]struct{}, depth int) ([]Triple, []string, error) {
	if depth > 4 {
		return nil, nil, errf("validation-failed", "query nesting is deeper than 4")
	}
	if node.form.offset > 0 || node.form.paged {
		return nil, nil, errf("validation-failed", "offset, before, and after need pagination cursors, which this server does not support yet")
	}
	if only != nil && len(only) == 0 {
		return nil, nil, nil
	}
	var ents []entity
	var err error
	if only != nil {
		ents, err = e.entitiesByIDs(etype, only)
	} else {
		ents, err = e.allEntities(etype)
	}
	if err != nil {
		return nil, nil, err
	}
	ents, err = e.applyWhere(etype, ents, node.form.where)
	if err != nil {
		return nil, nil, err
	}
	ents, err = e.sortLimit(etype, ents, node.form)
	if err != nil {
		return nil, nil, err
	}
	ids := make([]string, len(ents))
	for i, en := range ents {
		ids[i] = en.id
	}
	ts, err := e.loadTriples(ids)
	if err != nil {
		return nil, nil, err
	}
	for _, link := range node.links {
		attr, forward, childEtype, ok := e.idx.link(etype, link.name)
		if !ok {
			continue
		}
		var childSet map[string]struct{}
		if forward {
			childSet = map[string]struct{}{}
			for _, t := range ts {
				if t.AttrID != attr.ID {
					continue
				}
				if s, ok := t.Value.(string); ok && s != "" {
					childSet[s] = struct{}{}
				}
			}
		} else {
			childSet, err = e.reverseChildren(attr, ids)
			if err != nil {
				return nil, nil, err
			}
		}
		childTriples, kept, err := e.eval(link, childEtype, childSet, depth+1)
		if err != nil {
			return nil, nil, err
		}
		if forward {
			keep := make(map[string]struct{}, len(kept))
			for _, id := range kept {
				keep[id] = struct{}{}
			}
			ts = stripRefs(ts, attr.ID, keep)
		}
		ts = append(ts, childTriples...)
	}
	return ts, ids, nil
}

func stripRefs(ts []Triple, attrID string, keep map[string]struct{}) []Triple {
	out := make([]Triple, 0, len(ts))
	for _, t := range ts {
		if t.AttrID == attrID {
			s, _ := t.Value.(string)
			if _, ok := keep[s]; !ok {
				continue
			}
		}
		out = append(out, t)
	}
	return out
}

func (e *exec) allEntities(etype string) ([]entity, error) {
	attr, ok := e.idx.idAttr(etype)
	if !ok {
		return nil, nil
	}
	rows, err := e.q.Query(
		`SELECT entity_id, created_at FROM triples WHERE app_id=? AND attr_id=?`,
		e.app, attr.ID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntities(rows)
}

func (e *exec) entitiesByIDs(etype string, ids map[string]struct{}) ([]entity, error) {
	attr, ok := e.idx.idAttr(etype)
	if !ok {
		return nil, nil
	}
	list := make([]string, 0, len(ids))
	for id := range ids {
		list = append(list, id)
	}
	var out []entity
	for _, chunk := range chunks(list, 300) {
		placeholders, args := inArgs(chunk)
		args = append([]any{e.app, attr.ID}, args...)
		rows, err := e.q.Query(
			`SELECT entity_id, created_at FROM triples WHERE app_id=? AND attr_id=? AND entity_id IN (`+placeholders+`)`,
			args...,
		)
		if err != nil {
			return nil, err
		}
		part, err := scanEntities(rows)
		rows.Close()
		if err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

func scanEntities(rows *sql.Rows) ([]entity, error) {
	var out []entity
	for rows.Next() {
		var en entity
		if err := rows.Scan(&en.id, &en.idCreated); err != nil {
			return nil, err
		}
		out = append(out, en)
	}
	return out, rows.Err()
}

func (e *exec) loadTriples(ids []string) ([]Triple, error) {
	var out []Triple
	for _, chunk := range chunks(ids, 300) {
		placeholders, args := inArgs(chunk)
		args = append([]any{e.app}, args...)
		rows, err := e.q.Query(
			`SELECT entity_id, attr_id, value_json, created_at FROM triples WHERE app_id=? AND entity_id IN (`+placeholders+`)`,
			args...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var t Triple
			if err := rows.Scan(&t.EntityID, &t.AttrID, &t.ValueJSON, &t.CreatedAt); err != nil {
				rows.Close()
				return nil, err
			}
			val, err := DecodeStored(t.ValueJSON)
			if err != nil {
				rows.Close()
				return nil, err
			}
			t.Value = val
			out = append(out, t)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (e *exec) reverseChildren(attr Attr, parentIDs []string) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	encoded := make([]string, 0, len(parentIDs))
	for _, id := range parentIDs {
		enc, _, err := EncodeValue(id)
		if err != nil {
			return nil, err
		}
		encoded = append(encoded, enc)
	}
	for _, chunk := range chunks(encoded, 300) {
		placeholders, args := inArgs(chunk)
		args = append([]any{e.app, attr.ID}, args...)
		rows, err := e.q.Query(
			`SELECT entity_id FROM triples WHERE app_id=? AND attr_id=? AND value_json IN (`+placeholders+`)`,
			args...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var eid string
			if err := rows.Scan(&eid); err != nil {
				rows.Close()
				return nil, err
			}
			out[eid] = struct{}{}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (e *exec) sortLimit(etype string, ents []entity, form qform) ([]entity, error) {
	label := form.orderLabel
	dir := form.orderDir
	if dir == "" {
		dir = "asc"
	}
	less := func(c int) bool {
		if dir == "desc" {
			return c > 0
		}
		return c < 0
	}
	if label == "" || label == "id" {
		sort.Slice(ents, func(i, j int) bool {
			return less(compareIDTime(ents[i], ents[j]))
		})
	} else {
		attr, forward, ok := e.idx.field(etype, label)
		if !ok {
			// The client swallows a missing attr and renders []. A subscription
			// opened before add-attr must succeed so the later refresh can fill it.
			return []entity{}, nil
		}
		if !forward || attr.ValueType != "blob" {
			return nil, errf("validation-failed", "order by %s.%s is not supported", etype, label)
		}
		vals, err := e.valueIndex(attr, true)
		if err != nil {
			return nil, err
		}
		sort.Slice(ents, func(i, j int) bool {
			c := compareOrderValues(ents[i].id, firstVal(vals[ents[i].id]), ents[j].id, firstVal(vals[ents[j].id]), attr.CheckedDataType)
			return less(c)
		})
	}
	if form.limit > 0 && len(ents) > form.limit {
		ents = ents[:form.limit]
	}
	return ents, nil
}

func firstVal(vs []any) any {
	if len(vs) == 0 {
		return nil
	}
	return vs[0]
}

func compareIDTime(a, b entity) int {
	if a.idCreated != b.idCreated {
		if a.idCreated < b.idCreated {
			return -1
		}
		return 1
	}
	return cmpUUID(a.id, b.id)
}

func compareOrderValues(idA string, va any, idB string, vb any, dataType string) int {
	if va == nil && vb == nil {
		return cmpUUID(idA, idB)
	}
	if vb == nil {
		return 1
	}
	if va == nil {
		return -1
	}
	if dataType == "date" {
		if ea, aok := epochOf(va); aok {
			if eb, bok := epochOf(vb); bok {
				if ea == eb {
					return cmpUUID(idA, idB)
				}
				if ea < eb {
					return -1
				}
				return 1
			}
		}
	}
	if dataType == "number" {
		if c, ok := cmpNumbers(va, vb); ok {
			if c == 0 {
				return cmpUUID(idA, idB)
			}
			return c
		}
	}
	if dataType == "string" {
		if as, aok := va.(string); aok {
			if bs, bok := vb.(string); bok {
				c := compareStrings(as, bs, true)
				if c == 0 {
					return cmpUUID(idA, idB)
				}
				return c
			}
		}
	}
	if c, ok := cmpNumbers(va, vb); ok && dataType != "string" {
		if c == 0 {
			return cmpUUID(idA, idB)
		}
		return c
	}
	if as, aok := va.(string); aok {
		if bs, bok := vb.(string); bok {
			c := compareStrings(as, bs, false)
			if c == 0 {
				return cmpUUID(idA, idB)
			}
			return c
		}
	}
	ab, _, _ := EncodeValue(va)
	bb, _, _ := EncodeValue(vb)
	if ab == bb {
		return cmpUUID(idA, idB)
	}
	return strings.Compare(ab, bb)
}

func cmpNumbers(a, b any) (int, bool) {
	af, aok := asNumber(a)
	bf, bok := asNumber(b)
	if !aok || !bok {
		return 0, false
	}
	switch {
	case af < bf:
		return -1, true
	case af > bf:
		return 1, true
	default:
		return 0, true
	}
}

func asNumber(v any) (float64, bool) {
	switch t := v.(type) {
	case int64:
		return float64(t), true
	case int:
		return float64(t), true
	case float64:
		return t, true
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func epochOf(v any) (int64, bool) {
	if f, ok := asNumber(v); ok {
		return int64(f), true
	}
	s, ok := v.(string)
	if !ok {
		return 0, false
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UnixMilli(), true
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UnixMilli(), true
	}
	return 0, false
}

func cmpUUID(a, b string) int {
	ab, errA := uuid.Parse(a)
	bb, errB := uuid.Parse(b)
	if errA != nil || errB != nil {
		return strings.Compare(a, b)
	}
	return bytes.Compare(ab[:], bb[:])
}

func (e *exec) applyWhere(etype string, ents []entity, where json.RawMessage) ([]entity, error) {
	if isBlank(where) {
		return ents, nil
	}
	if err := validateWhere(where); err != nil {
		return nil, err
	}
	keys, vals, err := parseObject(where)
	if err != nil {
		return nil, err
	}
	cur := ents
	for _, k := range keys {
		switch k {
		case "or":
			cur, err = e.applyOr(etype, cur, vals[k])
		case "and":
			cur, err = e.applyAnd(etype, cur, vals[k])
		case "$entityIdStartsWith":
			continue
		default:
			if strings.Contains(k, ".") {
				return nil, errf("validation-failed", "nested where path %q is not supported", k)
			}
			cur, err = e.applyField(etype, cur, k, vals[k])
		}
		if err != nil {
			return nil, err
		}
	}
	return cur, nil
}

func (e *exec) applyOr(etype string, ents []entity, raw json.RawMessage) ([]entity, error) {
	arr, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	hit := map[string]struct{}{}
	for _, clause := range arr {
		part, err := e.applyWhere(etype, ents, clause)
		if err != nil {
			return nil, err
		}
		for _, en := range part {
			hit[en.id] = struct{}{}
		}
	}
	out := make([]entity, 0, len(hit))
	for _, en := range ents {
		if _, ok := hit[en.id]; ok {
			out = append(out, en)
		}
	}
	return out, nil
}

func (e *exec) applyAnd(etype string, ents []entity, raw json.RawMessage) ([]entity, error) {
	arr, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	cur := ents
	for _, clause := range arr {
		cur, err = e.applyWhere(etype, cur, clause)
		if err != nil {
			return nil, err
		}
	}
	return cur, nil
}

func (e *exec) applyField(etype string, ents []entity, label string, spec json.RawMessage) ([]entity, error) {
	attr, forward, ok := e.idx.field(etype, label)
	if !ok {
		return []entity{}, nil
	}
	values, err := e.valueIndex(attr, forward)
	if err != nil {
		return nil, err
	}
	out := make([]entity, 0, len(ents))
	for _, en := range ents {
		ok, err := matchSpec(values[en.id], spec)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, en)
		}
	}
	return out, nil
}

func (e *exec) valueIndex(attr Attr, forward bool) (map[string][]any, error) {
	rows, err := e.q.Query(
		`SELECT entity_id, value_json FROM triples WHERE app_id=? AND attr_id=?`,
		e.app, attr.ID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m := map[string][]any{}
	for rows.Next() {
		var eid, vj string
		if err := rows.Scan(&eid, &vj); err != nil {
			return nil, err
		}
		val, err := DecodeStored(vj)
		if err != nil {
			return nil, err
		}
		if forward {
			m[eid] = append(m[eid], val)
			continue
		}
		parent, ok := val.(string)
		if !ok {
			continue
		}
		m[parent] = append(m[parent], eid)
	}
	return m, rows.Err()
}

func matchSpec(vals []any, raw json.RawMessage) (bool, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		for _, v := range vals {
			if v == nil {
				return true, nil
			}
		}
		return false, nil
	}
	if raw[0] != '{' {
		target, err := decodeAny(raw)
		if err != nil {
			return false, err
		}
		return anyEqual(vals, target), nil
	}
	keys, spec, err := parseObject(raw)
	if err != nil {
		return false, err
	}
	if len(keys) == 0 {
		return false, errf("validation-failed", "empty where comparison")
	}
	for _, k := range keys {
		if !strings.HasPrefix(k, "$") && k != "in" {
			return false, errf("validation-failed", "nested where objects are not supported; filter the link with its own where, or compare a ref id")
		}
	}
	for _, k := range keys {
		ok, err := matchOp(vals, k, spec[k])
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func matchOp(vals []any, op string, raw json.RawMessage) (bool, error) {
	switch op {
	case "$isNull":
		want, err := decodeAny(raw)
		if err != nil {
			return false, err
		}
		flag, _ := want.(bool)
		has := false
		for _, v := range vals {
			if v != nil {
				has = true
				break
			}
		}
		if flag {
			return !has, nil
		}
		return has, nil
	case "$in", "in":
		arr, err := decodeAny(raw)
		if err != nil {
			return false, err
		}
		list, ok := arr.([]any)
		if !ok {
			return false, errf("validation-failed", "$in expects an array")
		}
		for _, v := range vals {
			for _, item := range list {
				if valuesEqual(v, item) {
					return true, nil
				}
			}
		}
		return false, nil
	case "$gt", "$gte", "$lt", "$lte":
		bound, err := decodeAny(raw)
		if err != nil {
			return false, err
		}
		for _, v := range vals {
			if v == nil {
				continue
			}
			c, ok := cmpFilter(v, bound)
			if !ok {
				continue
			}
			switch op {
			case "$gt":
				if c > 0 {
					return true, nil
				}
			case "$gte":
				if c >= 0 {
					return true, nil
				}
			case "$lt":
				if c < 0 {
					return true, nil
				}
			case "$lte":
				if c <= 0 {
					return true, nil
				}
			}
		}
		return false, nil
	case "$like", "$ilike":
		pat, err := decodeAny(raw)
		if err != nil {
			return false, err
		}
		ps, ok := pat.(string)
		if !ok {
			return false, nil
		}
		for _, v := range vals {
			vs, ok := v.(string)
			if !ok {
				continue
			}
			if likeMatch(ps, vs, op == "$ilike") {
				return true, nil
			}
		}
		return false, nil
	case "$not", "$ne":
		ok, err := matchSpec(vals, raw)
		if err != nil {
			return false, err
		}
		return !ok, nil
	default:
		return false, errf("validation-failed", "unsupported where operator %s", op)
	}
}

func validateWhere(raw json.RawMessage) error {
	if isBlank(raw) {
		return nil
	}
	keys, vals, err := parseObject(raw)
	if err != nil {
		return err
	}
	for _, k := range keys {
		switch k {
		case "or", "and":
			arr, err := parseArray(vals[k])
			if err != nil {
				return err
			}
			for _, clause := range arr {
				if err := validateWhere(clause); err != nil {
					return err
				}
			}
		case "$entityIdStartsWith":
			continue
		default:
			if strings.Contains(k, ".") {
				return errf("validation-failed", "nested where path %q is not supported", k)
			}
			if err := validateSpec(vals[k]); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateSpec(raw json.RawMessage) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return nil
	}
	keys, spec, err := parseObject(raw)
	if err != nil {
		return err
	}
	for _, k := range keys {
		if !strings.HasPrefix(k, "$") && k != "in" {
			return errf("validation-failed", "nested where objects are not supported; filter the link with its own where, or compare a ref id")
		}
		switch k {
		case "$isNull", "$in", "in", "$gt", "$gte", "$lt", "$lte", "$like", "$ilike":
		case "$not", "$ne":
			if err := validateSpec(spec[k]); err != nil {
				return err
			}
		default:
			return errf("validation-failed", "unsupported where operator %s", k)
		}
	}
	return nil
}

func anyEqual(vals []any, target any) bool {
	for _, v := range vals {
		if valuesEqual(v, target) {
			return true
		}
	}
	return false
}

func cmpFilter(a, b any) (int, bool) {
	if c, ok := cmpNumbers(a, b); ok {
		return c, true
	}
	as, aok := a.(string)
	bs, bok := b.(string)
	if aok && bok {
		return compareStrings(as, bs, false), true
	}
	return 0, false
}

func likeMatch(pattern, value string, fold bool) bool {
	flags := "(?s)"
	if fold {
		flags = "(?si)"
	}
	escaped := regexp.QuoteMeta(pattern)
	escaped = strings.ReplaceAll(escaped, `%`, `.*`)
	escaped = strings.ReplaceAll(escaped, `_`, `.`)
	re, err := regexp.Compile(flags + "^" + escaped + "$")
	if err != nil {
		return false
	}
	return re.MatchString(value)
}

func parseTop(raw json.RawMessage) ([]qnode, error) {
	if isBlank(raw) {
		return nil, nil
	}
	keys, vals, err := parseObject(raw)
	if err != nil {
		return nil, errf("validation-failed", "query must be an object")
	}
	var nodes []qnode
	for _, k := range keys {
		if strings.HasPrefix(k, "$") {
			continue
		}
		form, links, err := parseLevel(vals[k])
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, qnode{name: k, form: form, links: links})
	}
	return nodes, nil
}

func parseLevel(raw json.RawMessage) (qform, []qnode, error) {
	if isBlank(raw) {
		return qform{}, nil, nil
	}
	keys, vals, err := parseObject(raw)
	if err != nil {
		return qform{}, nil, err
	}
	var form qform
	var links []qnode
	for _, k := range keys {
		if k == "$" {
			form, err = parseForm(vals[k])
			if err != nil {
				return qform{}, nil, err
			}
			continue
		}
		if strings.HasPrefix(k, "$") {
			continue
		}
		cf, cl, err := parseLevel(vals[k])
		if err != nil {
			return qform{}, nil, err
		}
		links = append(links, qnode{name: k, form: cf, links: cl})
	}
	return form, links, nil
}

func parseForm(raw json.RawMessage) (qform, error) {
	var f qform
	if isBlank(raw) {
		return f, nil
	}
	_, vals, err := parseObject(raw)
	if err != nil {
		return f, err
	}
	if w, ok := vals["where"]; ok && !isBlank(w) {
		f.where = w
	}
	if o, ok := vals["order"]; ok && !isBlank(o) {
		okeys, ovals, err := parseObject(o)
		if err != nil {
			return f, err
		}
		if len(okeys) > 0 {
			f.orderLabel = okeys[0]
			dir, err := decodeAny(ovals[okeys[0]])
			if err != nil {
				return f, err
			}
			if s, ok := dir.(string); ok && (s == "asc" || s == "desc") {
				f.orderDir = s
			} else {
				f.orderDir = "asc"
			}
		}
	}
	for _, key := range []string{"limit", "first", "last"} {
		if raw, ok := vals[key]; ok {
			if n, ok := positiveInt(raw); ok {
				f.limit = n
				break
			}
		}
	}
	if raw, ok := vals["offset"]; ok {
		if n, ok := positiveInt(raw); ok {
			f.offset = n
		}
	}
	if raw, ok := vals["before"]; ok && string(bytes.TrimSpace(raw)) != "null" {
		f.paged = true
	}
	if raw, ok := vals["after"]; ok && string(bytes.TrimSpace(raw)) != "null" {
		f.paged = true
	}
	return f, nil
}

func positiveInt(raw json.RawMessage) (int, bool) {
	v, err := decodeAny(raw)
	if err != nil {
		return 0, false
	}
	switch t := v.(type) {
	case int64:
		if t > 0 && t < 1<<31 {
			return int(t), true
		}
	case float64:
		if t > 0 && t < 1<<31 {
			return int(t), true
		}
	}
	return 0, false
}

func isBlank(raw json.RawMessage) bool {
	s := string(bytes.TrimSpace(raw))
	return s == "" || s == "null" || s == "{}"
}

func queryDeps(idx *attrIndex, raw json.RawMessage) (map[string]struct{}, error) {
	nodes, err := parseTop(raw)
	if err != nil {
		return nil, err
	}
	set := map[string]struct{}{}
	var walk func(etype string, n qnode, depth int)
	walk = func(etype string, n qnode, depth int) {
		if depth > 4 {
			return
		}
		set[etype] = struct{}{}
		for _, link := range n.links {
			_, _, other, ok := idx.link(etype, link.name)
			if !ok || other == "" {
				continue
			}
			walk(other, link, depth+1)
		}
	}
	for _, n := range nodes {
		walk(n.name, n, 0)
	}
	return set, nil
}

func chunks(ids []string, n int) [][]string {
	if len(ids) == 0 {
		return nil
	}
	var out [][]string
	for i := 0; i < len(ids); i += n {
		j := i + n
		if j > len(ids) {
			j = len(ids)
		}
		out = append(out, ids[i:j])
	}
	return out
}

func inArgs(ids []string) (string, []any) {
	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = "?"
		args[i] = id
	}
	return strings.Join(placeholders, ","), args
}
