package store

import (
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/vassili/instant-pb/internal/id"
)

// Transact applies steps atomically. steps is the JSON array the client sends
// as tx-steps. An empty array commits nothing and returns the current tx id.
func (s *Store) Transact(appID string, steps []any) (TxResult, error) {
	raw, err := marshalCanonical(steps)
	if err != nil {
		return TxResult{}, err
	}
	return s.TransactJSON(appID, raw)
}

// TransactJSON is Transact for an already-encoded tx-steps array.
func (s *Store) TransactJSON(appID string, stepsJSON json.RawMessage) (TxResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureApp(appID); err != nil {
		return TxResult{}, err
	}
	stepsJSON = bytesTrim(stepsJSON)
	if len(stepsJSON) == 0 || string(stepsJSON) == "null" {
		stepsJSON = []byte("[]")
	}
	parts, err := parseArray(stepsJSON)
	if err != nil {
		return TxResult{}, err
	}
	if len(parts) == 0 {
		txID, err := maxTx(s.db, appID)
		if err != nil {
			return TxResult{}, err
		}
		return TxResult{TxID: txID, Touched: map[string]struct{}{}}, nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return TxResult{}, err
	}
	defer tx.Rollback()

	idx, err := loadAttrs(tx, appID)
	if err != nil {
		return TxResult{}, err
	}
	r := &runner{
		tx:         tx,
		app:        appID,
		idx:        idx,
		existCache: map[string]bool{},
		touched:    map[string]struct{}{},
		deleted:    map[string]bool{},
	}
	for i, part := range parts {
		if err := r.step(part); err != nil {
			var se *Error
			if errors.As(err, &se) && se.Hint == nil {
				se.Hint = map[string]any{"step": i}
			}
			return TxResult{}, err
		}
	}
	res, err := tx.Exec(`INSERT INTO tx_log (app_id, created_at) VALUES (?, ?)`, appID, nowMS())
	if err != nil {
		return TxResult{}, err
	}
	txID, err := res.LastInsertId()
	if err != nil {
		return TxResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return TxResult{}, err
	}
	return TxResult{TxID: txID, Touched: r.touched, AttrsChanged: r.attrsChanged}, nil
}

func bytesTrim(raw json.RawMessage) json.RawMessage {
	return json.RawMessage(trimSpace(raw))
}

func trimSpace(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\n' || b[0] == '\t' || b[0] == '\r') {
		b = b[1:]
	}
	for len(b) > 0 && (b[len(b)-1] == ' ' || b[len(b)-1] == '\n' || b[len(b)-1] == '\t' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

type runner struct {
	tx           *sql.Tx
	app          string
	idx          *attrIndex
	existCache   map[string]bool
	touched      map[string]struct{}
	deleted      map[string]bool
	attrsChanged bool
}

func (r *runner) step(raw json.RawMessage) error {
	parts, err := parseArray(raw)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return errf("validation-failed", "empty transaction step")
	}
	op, err := decodeAny(parts[0])
	if err != nil {
		return err
	}
	name, ok := op.(string)
	if !ok {
		return errf("validation-failed", "transaction op is not a string")
	}
	switch name {
	case "add-attr":
		return r.addAttr(parts)
	case "update-attr":
		return r.updateAttr(parts)
	case "delete-attr":
		return r.deleteAttr(parts)
	case "restore-attr":
		return nil
	case "add-triple":
		return r.addTriple(parts, false)
	case "deep-merge-triple":
		return r.addTriple(parts, true)
	case "retract-triple":
		return r.retractTriple(parts)
	case "delete-entity":
		return r.deleteEntityStep(parts)
	case "rule-params":
		return nil
	default:
		return errf("validation-failed", "unsupported transaction op %q", name)
	}
}

func (r *runner) addAttr(parts []json.RawMessage) error {
	if len(parts) < 2 {
		return errf("validation-failed", "add-attr requires an attr object")
	}
	m, err := objectMap(parts[1])
	if err != nil {
		return err
	}
	attr, err := attrFromMap(r.app, m)
	if err != nil {
		return err
	}
	if prev, ok := r.idx.byID[attr.ID]; ok {
		if prev.AppID != r.app {
			return errf("validation-failed", "attr id %s belongs to another app", attr.ID)
		}
		return nil
	}
	if _, ok := r.idx.byFwd[fwdKey(attr)]; ok {
		return errf("record-not-unique", "attribute %s.%s already exists", attr.Etype(), attr.Label())
	}
	if err := insertAttr(r.tx, attr); err != nil {
		return err
	}
	r.idx.put(attr)
	r.attrsChanged = true
	r.touch(attr)
	return nil
}

func (r *runner) updateAttr(parts []json.RawMessage) error {
	if len(parts) < 2 {
		return errf("validation-failed", "update-attr requires an attr patch")
	}
	m, err := objectMap(parts[1])
	if err != nil {
		return err
	}
	aid, _ := stringField(m, "id")
	if aid == "" {
		return errf("validation-failed", "update-attr requires id")
	}
	attr, ok := r.idx.byID[aid]
	if !ok {
		return errf("record-not-found", "attr %s not found", aid)
	}
	if v, ok := stringField(m, "cardinality"); ok {
		if v != "one" && v != "many" {
			return errf("validation-failed", "cardinality must be one or many")
		}
		attr.Cardinality = v
	}
	if v, ok := stringField(m, "value-type"); ok {
		if v != "blob" && v != "ref" {
			return errf("validation-failed", "value-type must be blob or ref")
		}
		attr.ValueType = v
	}
	if v, ok := boolField(m, "unique?"); ok {
		attr.Unique = v
	}
	if v, ok := boolField(m, "index?"); ok {
		attr.Indexed = v
	}
	if v, ok := boolField(m, "required?"); ok {
		attr.Required = v
	}
	if v, ok := stringField(m, "checked-data-type"); ok {
		attr.CheckedDataType = v
	}
	if v, ok := stringField(m, "on-delete"); ok {
		attr.OnDelete = v
	}
	if v, ok := stringField(m, "on-delete-reverse"); ok {
		attr.OnDeleteReverse = v
	}
	if v, ok := stringField(m, "catalog"); ok && v != "" {
		attr.Catalog = v
	}
	if v, ok := m["forward-identity"]; ok {
		ident, ok := identOf(v)
		if !ok {
			return errf("validation-failed", "forward-identity must be [id, etype, label]")
		}
		attr.FwdIdent = ident
	}
	if v, ok := m["reverse-identity"]; ok && v != nil {
		ident, ok := identOf(v)
		if !ok {
			return errf("validation-failed", "reverse-identity must be [id, etype, label]")
		}
		attr.RevIdent = &ident
	}
	if err := updateAttrRow(r.tx, attr); err != nil {
		return err
	}
	r.idx.put(attr)
	r.attrsChanged = true
	r.touch(attr)
	return nil
}

func (r *runner) deleteAttr(parts []json.RawMessage) error {
	if len(parts) < 2 {
		return errf("validation-failed", "delete-attr requires an attr id")
	}
	v, err := decodeAny(parts[1])
	if err != nil {
		return err
	}
	var aid string
	switch t := v.(type) {
	case string:
		aid = t
	case map[string]any:
		aid, _ = stringField(t, "id")
	}
	if aid == "" {
		return errf("validation-failed", "delete-attr requires an attr id")
	}
	attr, ok := r.idx.byID[aid]
	if !ok {
		return errf("record-not-found", "attr %s not found", aid)
	}
	if _, err := r.tx.Exec(`DELETE FROM triples WHERE app_id=? AND attr_id=?`, r.app, aid); err != nil {
		return err
	}
	if _, err := r.tx.Exec(`DELETE FROM attrs WHERE app_id=? AND id=?`, r.app, aid); err != nil {
		return err
	}
	r.touch(attr)
	r.idx.remove(aid)
	r.attrsChanged = true
	return nil
}

func (r *runner) addTriple(parts []json.RawMessage, merge bool) error {
	if len(parts) < 4 {
		return errf("validation-failed", "add-triple requires entity, attr, and value")
	}
	eidVal, err := decodeAny(parts[1])
	if err != nil {
		return err
	}
	attrVal, err := decodeAny(parts[2])
	if err != nil {
		return err
	}
	attrID, ok := attrVal.(string)
	if !ok || attrID == "" {
		return errf("validation-failed", "attr id must be a string")
	}
	value, err := decodeAny(parts[3])
	if err != nil {
		return err
	}
	opts, err := decodeOpts(parts)
	if err != nil {
		return err
	}
	eid, err := r.resolveEID(eidVal)
	if err != nil {
		return err
	}
	attr, ok := r.idx.byID[attrID]
	if !ok {
		return errf("record-not-found", "attr %s not found", attrID)
	}
	if err := r.checkMode(eid, opts); err != nil {
		return err
	}
	if attr.ValueType == "ref" {
		value, err = r.resolveRef(value)
		if err != nil {
			return err
		}
	}
	if merge {
		value, err = r.mergedValue(eid, attr, value)
		if err != nil {
			return err
		}
	}
	return r.writeTriple(eid, attr, value)
}

func (r *runner) retractTriple(parts []json.RawMessage) error {
	if len(parts) < 4 {
		return errf("validation-failed", "retract-triple requires entity, attr, and value")
	}
	eidVal, err := decodeAny(parts[1])
	if err != nil {
		return err
	}
	attrVal, err := decodeAny(parts[2])
	if err != nil {
		return err
	}
	attrID, ok := attrVal.(string)
	if !ok {
		return errf("validation-failed", "attr id must be a string")
	}
	value, err := decodeAny(parts[3])
	if err != nil {
		return err
	}
	eid, err := r.resolveEID(eidVal)
	if err != nil {
		return err
	}
	attr, ok := r.idx.byID[attrID]
	if !ok {
		return errf("record-not-found", "attr %s not found", attrID)
	}
	if attr.ValueType == "ref" {
		value, err = r.resolveRef(value)
		if err != nil {
			return err
		}
	}
	enc, _, err := EncodeValue(value)
	if err != nil {
		return err
	}
	res, err := r.tx.Exec(
		`DELETE FROM triples WHERE app_id=? AND entity_id=? AND attr_id=? AND value_json=?`,
		r.app, eid, attr.ID, enc,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		r.touch(attr)
	}
	return nil
}

func (r *runner) deleteEntityStep(parts []json.RawMessage) error {
	if len(parts) < 2 {
		return errf("validation-failed", "delete-entity requires an id")
	}
	eidVal, err := decodeAny(parts[1])
	if err != nil {
		return err
	}
	eid, err := r.resolveEID(eidVal)
	if err != nil {
		return err
	}
	return r.deleteEntity(eid, 0)
}

func (r *runner) deleteEntity(eid string, depth int) error {
	if eid == "" {
		return nil
	}
	if depth > 8 {
		return errf("validation-failed", "cascade exceeded 8 levels")
	}
	if r.deleted[eid] {
		return nil
	}
	r.deleted[eid] = true

	rows, err := r.tx.Query(
		`SELECT attr_id, value_json FROM triples WHERE app_id=? AND entity_id=?`,
		r.app, eid,
	)
	if err != nil {
		return err
	}
	type doomed struct {
		attr  Attr
		value any
	}
	var own []doomed
	for rows.Next() {
		var aid, vj string
		if err := rows.Scan(&aid, &vj); err != nil {
			rows.Close()
			return err
		}
		attr, ok := r.idx.byID[aid]
		if !ok {
			continue
		}
		val, err := DecodeStored(vj)
		if err != nil {
			rows.Close()
			return err
		}
		own = append(own, doomed{attr, val})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	enc, _, err := EncodeValue(eid)
	if err != nil {
		return err
	}
	incoming, err := r.tx.Query(
		`SELECT entity_id, attr_id FROM triples WHERE app_id=? AND value_json=?`,
		r.app, enc,
	)
	if err != nil {
		return err
	}
	var cascade []string
	for incoming.Next() {
		var other, aid string
		if err := incoming.Scan(&other, &aid); err != nil {
			incoming.Close()
			return err
		}
		attr, ok := r.idx.byID[aid]
		if !ok || attr.ValueType != "ref" {
			continue
		}
		r.touch(attr)
		if attr.OnDeleteReverse == "cascade" {
			cascade = append(cascade, other)
		}
	}
	incoming.Close()
	if err := incoming.Err(); err != nil {
		return err
	}

	for _, d := range own {
		r.touch(d.attr)
		if d.attr.ValueType == "ref" && d.attr.OnDelete == "cascade" {
			if child, ok := d.value.(string); ok {
				cascade = append(cascade, child)
			}
		}
	}

	if _, err := r.tx.Exec(`DELETE FROM triples WHERE app_id=? AND entity_id=?`, r.app, eid); err != nil {
		return err
	}
	// Drop ref triples that point at this entity. Blob values that happen to
	// equal the id string are left alone.
	refIDs := make([]any, 0)
	for _, a := range r.idx.list {
		if a.ValueType == "ref" {
			refIDs = append(refIDs, a.ID)
		}
	}
	if len(refIDs) > 0 {
		placeholders := ""
		args := []any{r.app, enc}
		for i, id := range refIDs {
			if i > 0 {
				placeholders += ","
			}
			placeholders += "?"
			args = append(args, id)
		}
		stmt := `DELETE FROM triples WHERE app_id=? AND value_json=? AND attr_id IN (` + placeholders + `)`
		if _, err := r.tx.Exec(stmt, args...); err != nil {
			return err
		}
	}

	for _, child := range cascade {
		if err := r.deleteEntity(child, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) writeTriple(eid string, attr Attr, value any) error {
	enc, _, err := EncodeValue(value)
	if err != nil {
		return err
	}
	if attr.Cardinality == "one" {
		if _, err := r.tx.Exec(
			`DELETE FROM triples WHERE app_id=? AND entity_id=? AND attr_id=?`,
			r.app, eid, attr.ID,
		); err != nil {
			return err
		}
	}
	if attr.Unique {
		var other string
		err := r.tx.QueryRow(
			`SELECT entity_id FROM triples WHERE app_id=? AND attr_id=? AND value_json=? AND entity_id<>? LIMIT 1`,
			r.app, attr.ID, enc, eid,
		).Scan(&other)
		if err == nil {
			return errf("record-not-unique", "%s.%s must be unique", attr.Etype(), attr.Label())
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	if attr.Cardinality == "many" {
		res, err := r.tx.Exec(
			`INSERT OR IGNORE INTO triples (app_id, entity_id, attr_id, value_json, created_at) VALUES (?, ?, ?, ?, ?)`,
			r.app, eid, attr.ID, enc, nowMS(),
		)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n > 0 {
			r.touch(attr)
		}
		return nil
	}
	if _, err := r.tx.Exec(
		`INSERT INTO triples (app_id, entity_id, attr_id, value_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		r.app, eid, attr.ID, enc, nowMS(),
	); err != nil {
		return err
	}
	r.touch(attr)
	return nil
}

func (r *runner) mergedValue(eid string, attr Attr, value any) (any, error) {
	var current string
	err := r.tx.QueryRow(
		`SELECT value_json FROM triples WHERE app_id=? AND entity_id=? AND attr_id=? LIMIT 1`,
		r.app, eid, attr.ID,
	).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return value, nil
	}
	if err != nil {
		return nil, err
	}
	prev, err := DecodeStored(current)
	if err != nil {
		return nil, err
	}
	return deepMerge(prev, value), nil
}

func deepMerge(dst, src any) any {
	dm, ok1 := dst.(map[string]any)
	sm, ok2 := src.(map[string]any)
	if !ok1 || !ok2 {
		return src
	}
	out := make(map[string]any, len(dm)+len(sm))
	for k, v := range dm {
		out[k] = v
	}
	for k, v := range sm {
		if existing, ok := out[k]; ok {
			out[k] = deepMerge(existing, v)
		} else {
			out[k] = v
		}
	}
	return out
}

func (r *runner) resolveEID(v any) (string, error) {
	if s, ok := v.(string); ok {
		if s == "" {
			return "", errf("validation-failed", "entity id is empty")
		}
		return s, nil
	}
	attrID, val, ok := lookupOf(v)
	if !ok {
		return "", errf("validation-failed", "entity id must be a string or a lookup ref")
	}
	return r.lookup(attrID, val)
}

func (r *runner) resolveRef(v any) (any, error) {
	if s, ok := v.(string); ok {
		return s, nil
	}
	attrID, val, ok := lookupOf(v)
	if !ok {
		return nil, errf("validation-failed", "ref value must be an entity id or a lookup ref")
	}
	eid, err := r.lookup(attrID, val)
	if err != nil {
		return nil, err
	}
	return eid, nil
}

func (r *runner) lookup(attrID string, val any) (string, error) {
	attr, ok := r.idx.byID[attrID]
	if !ok {
		return "", errf("record-not-found", "lookup attr %s not found", attrID)
	}
	if !attr.Unique {
		return "", errf("validation-failed", "lookup attr %s.%s is not unique", attr.Etype(), attr.Label())
	}
	enc, _, err := EncodeValue(val)
	if err != nil {
		return "", err
	}
	var eid string
	err = r.tx.QueryRow(
		`SELECT entity_id FROM triples WHERE app_id=? AND attr_id=? AND value_json=? LIMIT 1`,
		r.app, attr.ID, enc,
	).Scan(&eid)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errf("record-not-found", "no %s.%s equals the lookup value", attr.Etype(), attr.Label())
	}
	if err != nil {
		return "", err
	}
	return eid, nil
}

func (r *runner) checkMode(eid string, opts map[string]any) error {
	if opts == nil {
		return nil
	}
	mode, _ := opts["mode"].(string)
	if mode == "" {
		return nil
	}
	exists, err := r.existed(eid)
	if err != nil {
		return err
	}
	switch mode {
	case "create":
		if exists {
			return errf("record-not-unique", "entity %s already exists", eid)
		}
	case "update":
		if !exists {
			return errf("record-not-found", "entity %s does not exist", eid)
		}
	default:
		return errf("validation-failed", "unknown triple mode %q", mode)
	}
	return nil
}

func (r *runner) existed(eid string) (bool, error) {
	if v, ok := r.existCache[eid]; ok {
		return v, nil
	}
	var one int
	err := r.tx.QueryRow(
		`SELECT 1 FROM triples WHERE app_id=? AND entity_id=? LIMIT 1`,
		r.app, eid,
	).Scan(&one)
	exists := err == nil
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	if err != nil {
		return false, err
	}
	r.existCache[eid] = exists
	return exists, nil
}

func (r *runner) touch(attr Attr) {
	if attr.Etype() != "" {
		r.touched[attr.Etype()] = struct{}{}
	}
	if attr.ValueType == "ref" && attr.RevEtype() != "" {
		r.touched[attr.RevEtype()] = struct{}{}
	}
}

func decodeOpts(parts []json.RawMessage) (map[string]any, error) {
	if len(parts) < 5 {
		return nil, nil
	}
	raw := trimSpace(parts[4])
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	m, err := objectMap(raw)
	if err != nil {
		return nil, err
	}
	return m, nil
}

func objectMap(raw json.RawMessage) (map[string]any, error) {
	v, err := decodeAny(raw)
	if err != nil {
		return nil, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errf("validation-failed", "expected an object")
	}
	return m, nil
}

func attrFromMap(appID string, m map[string]any) (Attr, error) {
	idStr, _ := stringField(m, "id")
	if !id.Valid(idStr) {
		return Attr{}, errf("validation-failed", "add-attr requires a UUID id")
	}
	fwd, ok := identOf(m["forward-identity"])
	if !ok {
		return Attr{}, errf("validation-failed", "add-attr requires forward-identity")
	}
	vt, _ := stringField(m, "value-type")
	if vt == "" {
		vt = "blob"
	}
	if vt != "blob" && vt != "ref" {
		return Attr{}, errf("validation-failed", "value-type must be blob or ref")
	}
	card, _ := stringField(m, "cardinality")
	if card == "" {
		card = "one"
	}
	if card != "one" && card != "many" {
		return Attr{}, errf("validation-failed", "cardinality must be one or many")
	}
	catalog, _ := stringField(m, "catalog")
	if catalog == "" {
		catalog = "user"
	}
	uniq, _ := boolField(m, "unique?")
	indexed, _ := boolField(m, "index?")
	required, _ := boolField(m, "required?")
	checked, _ := stringField(m, "checked-data-type")
	onDel, _ := stringField(m, "on-delete")
	onDelRev, _ := stringField(m, "on-delete-reverse")
	attr := Attr{
		ID:              idStr,
		AppID:           appID,
		ValueType:       vt,
		Cardinality:     card,
		Unique:          uniq,
		Indexed:         indexed,
		Required:        required,
		FwdIdent:        fwd,
		CheckedDataType: checked,
		OnDelete:        onDel,
		OnDeleteReverse: onDelRev,
		Catalog:         catalog,
		CreatedAt:       nowMS(),
	}
	if v, ok := m["reverse-identity"]; ok && v != nil {
		rev, ok := identOf(v)
		if !ok {
			return Attr{}, errf("validation-failed", "reverse-identity must be [id, etype, label]")
		}
		attr.RevIdent = &rev
	}
	return attr, nil
}

func insertAttr(q rowQuery, a Attr) error {
	fwd, err := marshalCanonical([]string{a.FwdIdent[0], a.FwdIdent[1], a.FwdIdent[2]})
	if err != nil {
		return err
	}
	var rev any
	var revEtype, revLabel any
	if a.RevIdent != nil {
		b, err := marshalCanonical([]string{a.RevIdent[0], a.RevIdent[1], a.RevIdent[2]})
		if err != nil {
			return err
		}
		rev = string(b)
		revEtype = a.RevIdent[1]
		revLabel = a.RevIdent[2]
	}
	_, err = q.Exec(`
		INSERT INTO attrs (
			id, app_id, value_type, cardinality, is_unique, is_indexed, is_required,
			forward_ident, etype, label, reverse_ident, reverse_etype, reverse_label,
			checked_data_type, on_delete, on_delete_reverse, catalog, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.AppID, a.ValueType, a.Cardinality, boolInt(a.Unique), boolInt(a.Indexed), boolInt(a.Required),
		string(fwd), a.Etype(), a.Label(), rev, revEtype, revLabel,
		nullString(a.CheckedDataType), nullString(a.OnDelete), nullString(a.OnDeleteReverse), a.Catalog, a.CreatedAt,
	)
	return err
}

func updateAttrRow(q rowQuery, a Attr) error {
	fwd, err := marshalCanonical([]string{a.FwdIdent[0], a.FwdIdent[1], a.FwdIdent[2]})
	if err != nil {
		return err
	}
	var rev any
	var revEtype, revLabel any
	if a.RevIdent != nil {
		b, err := marshalCanonical([]string{a.RevIdent[0], a.RevIdent[1], a.RevIdent[2]})
		if err != nil {
			return err
		}
		rev = string(b)
		revEtype = a.RevIdent[1]
		revLabel = a.RevIdent[2]
	}
	_, err = q.Exec(`
		UPDATE attrs SET
			value_type=?, cardinality=?, is_unique=?, is_indexed=?, is_required=?,
			forward_ident=?, etype=?, label=?, reverse_ident=?, reverse_etype=?, reverse_label=?,
			checked_data_type=?, on_delete=?, on_delete_reverse=?, catalog=?
		WHERE app_id=? AND id=?`,
		a.ValueType, a.Cardinality, boolInt(a.Unique), boolInt(a.Indexed), boolInt(a.Required),
		string(fwd), a.Etype(), a.Label(), rev, revEtype, revLabel,
		nullString(a.CheckedDataType), nullString(a.OnDelete), nullString(a.OnDeleteReverse), a.Catalog,
		a.AppID, a.ID,
	)
	return err
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
