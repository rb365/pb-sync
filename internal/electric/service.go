package electric

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

const (
	defaultChunkRows = 5000
	defaultLiveWait  = 20 * time.Second
)

// Definition is the identity of a shape: one append-only log per definition.
type Definition struct {
	Table   string
	Where   string
	Params  map[string]string
	Columns []string
	Replica string
	LogMode string
}

func (d Definition) id() string {
	var b strings.Builder
	b.WriteString(d.Table)
	b.WriteByte(0)
	b.WriteString(strings.TrimSpace(d.Where))
	b.WriteByte(0)
	keys := make([]string, 0, len(d.Params))
	for k := range d.Params {
		keys = append(keys, k)
	}
	sortStrings(keys)
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(d.Params[k])
		b.WriteByte(0)
	}
	b.WriteByte(0)
	b.WriteString(strings.Join(d.Columns, ","))
	b.WriteByte(0)
	b.WriteString(d.Replica)
	b.WriteByte(0)
	b.WriteString(d.LogMode)
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		j := i
		for j > 0 && s[j] < s[j-1] {
			s[j], s[j-1] = s[j-1], s[j]
			j--
		}
	}
}

// Shape is a persisted shape log header.
type Shape struct {
	ID         string
	Handle     string
	Epoch      int64
	Table      string
	Where      string
	Params     map[string]string
	Columns    []string
	Replica    string
	LogMode    string
	SchemaHash string
	SchemaJSON string
	PK         string
	NextTx     int64
	MinTx      int64
	Fields     []fieldInfo
}

func (s *Shape) endCursor() string {
	if s.NextTx <= 1 {
		return "0_0"
	}
	return FormatPos(s.NextTx - 1)
}

// Service owns the shape log and the live-poll wakeups.
type Service struct {
	Hub       *Hub
	LiveWait  time.Duration
	ChunkRows int
	cursor    atomic.Uint64
}

func NewService() *Service {
	return &Service{
		Hub:       NewHub(),
		LiveWait:  defaultLiveWait,
		ChunkRows: defaultChunkRows,
	}
}

func (s *Service) chunkRows() int {
	if s.ChunkRows <= 0 {
		return defaultChunkRows
	}
	return s.ChunkRows
}

func (s *Service) liveWait() time.Duration {
	if s.LiveWait <= 0 {
		return defaultLiveWait
	}
	return s.LiveWait
}

// NextCursor is the electric-cursor cache buster for a live response.
func (s *Service) NextCursor() string {
	return strconv.FormatUint(s.cursor.Add(1), 10)
}

func (s *Service) EnsureTables(app core.App) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS _electric_shapes (
			id TEXT PRIMARY KEY,
			handle TEXT NOT NULL,
			epoch INTEGER NOT NULL,
			table_name TEXT NOT NULL,
			where_text TEXT NOT NULL,
			params_json TEXT NOT NULL,
			columns_json TEXT NOT NULL,
			replica TEXT NOT NULL,
			log_mode TEXT NOT NULL,
			schema_hash TEXT NOT NULL,
			schema_json TEXT NOT NULL,
			pk TEXT NOT NULL,
			next_tx INTEGER NOT NULL,
			min_tx INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS _electric_shapes_table ON _electric_shapes(table_name)`,
		`CREATE TABLE IF NOT EXISTS _electric_shape_log (
			shape_id TEXT NOT NULL,
			tx_offset INTEGER NOT NULL,
			op TEXT NOT NULL,
			row_key TEXT NOT NULL,
			value_json TEXT NOT NULL,
			old_value_json TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (shape_id, tx_offset)
		)`,
	}
	for _, stmt := range stmts {
		if _, err := app.DB().NewQuery(stmt).Execute(); err != nil {
			return err
		}
	}
	return nil
}

type statusError struct {
	status int
	msg    string
	handle string
}

func (e *statusError) Error() string { return e.msg }

func badRequest(msg string) error { return &statusError{status: 400, msg: msg} }
func notFound(msg string) error   { return &statusError{status: 404, msg: msg} }

func (s *Service) Ensure(app core.App, def Definition) (*Shape, error) {
	if err := normalizeDef(&def); err != nil {
		return nil, err
	}
	col, err := app.FindCollectionByNameOrId(def.Table)
	if err != nil || col == nil {
		return nil, notFound("table not found: " + def.Table)
	}
	if col.IsView() {
		return nil, badRequest("view collections cannot be shaped")
	}
	all, pk, hash := inspectCollection(col)
	selected, err := selectFields(all, def.Columns)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	compiled, err := CompileWhere(def.Where)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	known := knownColumns(all)
	for _, name := range compiled.Idents {
		if !known[name] {
			return nil, badRequest("unknown column " + name)
		}
	}
	for i := 1; i <= compiled.MaxParam; i++ {
		if _, ok := def.Params[strconv.Itoa(i)]; !ok {
			return nil, badRequest(fmt.Sprintf("missing params[%d]", i))
		}
	}
	schema := schemaJSON(selected)
	id := def.id()

	var out *Shape
	err = app.RunInTransaction(func(tx core.App) error {
		existing, err := loadShape(tx, id)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if existing == nil {
			sh, err := insertShape(tx, id, def, pk, hash, schema, 1)
			if err != nil {
				return err
			}
			if def.LogMode == "full" {
				if err := s.snapshotInto(tx, sh, all, selected, compiled); err != nil {
					return err
				}
			}
			out = sh
			return nil
		}
		if existing.SchemaHash != hash {
			if err := rotateShape(tx, existing, hash, schema); err != nil {
				return err
			}
			if existing.LogMode == "full" {
				if err := s.snapshotInto(tx, existing, all, selected, compiled); err != nil {
					return err
				}
			}
		}
		existing.Fields = selected
		out = existing
		return nil
	})
	if err != nil {
		return nil, err
	}
	out.Fields = selected
	return out, nil
}

func normalizeDef(def *Definition) error {
	def.Table = strings.TrimSpace(def.Table)
	if def.Table == "" {
		return badRequest("table is required")
	}
	if def.Replica == "" {
		def.Replica = "default"
	}
	if def.Replica != "default" && def.Replica != "full" {
		return badRequest("replica must be default or full")
	}
	if def.LogMode == "" {
		def.LogMode = "full"
	}
	if def.LogMode != "full" && def.LogMode != "changes_only" {
		return badRequest("log must be full or changes_only")
	}
	if def.Params == nil {
		def.Params = map[string]string{}
	}
	return nil
}

func insertShape(app core.App, id string, def Definition, pk, hash, schema string, epoch int64) (*Shape, error) {
	paramsJSON, _ := json.Marshal(def.Params)
	colsJSON, _ := json.Marshal(def.Columns)
	handle := newHandle(id, epoch)
	_, err := app.DB().NewQuery(`
		INSERT INTO _electric_shapes (
			id, handle, epoch, table_name, where_text, params_json, columns_json,
			replica, log_mode, schema_hash, schema_json, pk, next_tx, min_tx
		) VALUES (
			{:id}, {:handle}, {:epoch}, {:table}, {:where}, {:params}, {:columns},
			{:replica}, {:log}, {:hash}, {:schema}, {:pk}, 1, 0
		)
	`).Bind(dbx.Params{
		"id": id, "handle": handle, "epoch": epoch, "table": def.Table,
		"where": def.Where, "params": string(paramsJSON), "columns": string(colsJSON),
		"replica": def.Replica, "log": def.LogMode, "hash": hash, "schema": schema, "pk": pk,
	}).Execute()
	if err != nil {
		return nil, err
	}
	return &Shape{
		ID: id, Handle: handle, Epoch: epoch, Table: def.Table, Where: def.Where,
		Params: def.Params, Columns: append([]string(nil), def.Columns...),
		Replica: def.Replica, LogMode: def.LogMode, SchemaHash: hash, SchemaJSON: schema,
		PK: pk, NextTx: 1, MinTx: 0,
	}, nil
}

func newHandle(id string, epoch int64) string {
	short := id
	if len(short) > 8 {
		short = short[:8]
	}
	return short + "-" + strconv.FormatInt(epoch, 10) + "-" + strconv.FormatInt(time.Now().UnixMilli(), 10)
}

func rotateShape(app core.App, sh *Shape, hash, schema string) error {
	if _, err := app.DB().NewQuery(`DELETE FROM _electric_shape_log WHERE shape_id = {:id}`).
		Bind(dbx.Params{"id": sh.ID}).Execute(); err != nil {
		return err
	}
	sh.Epoch++
	sh.Handle = newHandle(sh.ID, sh.Epoch)
	sh.SchemaHash = hash
	sh.SchemaJSON = schema
	sh.NextTx = 1
	sh.MinTx = 0
	_, err := app.DB().NewQuery(`
		UPDATE _electric_shapes
		SET handle = {:handle}, epoch = {:epoch}, schema_hash = {:hash},
		    schema_json = {:schema}, next_tx = 1, min_tx = 0
		WHERE id = {:id}
	`).Bind(dbx.Params{
		"handle": sh.Handle, "epoch": sh.Epoch, "hash": hash, "schema": schema, "id": sh.ID,
	}).Execute()
	return err
}

func (s *Service) snapshotInto(app core.App, sh *Shape, all, selected []fieldInfo, where *CompiledWhere) error {
	sqlText := "SELECT "
	for i, f := range selected {
		if i > 0 {
			sqlText += ", "
		}
		sqlText += quoteIdent(f.Name)
	}
	sqlText += " FROM " + quoteIdent(sh.Table) + " WHERE " + where.SQL(sh.Table, "p")
	sqlText += " ORDER BY " + quoteIdent(sh.PK)
	bind := dbx.Params{}
	for i := 1; i <= where.MaxParam; i++ {
		bind["p"+strconv.Itoa(i)] = sh.Params[strconv.Itoa(i)]
	}
	var rows []dbx.NullStringMap
	if err := app.DB().NewQuery(sqlText).Bind(bind).All(&rows); err != nil {
		return err
	}
	tx := sh.NextTx
	if tx < 1 {
		tx = 1
	}
	for _, row := range rows {
		proto := make(map[string]any, len(selected))
		var key string
		for _, f := range selected {
			ns := row[f.Name]
			val := protoFromScan(f, ns)
			proto[f.Name] = val
			if f.Primary || f.Name == sh.PK {
				key = stringify(val)
			}
		}
		if err := insertLog(app, sh.ID, tx, "insert", key, proto, nil); err != nil {
			return err
		}
		tx++
	}
	sh.NextTx = tx
	_, err := app.DB().NewQuery(`UPDATE _electric_shapes SET next_tx = {:n} WHERE id = {:id}`).
		Bind(dbx.Params{"n": tx, "id": sh.ID}).Execute()
	return err
}

func loadShape(app core.App, id string) (*Shape, error) {
	var row shapeRow
	err := app.DB().NewQuery(`SELECT * FROM _electric_shapes WHERE id = {:id}`).
		Bind(dbx.Params{"id": id}).One(&row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return nil, err
	}
	return row.toShape(), nil
}

func (s *Service) shapesForTable(app core.App, table string) ([]*Shape, error) {
	var rows []shapeRow
	err := app.DB().NewQuery(`SELECT * FROM _electric_shapes WHERE table_name = {:t}`).
		Bind(dbx.Params{"t": table}).All(&rows)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*Shape, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.toShape())
	}
	return out, nil
}

type shapeRow struct {
	ID          string `db:"id"`
	Handle      string `db:"handle"`
	Epoch       int64  `db:"epoch"`
	TableName   string `db:"table_name"`
	WhereText   string `db:"where_text"`
	ParamsJSON  string `db:"params_json"`
	ColumnsJSON string `db:"columns_json"`
	Replica     string `db:"replica"`
	LogMode     string `db:"log_mode"`
	SchemaHash  string `db:"schema_hash"`
	SchemaJSON  string `db:"schema_json"`
	PK          string `db:"pk"`
	NextTx      int64  `db:"next_tx"`
	MinTx       int64  `db:"min_tx"`
}

func (r shapeRow) toShape() *Shape {
	params := map[string]string{}
	_ = json.Unmarshal([]byte(r.ParamsJSON), &params)
	var cols []string
	_ = json.Unmarshal([]byte(r.ColumnsJSON), &cols)
	return &Shape{
		ID: r.ID, Handle: r.Handle, Epoch: r.Epoch, Table: r.TableName, Where: r.WhereText,
		Params: params, Columns: cols, Replica: r.Replica, LogMode: r.LogMode,
		SchemaHash: r.SchemaHash, SchemaJSON: r.SchemaJSON, PK: r.PK, NextTx: r.NextTx, MinTx: r.MinTx,
	}
}

type logEntry struct {
	Tx       int64  `db:"tx_offset"`
	Op       string `db:"op"`
	Key      string `db:"row_key"`
	Value    string `db:"value_json"`
	OldValue string `db:"old_value_json"`
}

func (s *Service) readLog(app core.App, shapeID string, afterTx int64, limit int) (entries []logEntry, more bool, err error) {
	var rows []logEntry
	err = app.DB().NewQuery(`
		SELECT tx_offset, op, row_key, value_json, old_value_json
		FROM _electric_shape_log
		WHERE shape_id = {:id} AND tx_offset > {:tx}
		ORDER BY tx_offset
		LIMIT {:lim}
	`).Bind(dbx.Params{"id": shapeID, "tx": afterTx, "lim": limit + 1}).All(&rows)
	if err != nil {
		return nil, false, err
	}
	if len(rows) > limit {
		return rows[:limit], true, nil
	}
	return rows, false, nil
}

func insertLog(app core.App, shapeID string, tx int64, op, key string, value, old map[string]any) error {
	vb, err := json.Marshal(value)
	if err != nil {
		return err
	}
	oldJSON := ""
	if old != nil {
		ob, err := json.Marshal(old)
		if err != nil {
			return err
		}
		oldJSON = string(ob)
	}
	_, err = app.DB().NewQuery(`
		INSERT INTO _electric_shape_log (shape_id, tx_offset, op, row_key, value_json, old_value_json)
		VALUES ({:sid}, {:tx}, {:op}, {:key}, {:val}, {:old})
	`).Bind(dbx.Params{
		"sid": shapeID, "tx": tx, "op": op, "key": key, "val": string(vb), "old": oldJSON,
	}).Execute()
	return err
}

// allocTx takes the next shape-log offset with one UPDATE.
// A separate SELECT plus UPDATE races: PocketBase sends SELECT to the
// concurrent pool and writes to a different connection, so two saves can
// read the same next_tx and collide on the log primary key.
func (s *Service) allocTx(app core.App, id string) (int64, error) {
	var next int64
	err := app.DB().NewQuery(`
		UPDATE _electric_shapes
		SET next_tx = CASE WHEN next_tx < 1 THEN 2 ELSE next_tx + 1 END
		WHERE id = {:id}
		RETURNING next_tx
	`).Bind(dbx.Params{"id": id}).Row(&next)
	if err != nil {
		return 0, err
	}
	return next - 1, nil
}

// LogRecord appends shape operations for one committed record change.
// op is "insert", "update", or "delete". old is nil on insert.
func (s *Service) LogRecord(app core.App, op string, rec *core.Record, old *core.Record) error {
	if rec == nil || rec.Collection() == nil {
		return nil
	}
	table := rec.Collection().Name
	if strings.HasPrefix(table, "_") {
		return nil
	}
	shapes, err := s.shapesForTable(app, table)
	if err != nil || len(shapes) == 0 {
		return err
	}
	all, _, _ := inspectCollection(rec.Collection())
	var newPair valuePair
	if op != "delete" {
		newPair = valuesFromRecord(all, rec)
	}
	var oldPair valuePair
	if old != nil {
		oldPair = valuesFromRecord(all, old)
	}
	for _, sh := range shapes {
		selected, err := selectFields(all, sh.Columns)
		if err != nil {
			return err
		}
		compiled, err := CompileWhere(sh.Where)
		if err != nil {
			return err
		}
		newIn := false
		oldIn := false
		if op != "delete" {
			newIn, err = rowMatches(app, all, compiled, sh.Params, newPair.sql)
			if err != nil {
				return err
			}
		}
		if op != "insert" && old != nil {
			oldIn, err = rowMatches(app, all, compiled, sh.Params, oldPair.sql)
			if err != nil {
				return err
			}
		}
		var enc changeEnc
		switch op {
		case "insert":
			enc = encodeChange(selected, sh.PK, sh.Replica, nil, newPair.proto, false, newIn)
		case "delete":
			enc = encodeChange(selected, sh.PK, sh.Replica, oldPair.proto, nil, oldIn, false)
		default:
			enc = encodeChange(selected, sh.PK, sh.Replica, oldPair.proto, newPair.proto, oldIn, newIn)
		}
		if enc.skip {
			continue
		}
		err = app.RunInTransaction(func(txApp core.App) error {
			tx, err := s.allocTx(txApp, sh.ID)
			if err != nil {
				return err
			}
			return insertLog(txApp, sh.ID, tx, enc.op, enc.key, enc.value, enc.old)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func rowMatches(app core.App, all []fieldInfo, where *CompiledWhere, params map[string]string, sqlRow map[string]any) (bool, error) {
	if where == nil || where.expr == nil {
		return true, nil
	}
	sqlText := "SELECT 1 FROM (SELECT "
	for i, f := range all {
		if i > 0 {
			sqlText += ", "
		}
		sqlText += "{:c" + strconv.Itoa(i) + "} AS " + quoteIdent(f.Name)
	}
	sqlText += `) AS "__rec" WHERE ` + where.SQL("__rec", "p") + " LIMIT 1"
	bind := dbx.Params{}
	for i, f := range all {
		bind["c"+strconv.Itoa(i)] = sqlRow[f.Name]
	}
	for i := 1; i <= where.MaxParam; i++ {
		bind["p"+strconv.Itoa(i)] = params[strconv.Itoa(i)]
	}
	var one int
	err := app.DB().NewQuery(sqlText).Bind(bind).Row(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Invalidate rotates the shape handle and rebuilds its log so existing
// clients receive 409 must-refetch. This is DELETE /v1/shape.
// A shape that was never requested is not created; that is a 404.
func (s *Service) Invalidate(app core.App, def Definition, handle string) error {
	if err := normalizeDef(&def); err != nil {
		return err
	}
	existing, err := loadShape(app, def.id())
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return notFound("shape not found")
		}
		return err
	}
	if handle != "" && handle != existing.Handle {
		return notFound("shape handle not found")
	}
	return app.RunInTransaction(func(tx core.App) error {
		current, err := loadShape(tx, existing.ID)
		if err != nil {
			return err
		}
		if handle != "" && handle != current.Handle {
			return notFound("shape handle not found")
		}
		col, err := tx.FindCollectionByNameOrId(current.Table)
		if err != nil {
			return notFound("table not found")
		}
		all, _, hash := inspectCollection(col)
		selected, err := selectFields(all, current.Columns)
		if err != nil {
			return err
		}
		compiled, err := CompileWhere(current.Where)
		if err != nil {
			return err
		}
		if err := rotateShape(tx, current, hash, schemaJSON(selected)); err != nil {
			return err
		}
		if current.LogMode == "full" {
			return s.snapshotInto(tx, current, all, selected, compiled)
		}
		return nil
	})
}

// Subset reads a filtered, ordered page of the live table. It does not
// append to the shape log. electric-offset is the shape's end cursor,
// taken in the same transaction as the read.
func (s *Service) Subset(app core.App, sh *Shape, subWhere string, subParams map[string]string, orderBy string, limit, offset int) (data []map[string]any, meta map[string]any, end string, err error) {
	compiledShape, err := CompileWhere(sh.Where)
	if err != nil {
		return nil, nil, "", badRequest(err.Error())
	}
	compiledSub, err := CompileWhere(subWhere)
	if err != nil {
		return nil, nil, "", badRequest(err.Error())
	}
	col, err := app.FindCollectionByNameOrId(sh.Table)
	if err != nil {
		return nil, nil, "", notFound("table not found")
	}
	all, _, _ := inspectCollection(col)
	known := knownColumns(all)
	for _, name := range compiledSub.Idents {
		if !known[name] {
			return nil, nil, "", badRequest("unknown column " + name)
		}
	}
	for i := 1; i <= compiledSub.MaxParam; i++ {
		if _, ok := subParams[strconv.Itoa(i)]; !ok {
			return nil, nil, "", badRequest(fmt.Sprintf("missing subset params[%d]", i))
		}
	}
	selected := sh.Fields
	if len(selected) == 0 {
		selected, err = selectFields(all, sh.Columns)
		if err != nil {
			return nil, nil, "", badRequest(err.Error())
		}
	}
	var items []OrderItem
	if orderBy != "" {
		items, err = ParseOrderBy(orderBy)
		if err != nil {
			return nil, nil, "", badRequest(err.Error())
		}
		for _, it := range items {
			if !known[it.Col] {
				return nil, nil, "", badRequest("unknown column " + it.Col)
			}
		}
	}
	if (limit > 0 || offset > 0) && len(items) == 0 {
		return nil, nil, "", badRequest("subset order_by is required when limit or offset is set")
	}
	if limit <= 0 {
		limit = s.chunkRows()
	}
	if limit > 10000 {
		limit = 10000
	}
	if offset < 0 {
		return nil, nil, "", badRequest("subset offset must be >= 0")
	}

	whereSQL := compiledShape.SQL(sh.Table, "p")
	if compiledSub.expr != nil {
		whereSQL = "(" + whereSQL + " AND " + compiledSub.SQL(sh.Table, "s") + ")"
	}
	sqlText := "SELECT "
	for i, f := range selected {
		if i > 0 {
			sqlText += ", "
		}
		sqlText += quoteIdent(f.Name)
	}
	sqlText += " FROM " + quoteIdent(sh.Table) + " WHERE " + whereSQL
	if len(items) > 0 {
		sqlText += " ORDER BY " + RenderOrderBy(items, sh.Table)
	}
	sqlText += " LIMIT " + strconv.Itoa(limit) + " OFFSET " + strconv.Itoa(offset)

	var rows []dbx.NullStringMap
	err = app.RunInTransaction(func(tx core.App) error {
		current, err := loadShape(tx, sh.ID)
		if err != nil {
			return err
		}
		end = current.endCursor()
		bind := dbx.Params{}
		for i := 1; i <= compiledShape.MaxParam; i++ {
			bind["p"+strconv.Itoa(i)] = sh.Params[strconv.Itoa(i)]
		}
		for i := 1; i <= compiledSub.MaxParam; i++ {
			bind["s"+strconv.Itoa(i)] = subParams[strconv.Itoa(i)]
		}
		return tx.DB().NewQuery(sqlText).Bind(bind).All(&rows)
	})
	if err != nil {
		return nil, nil, "", err
	}
	mark := int(time.Now().UnixNano()%1_000_000_000) + 1
	data = make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		value := make(map[string]any, len(selected))
		var key string
		for _, f := range selected {
			val := protoFromScan(f, row[f.Name])
			value[f.Name] = val
			if f.Name == sh.PK || f.Primary {
				key = stringify(val)
			}
		}
		data = append(data, map[string]any{
			"headers": map[string]any{"operation": "insert", "snapshot_mark": mark},
			"key":     key,
			"value":   value,
		})
	}
	// xmin/xmax describe "everything up to end is visible". Log rows do not
	// carry txids, so the client keeps both the snapshot and later changes
	// and last-write-wins on the primary key.
	txNum := strings.TrimSuffix(end, "_0")
	if txNum == "" || txNum == "-1" {
		txNum = "0"
	}
	n, _ := strconv.ParseInt(txNum, 10, 64)
	meta = map[string]any{
		"xmin":          strconv.FormatInt(n+1, 10),
		"xmax":          strconv.FormatInt(n+1, 10),
		"xip_list":      []string{},
		"snapshot_mark": mark,
		"database_lsn":  strconv.FormatInt(n, 10),
	}
	sh.SchemaJSON = schemaJSON(selected)
	return data, meta, end, nil
}

// EndCursor reloads the shape's high-water mark.
func (s *Service) EndCursor(app core.App, id string) (string, error) {
	sh, err := loadShape(app, id)
	if err != nil {
		return "", err
	}
	return sh.endCursor(), nil
}
