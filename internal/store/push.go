package store

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// AppError is a mutator failure that still consumes the LMID. The optimistic
// row is rebased away because the poke advances the client without that row.
type AppError struct{ Message string }

func (e *AppError) Error() string { return e.Message }

// Mutation is one entry of a push message.
type Mutation struct {
	Type      string
	ID        int64
	ClientID  string
	Name      string
	Args      []any
	Timestamp int64
}

// PushResult is one entry of pushResponse and, when the LMID advances, of
// the following poke's mutationsPatch.
type PushResult struct {
	ClientID string
	ID       int64
	Result   map[string]any
}

var idPattern = regexp.MustCompile(`^[a-z0-9]{1,64}$`)

// Push applies mutations in order. Each accepted mutation is its own
// replica version so a later poke can carry the row change and the LMID
// together.
func (s *Store) Push(group string, muts []Mutation) ([]PushResult, error) {
	out := make([]PushResult, 0, len(muts))
	for _, m := range muts {
		res, err := s.pushOne(group, m)
		if err != nil {
			return out, err
		}
		out = append(out, res)
		if _, ooo := res.Result["error"]; ooo && res.Result["error"] == "oooMutation" {
			break
		}
	}
	return out, nil
}

func (s *Store) pushOne(group string, m Mutation) (PushResult, error) {
	res := PushResult{ClientID: m.ClientID, ID: m.ID}
	var ooo bool
	err := s.Transact(func(tx core.App) error {
		db := tx.NonconcurrentDB()
		cur, err := s.lmid(db, group, m.ClientID)
		if err != nil {
			return err
		}
		if m.ID < 1 || m.ID <= cur {
			return errRollback
		}
		if m.ID != cur+1 {
			ooo = true
			return errRollback
		}
		if _, err := db.NewQuery("SAVEPOINT zmut").Execute(); err != nil {
			return err
		}
		applyErr := s.applyMutation(tx, m)
		if applyErr != nil {
			if _, err := db.NewQuery("ROLLBACK TO zmut").Execute(); err != nil {
				return err
			}
			if _, err := db.NewQuery("RELEASE zmut").Execute(); err != nil {
				return err
			}
			res.Result = map[string]any{"error": "app", "message": applyErr.Error()}
		} else {
			if _, err := db.NewQuery("RELEASE zmut").Execute(); err != nil {
				return err
			}
			res.Result = map[string]any{"data": nil}
		}
		if err := exec(db, `
			INSERT INTO zero_client(client_group_id, client_id, last_mutation_id)
			VALUES ({:g}, {:c}, {:id})
			ON CONFLICT(client_group_id, client_id) DO UPDATE SET last_mutation_id = excluded.last_mutation_id
		`, dbx.Params{"g": group, "c": m.ClientID, "id": m.ID}); err != nil {
			return err
		}
		raw, err := json.Marshal(res.Result)
		if err != nil {
			return err
		}
		return exec(db, `
			INSERT INTO zero_mutation(client_group_id, client_id, mutation_id, version, result_json)
			VALUES ({:g}, {:c}, {:id}, {:v}, {:r})
		`, dbx.Params{"g": group, "c": m.ClientID, "id": m.ID, "v": s.batchVer, "r": string(raw)})
	})
	if err == errRollback {
		if ooo {
			res.Result = map[string]any{"error": "oooMutation"}
			return res, nil
		}
		res.Result = map[string]any{"error": "alreadyProcessed"}
		return res, nil
	}
	if err != nil {
		return PushResult{}, err
	}
	return res, nil
}

var errRollback = fmt.Errorf("rollback mutation tx")

func (s *Store) applyMutation(tx core.App, m Mutation) error {
	switch m.Type {
	case "crud", "":
		if m.Name == "_zero_crud" || m.Type == "crud" {
			return applyCRUD(tx, m.Args)
		}
	}
	if m.Name == "_zero_crud" {
		return applyCRUD(tx, m.Args)
	}
	if s.mutator == nil {
		return &AppError{Message: "no mutator registry"}
	}
	return s.mutator.Apply(tx, m.Name, m.Args)
}

func applyCRUD(tx core.App, args []any) error {
	obj, err := oneObject(args)
	if err != nil {
		return err
	}
	rawOps, _ := obj["ops"].([]any)
	if rawOps == nil {
		return &AppError{Message: "crud mutation is missing ops"}
	}
	for _, raw := range rawOps {
		op, ok := raw.(map[string]any)
		if !ok {
			return &AppError{Message: "crud op is not an object"}
		}
		name, _ := op["op"].(string)
		table, _ := op["tableName"].(string)
		if !isReplica(table) {
			return &AppError{Message: "unknown table " + table}
		}
		switch name {
		case "insert":
			row, err := objectRow(op["value"])
			if err != nil {
				return err
			}
			if err := insertIgnore(tx, table, row); err != nil {
				return err
			}
		case "upsert":
			row, err := objectRow(op["value"])
			if err != nil {
				return err
			}
			if err := upsertRow(tx, table, row); err != nil {
				return err
			}
		case "update":
			row, err := objectRow(op["value"])
			if err != nil {
				return err
			}
			if err := updateRow(tx, table, row); err != nil {
				return err
			}
		case "delete":
			id, err := pkOf(op["value"])
			if err != nil {
				return err
			}
			if err := deleteRow(tx, table, id); err != nil {
				return err
			}
		default:
			return &AppError{Message: "unknown crud op " + name}
		}
	}
	return nil
}

func oneObject(args []any) (map[string]any, error) {
	if len(args) == 0 {
		return nil, &AppError{Message: "missing arguments"}
	}
	obj, ok := args[0].(map[string]any)
	if !ok {
		return nil, &AppError{Message: "argument must be an object"}
	}
	return obj, nil
}

func objectRow(v any) (map[string]any, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, &AppError{Message: "row value must be an object"}
	}
	out := make(map[string]any, len(obj))
	for k, val := range obj {
		out[k] = norm(val)
	}
	return out, nil
}

func pkOf(v any) (string, error) {
	obj, err := objectRow(v)
	if err != nil {
		return "", err
	}
	id, _ := obj["id"].(string)
	if !idPattern.MatchString(id) {
		return "", &AppError{Message: "id must be 1-64 lowercase letters or digits"}
	}
	return id, nil
}

func insertIgnore(tx core.App, table string, row map[string]any) error {
	id, err := pkOf(row)
	if err != nil {
		return err
	}
	if _, err := tx.FindRecordById(table, id); err == nil {
		return nil
	}
	return insertFresh(tx, table, id, row)
}

func upsertRow(tx core.App, table string, row map[string]any) error {
	id, err := pkOf(row)
	if err != nil {
		return err
	}
	rec, err := tx.FindRecordById(table, id)
	if err != nil {
		return insertFresh(tx, table, id, row)
	}
	applyFields(rec, row)
	return tx.Save(rec)
}

func updateRow(tx core.App, table string, row map[string]any) error {
	id, err := pkOf(row)
	if err != nil {
		return err
	}
	rec, err := tx.FindRecordById(table, id)
	if err != nil {
		return nil
	}
	applyFields(rec, row)
	return tx.Save(rec)
}

func deleteRow(tx core.App, table, id string) error {
	rec, err := tx.FindRecordById(table, id)
	if err != nil {
		return nil
	}
	return tx.Delete(rec)
}

func insertFresh(tx core.App, table, id string, row map[string]any) error {
	col, err := tx.FindCollectionByNameOrId(table)
	if err != nil {
		return err
	}
	rec := core.NewRecord(col)
	rec.Id = id
	applyFields(rec, row)
	return tx.Save(rec)
}

func applyFields(rec *core.Record, row map[string]any) {
	cols := replicaCols[rec.Collection().Name]
	allowed := map[string]bool{}
	for _, c := range cols {
		allowed[c] = true
	}
	for k, v := range row {
		if k == "id" || !allowed[k] {
			continue
		}
		rec.Set(k, v)
	}
}

// PutRow is the server-side insert used by the demo seed and the bench.
func (s *Store) PutRow(table string, row map[string]any) error {
	return s.Transact(func(tx core.App) error {
		return upsertRow(tx, table, row)
	})
}

// SeedMessages writes n messages. separate gives each message its own
// version so a disconnected client has that many changelog entries to catch
// up; otherwise the whole batch is one version.
func (s *Store) SeedMessages(channelID, authorID string, n int, separate bool, createdAtBase int64) error {
	if !separate {
		return s.Transact(func(tx core.App) error {
			if err := upsertRow(tx, "channel", map[string]any{"id": channelID, "name": channelID}); err != nil {
				return err
			}
			if err := upsertRow(tx, "author", map[string]any{"id": authorID, "name": authorID}); err != nil {
				return err
			}
			base, err := nextCreatedAt(tx.NonconcurrentDB(), channelID, createdAtBase)
			if err != nil {
				return err
			}
			for i := 0; i < n; i++ {
				if err := insertFresh(tx, "message", randomID(), map[string]any{
					"channelID": channelID,
					"authorID":  authorID,
					"body":      fmt.Sprintf("bench %d", i),
					"createdAt": base + int64(i),
				}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := s.PutRow("channel", map[string]any{"id": channelID, "name": channelID}); err != nil {
		return err
	}
	if err := s.PutRow("author", map[string]any{"id": authorID, "name": authorID}); err != nil {
		return err
	}
	base, err := nextCreatedAt(s.app.DB(), channelID, createdAtBase)
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		created := base + int64(i)
		if err := s.Transact(func(tx core.App) error {
			return insertFresh(tx, "message", randomID(), map[string]any{
				"channelID": channelID,
				"authorID":  authorID,
				"body":      fmt.Sprintf("missed %d", i),
				"createdAt": created,
			})
		}); err != nil {
			return err
		}
	}
	return nil
}

// nextCreatedAt keeps a later seed strictly newer than rows already in the
// channel. A batch of n rows uses base+i, which can land ahead of wall time.
func nextCreatedAt(db dbx.Builder, channelID string, floor int64) (int64, error) {
	var max int64
	err := db.NewQuery(`SELECT COALESCE(MAX("createdAt"), 0) FROM "message" WHERE "channelID" = {:c}`).
		Bind(dbx.Params{"c": channelID}).Row(&max)
	if err != nil {
		return 0, err
	}
	if max >= floor {
		return max + 1, nil
	}
	return floor, nil
}

func randomID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])[:15]
}
