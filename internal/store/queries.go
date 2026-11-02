package store

import (
	"encoding/json"
	"fmt"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"zero-pocketbase/internal/zql"
)

// QueryOp is one desired-queries patch operation from the client.
type QueryOp struct {
	Op   string          `json:"op"`
	Hash string          `json:"hash"`
	Name string          `json:"name"`
	Args []any           `json:"args"`
	AST  json.RawMessage `json:"ast"`
	TTL  *float64        `json:"ttl"`
}

// QueryError is a transform failure for one desired query.
type QueryError struct {
	Hash    string
	Name    string
	Message string
}

// ApplyQueries updates the desired set for one client. Failures are returned
// and those hashes are not stored, which keeps them out of got-queries.
func (s *Store) ApplyQueries(group, client string, ops []QueryOp) ([]QueryError, error) {
	s.lock()
	defer s.unlock()
	var failed []QueryError
	err := s.app.RunInTransaction(func(tx core.App) error {
		db := tx.NonconcurrentDB()
		for _, op := range ops {
			switch op.Op {
			case "clear":
				if err := exec(db, `DELETE FROM zero_desired WHERE client_group_id = {:g} AND client_id = {:c}`, dbx.Params{"g": group, "c": client}); err != nil {
					return err
				}
			case "del":
				if err := exec(db, `DELETE FROM zero_desired WHERE client_group_id = {:g} AND client_id = {:c} AND hash = {:h}`, dbx.Params{"g": group, "c": client, "h": op.Hash}); err != nil {
					return err
				}
			case "put":
				ast, qerr := s.resolve(op)
				if qerr != nil {
					name := op.Name
					if name == "" {
						name = "query"
					}
					failed = append(failed, QueryError{Hash: op.Hash, Name: name, Message: qerr.Error()})
					continue
				}
				raw, err := json.Marshal(ast)
				if err != nil {
					return err
				}
				argsRaw, err := json.Marshal(op.Args)
				if err != nil {
					return err
				}
				ttl := int64(300000)
				if op.TTL != nil {
					ttl = int64(*op.TTL)
					if ttl > 600000 {
						ttl = 600000
					}
					if ttl < 0 {
						ttl = 600000
					}
				}
				if err := exec(db, `
					INSERT INTO zero_desired(client_group_id, client_id, hash, name, args_json, ast_json, ttl)
					VALUES ({:g}, {:c}, {:h}, {:n}, {:a}, {:ast}, {:ttl})
					ON CONFLICT(client_group_id, client_id, hash) DO UPDATE SET
						name = excluded.name,
						args_json = excluded.args_json,
						ast_json = excluded.ast_json,
						ttl = excluded.ttl
				`, dbx.Params{
					"g": group, "c": client, "h": op.Hash, "n": op.Name,
					"a": string(argsRaw), "ast": string(raw), "ttl": ttl,
				}); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unknown query op %q", op.Op)
			}
		}
		return nil
	})
	return failed, err
}

func (s *Store) resolve(op QueryOp) (zql.AST, error) {
	if len(op.AST) > 0 && string(op.AST) != "null" {
		var ast zql.AST
		if err := json.Unmarshal(op.AST, &ast); err != nil {
			return zql.AST{}, fmt.Errorf("parse ast: %w", err)
		}
		if ast.Table == "" {
			return zql.AST{}, fmt.Errorf("query ast is missing a table")
		}
		if !isReplica(ast.Table) {
			return zql.AST{}, fmt.Errorf("unknown table %q", ast.Table)
		}
		return ast, nil
	}
	if op.Name == "" || s.planner == nil {
		return zql.AST{}, fmt.Errorf("unknown query")
	}
	ast, err := s.planner.Plan(op.Name, op.Args)
	if err != nil {
		return zql.AST{}, err
	}
	if !isReplica(ast.Table) {
		return zql.AST{}, fmt.Errorf("unknown table %q", ast.Table)
	}
	return ast, nil
}

type desiredQuery struct {
	Hash string
	AST  zql.AST
	TTL  int64
}

func (s *Store) loadDesired(db dbx.Builder, group, client string) ([]desiredQuery, error) {
	type row struct {
		Hash string `db:"hash"`
		AST  string `db:"ast_json"`
		TTL  int64  `db:"ttl"`
	}
	var rows []row
	err := db.NewQuery(`
		SELECT hash, ast_json, ttl FROM zero_desired
		WHERE client_group_id = {:g} AND client_id = {:c}
		ORDER BY hash
	`).Bind(dbx.Params{"g": group, "c": client}).All(&rows)
	if err != nil {
		return nil, err
	}
	out := make([]desiredQuery, 0, len(rows))
	for _, r := range rows {
		var ast zql.AST
		if err := json.Unmarshal([]byte(r.AST), &ast); err != nil {
			return nil, err
		}
		out = append(out, desiredQuery{Hash: r.Hash, AST: ast, TTL: r.TTL})
	}
	return out, nil
}

func (s *Store) loadEpoch(db dbx.Builder, group, client string, base int64) ([]desiredQuery, error) {
	if base < 0 {
		return nil, nil
	}
	var version int64
	err := db.NewQuery(`
		SELECT COALESCE(MAX(version), -1) FROM zero_epoch_mark
		WHERE client_group_id = {:g} AND client_id = {:c} AND version <= {:v}
	`).Bind(dbx.Params{"g": group, "c": client, "v": base}).Row(&version)
	if err != nil {
		return nil, err
	}
	if version < 0 {
		return nil, nil
	}
	type row struct {
		Hash string `db:"hash"`
		AST  string `db:"ast_json"`
		TTL  int64  `db:"ttl"`
	}
	var rows []row
	err = db.NewQuery(`
		SELECT hash, ast_json, ttl FROM zero_epoch
		WHERE client_group_id = {:g} AND client_id = {:c} AND version = {:v}
		ORDER BY hash
	`).Bind(dbx.Params{"g": group, "c": client, "v": version}).All(&rows)
	if err != nil {
		return nil, err
	}
	out := make([]desiredQuery, 0, len(rows))
	for _, r := range rows {
		var ast zql.AST
		if err := json.Unmarshal([]byte(r.AST), &ast); err != nil {
			return nil, err
		}
		out = append(out, desiredQuery{Hash: r.Hash, AST: ast, TTL: r.TTL})
	}
	return out, nil
}
