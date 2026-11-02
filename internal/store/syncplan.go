package store

import (
	"encoding/json"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"zero-pocketbase/internal/lexi"
)

// RowPatch is one put or del in a poke rowsPatch.
type RowPatch struct {
	Op    string
	Table string
	ID    string
	Row   map[string]any
}

// HashPatch is a got/desired query hash put or del.
type HashPatch struct {
	Op   string
	Hash string
	TTL  int64
}

// MutationPatch is one mutation result carried in the poke that advances LMID.
type MutationPatch struct {
	ClientID string
	ID       int64
	Result   map[string]any
}

// Plan is the next poke for one client.
type Plan struct {
	BaseCookie *string
	Cookie     string
	Version    int64
	Rows       []RowPatch
	Got        []HashPatch
	Desired    []HashPatch
	LMIDs      map[string]int64
	Mutations  []MutationPatch
	// Empty is a same-cookie poke with no patch. The client uses it to mark
	// queries authoritative after a reconnect that is already caught up.
	Empty bool
}

// SyncFor diffs what this client has (the epoch at its cookie) against the
// rows its current queries return at head.
func (s *Store) SyncFor(group, client string, base int64) (Plan, error) {
	s.lock()
	defer s.unlock()
	plan, needsBump, err := s.planLocked(group, client, base)
	if err != nil {
		return Plan{}, err
	}
	if needsBump {
		if err := s.app.RunInTransaction(func(tx core.App) error {
			_, err := s.allocVersion(tx)
			if err != nil {
				return err
			}
			s.batchVer = 0
			s.batchSeq = 0
			return nil
		}); err != nil {
			return Plan{}, err
		}
		plan, _, err = s.planLocked(group, client, base)
		if err != nil {
			return Plan{}, err
		}
	}
	if err := s.recordEpoch(s.app.NonconcurrentDB(), group, client, plan.Version); err != nil {
		return Plan{}, err
	}
	return plan, nil
}

func (s *Store) planLocked(group, client string, base int64) (Plan, bool, error) {
	db := s.app.DB()
	head, err := s.head(db)
	if err != nil {
		return Plan{}, false, err
	}
	if base > head {
		return Plan{}, false, ErrCookieAhead
	}
	haveQ, err := s.loadEpoch(db, group, client, base)
	if err != nil {
		return Plan{}, false, err
	}
	wantQ, err := s.loadDesired(db, group, client)
	if err != nil {
		return Plan{}, false, err
	}
	haveSet := rowSet{}
	if base >= 0 && len(haveQ) > 0 {
		snap, err := s.snapshotAt(db, base, head)
		if err != nil {
			return Plan{}, false, err
		}
		haveSet, err = evalSet(snap, haveQ)
		if err != nil {
			return Plan{}, false, err
		}
	}
	// Want is always the live head. SQL keeps a limited channel from shipping
	// every historical row; memory covers the AST shapes SQL does not.
	var wantSet rowSet
	set, ok, err := s.trySQLSet(db, wantQ)
	if err != nil {
		return Plan{}, false, err
	}
	if ok {
		wantSet = set
	} else {
		snap, err := s.snapshotAt(db, head, head)
		if err != nil {
			return Plan{}, false, err
		}
		wantSet, err = evalSet(snap, wantQ)
		if err != nil {
			return Plan{}, false, err
		}
	}
	dels, puts := diffRows(haveSet, wantSet)
	got := diffHashes(haveQ, wantQ)
	rows := append(dels, puts...)
	lmid, muts, err := s.mutationsSince(db, group, base, head)
	if err != nil {
		return Plan{}, false, err
	}
	nonempty := len(rows) > 0 || len(got) > 0 || len(lmid) > 0 || len(muts) > 0
	needsBump := nonempty && base == head
	cookie, err := lexi.Encode(lexi.Version(head))
	if err != nil {
		return Plan{}, false, err
	}
	var baseCookie *string
	if base >= 0 {
		s, err := lexi.Encode(lexi.Version(base))
		if err != nil {
			return Plan{}, false, err
		}
		baseCookie = &s
	}
	return Plan{
		BaseCookie: baseCookie,
		Cookie:     cookie,
		Version:    head,
		Rows:       rows,
		Got:        got,
		Desired:    got,
		LMIDs:      lmid,
		Mutations:  muts,
		Empty:      !nonempty,
	}, needsBump, nil
}

func diffHashes(have, want []desiredQuery) []HashPatch {
	hm := map[string]desiredQuery{}
	wm := map[string]desiredQuery{}
	for _, q := range have {
		hm[q.Hash] = q
	}
	for _, q := range want {
		wm[q.Hash] = q
	}
	var out []HashPatch
	for h := range hm {
		if _, ok := wm[h]; !ok {
			out = append(out, HashPatch{Op: "del", Hash: h})
		}
	}
	for h, q := range wm {
		if _, ok := hm[h]; !ok {
			out = append(out, HashPatch{Op: "put", Hash: h, TTL: q.TTL})
		}
	}
	return out
}

func (s *Store) mutationsSince(db dbx.Builder, group string, base, head int64) (map[string]int64, []MutationPatch, error) {
	if head <= base {
		return nil, nil, nil
	}
	type row struct {
		ClientID string `db:"client_id"`
		ID       int64  `db:"mutation_id"`
		Result   string `db:"result_json"`
		Version  int64  `db:"version"`
	}
	var rows []row
	err := db.NewQuery(`
		SELECT client_id, mutation_id, result_json, version FROM zero_mutation
		WHERE client_group_id = {:g} AND version > {:b} AND version <= {:h}
		ORDER BY version ASC, mutation_id ASC
	`).Bind(dbx.Params{"g": group, "b": base, "h": head}).All(&rows)
	if err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return nil, nil, nil
	}
	lmid := map[string]int64{}
	var patches []MutationPatch
	for _, r := range rows {
		if r.ID >= lmid[r.ClientID] {
			lmid[r.ClientID] = r.ID
		}
		var result map[string]any
		if err := json.Unmarshal([]byte(r.Result), &result); err != nil {
			return nil, nil, err
		}
		patches = append(patches, MutationPatch{ClientID: r.ClientID, ID: r.ID, Result: result})
	}
	return lmid, patches, nil
}

func (s *Store) recordEpoch(db dbx.Builder, group, client string, version int64) error {
	if err := exec(db, `
		INSERT INTO zero_epoch_mark(client_group_id, client_id, version)
		VALUES ({:g}, {:c}, {:v})
		ON CONFLICT DO NOTHING
	`, dbx.Params{"g": group, "c": client, "v": version}); err != nil {
		return err
	}
	want, err := s.loadDesired(db, group, client)
	if err != nil {
		return err
	}
	for _, q := range want {
		raw, err := json.Marshal(q.AST)
		if err != nil {
			return err
		}
		if err := exec(db, `
			INSERT INTO zero_epoch(client_group_id, client_id, version, hash, ast_json, ttl)
			VALUES ({:g}, {:c}, {:v}, {:h}, {:a}, {:t})
			ON CONFLICT(client_group_id, client_id, version, hash) DO UPDATE SET
				ast_json = excluded.ast_json, ttl = excluded.ttl
		`, dbx.Params{"g": group, "c": client, "v": version, "h": q.Hash, "a": string(raw), "t": q.TTL}); err != nil {
			return err
		}
	}
	return nil
}

// DeleteClients drops server state for the given ids and groups.
func (s *Store) DeleteClients(group string, clientIDs, groupIDs []string) error {
	s.lock()
	defer s.unlock()
	return s.app.RunInTransaction(func(tx core.App) error {
		db := tx.NonconcurrentDB()
		ids := append([]string{}, clientIDs...)
		for _, g := range groupIDs {
			type row struct {
				ID string `db:"client_id"`
			}
			var rows []row
			if err := db.NewQuery(`SELECT client_id FROM zero_client WHERE client_group_id = {:g}`).Bind(dbx.Params{"g": g}).All(&rows); err != nil {
				return err
			}
			for _, r := range rows {
				ids = append(ids, r.ID)
			}
			if err := exec(db, `DELETE FROM zero_client WHERE client_group_id = {:g}`, dbx.Params{"g": g}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_desired WHERE client_group_id = {:g}`, dbx.Params{"g": g}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_epoch WHERE client_group_id = {:g}`, dbx.Params{"g": g}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_epoch_mark WHERE client_group_id = {:g}`, dbx.Params{"g": g}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_mutation WHERE client_group_id = {:g}`, dbx.Params{"g": g}); err != nil {
				return err
			}
		}
		for _, id := range ids {
			g := group
			if err := exec(db, `DELETE FROM zero_client WHERE client_group_id = {:g} AND client_id = {:c}`, dbx.Params{"g": g, "c": id}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_desired WHERE client_group_id = {:g} AND client_id = {:c}`, dbx.Params{"g": g, "c": id}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_epoch WHERE client_group_id = {:g} AND client_id = {:c}`, dbx.Params{"g": g, "c": id}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_epoch_mark WHERE client_group_id = {:g} AND client_id = {:c}`, dbx.Params{"g": g, "c": id}); err != nil {
				return err
			}
			if err := exec(db, `DELETE FROM zero_mutation WHERE client_group_id = {:g} AND client_id = {:c}`, dbx.Params{"g": g, "c": id}); err != nil {
				return err
			}
		}
		return nil
	})
}
