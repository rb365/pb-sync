package repsync

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/pocketbase/dbx"
)

const (
	keyQuery = "control/query"
	cvrKeep  = 8
)

type storedCVR struct {
	ClientGroupID   string
	Entities        map[string]int64
	LastMutationIDs map[string]int64
}

// Pull builds the patch that brings this client group from its cookie to
// the current client view. A missing or foreign cookie yields clear + puts
// (a reset). An unchanged view returns an empty patch and the same cookie.
func (e *Engine) Pull(req PullRequest, userID string) (PullResponse, error) {
	if req.PullVersion != 1 {
		return PullResponse{}, &VersionError{Kind: "pull"}
	}
	if req.SchemaVersion != SchemaVersion {
		return PullResponse{}, &VersionError{Kind: "schema"}
	}
	if !validID(req.ClientGroupID) || !validID(req.ProfileID) {
		return PullResponse{}, fmt.Errorf("%w: clientGroupID or profileID", ErrBadRequest)
	}

	var resp PullResponse
	err := e.transact(func(db dbx.Builder) error {
		group, err := ensureGroup(db, req.ClientGroupID, userID)
		if err != nil {
			return err
		}
		prev, err := loadPrevCVR(db, req)
		if err != nil {
			return err
		}
		versions, limit, err := loadViewVersions(db, req.ProfileID)
		if err != nil {
			return err
		}
		lmids, err := loadLMIDs(db, req.ClientGroupID)
		if err != nil {
			return err
		}
		if prev != nil && sameIntMap(prev.Entities, versions) && sameIntMap(prev.LastMutationIDs, lmids) {
			order := int64(0)
			cvrID := ""
			if req.Cookie != nil {
				order = req.Cookie.Order
				cvrID = req.Cookie.CVRID
			}
			resp = PullResponse{
				Cookie:                Cookie{Order: order, CVRID: cvrID},
				LastMutationIDChanges: map[string]int64{},
				Patch:                 []PatchOp{},
			}
			return nil
		}

		patch := make([]PatchOp, 0)
		if prev == nil {
			patch = append(patch, PatchOp{Op: "clear"})
		} else {
			dels := make([]string, 0)
			for key := range prev.Entities {
				if _, ok := versions[key]; !ok {
					dels = append(dels, key)
				}
			}
			sort.Strings(dels)
			for _, key := range dels {
				patch = append(patch, PatchOp{Op: "del", Key: key})
			}
		}

		changed := make([]string, 0)
		for key, ver := range versions {
			if prev == nil {
				changed = append(changed, key)
				continue
			}
			old, ok := prev.Entities[key]
			if !ok || old != ver {
				changed = append(changed, key)
			}
		}
		sort.Strings(changed)
		values, err := fetchValues(db, changed, limit)
		if err != nil {
			return err
		}
		for _, key := range changed {
			val, ok := values[key]
			if !ok {
				return fmt.Errorf("missing value for %s", key)
			}
			patch = append(patch, PatchOp{Op: "put", Key: key, Value: val})
		}

		changes := map[string]int64{}
		if prev == nil {
			for id, lmid := range lmids {
				changes[id] = lmid
			}
		} else {
			for id, lmid := range lmids {
				if prev.LastMutationIDs[id] != lmid {
					changes[id] = lmid
				}
			}
		}

		var prevOrder int64
		if req.Cookie != nil {
			prevOrder = req.Cookie.Order
		}
		nextOrder := prevOrder
		if group.CVRVersion > nextOrder {
			nextOrder = group.CVRVersion
		}
		nextOrder++

		cvrID, err := newCVRID()
		if err != nil {
			return err
		}
		if err := saveCVR(db, cvrID, req.ClientGroupID, nextOrder, versions, lmids); err != nil {
			return err
		}
		if _, err := db.NewQuery(
			`UPDATE rep_client_group SET cvr_version = {:v} WHERE id = {:id}`,
		).Bind(dbx.Params{"v": nextOrder, "id": group.ID}).Execute(); err != nil {
			return err
		}
		if _, err := db.NewQuery(
			`DELETE FROM rep_cvr WHERE client_group_id = {:g} AND cvr_version <= {:min}`,
		).Bind(dbx.Params{"g": group.ID, "min": nextOrder - cvrKeep}).Execute(); err != nil {
			return err
		}

		resp = PullResponse{
			Cookie:                Cookie{Order: nextOrder, CVRID: cvrID},
			LastMutationIDChanges: changes,
			Patch:                 patch,
		}
		return nil
	})
	return resp, err
}

func loadPrevCVR(db dbx.Builder, req PullRequest) (*storedCVR, error) {
	if req.Cookie == nil || req.Cookie.CVRID == "" {
		return nil, nil
	}
	var row struct {
		ClientGroupID string `db:"client_group_id"`
		Data          string `db:"data"`
	}
	err := db.NewQuery(
		`SELECT client_group_id, data FROM rep_cvr WHERE id = {:id}`,
	).Bind(dbx.Params{"id": req.Cookie.CVRID}).One(&row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if row.ClientGroupID != req.ClientGroupID {
		return nil, nil
	}
	var body struct {
		Entities        map[string]int64 `json:"entities"`
		LastMutationIDs map[string]int64 `json:"lastMutationIDs"`
	}
	if err := json.Unmarshal([]byte(row.Data), &body); err != nil {
		// Unreadable CVR: reset rather than fail the client.
		return nil, nil
	}
	if body.Entities == nil {
		body.Entities = map[string]int64{}
	}
	if body.LastMutationIDs == nil {
		body.LastMutationIDs = map[string]int64{}
	}
	return &storedCVR{
		ClientGroupID:   row.ClientGroupID,
		Entities:        body.Entities,
		LastMutationIDs: body.LastMutationIDs,
	}, nil
}

func loadViewVersions(db dbx.Builder, profileID string) (map[string]int64, int, error) {
	limit, qver, err := profileLimit(db, profileID)
	if err != nil {
		return nil, 0, err
	}
	out := map[string]int64{keyQuery: qver}

	var channels []struct {
		ID      string `db:"id"`
		Version int64  `db:"version"`
	}
	if err := db.NewQuery(`SELECT id, version FROM channel`).All(&channels); err != nil {
		return nil, 0, err
	}
	for _, c := range channels {
		out["channel/"+c.ID] = c.Version
	}

	var messages []struct {
		ID      string `db:"id"`
		Version int64  `db:"version"`
	}
	if limit == 0 {
		err = db.NewQuery(`SELECT id, version FROM message`).All(&messages)
	} else {
		err = db.NewQuery(`
			WITH ranked AS (
				SELECT id, version,
				       ROW_NUMBER() OVER (
				         PARTITION BY channel_id
				         ORDER BY created_at DESC, id DESC
				       ) AS rn
				FROM message
			)
			SELECT id, version FROM ranked WHERE rn <= {:limit}
		`).Bind(dbx.Params{"limit": limit}).All(&messages)
	}
	if err != nil {
		return nil, 0, err
	}
	for _, m := range messages {
		out["message/"+m.ID] = m.Version
	}
	return out, limit, nil
}

func profileLimit(db dbx.Builder, profileID string) (int, int64, error) {
	var row struct {
		MessageLimit int   `db:"message_limit"`
		Version      int64 `db:"version"`
	}
	err := db.NewQuery(
		`SELECT message_limit, version FROM profile_query WHERE profile_id = {:id}`,
	).Bind(dbx.Params{"id": profileID}).One(&row)
	if errors.Is(err, sql.ErrNoRows) {
		return DefaultMessageLimit, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return row.MessageLimit, row.Version, nil
}

func loadLMIDs(db dbx.Builder, groupID string) (map[string]int64, error) {
	var rows []struct {
		ID             string `db:"id"`
		LastMutationID int64  `db:"last_mutation_id"`
	}
	err := db.NewQuery(
		`SELECT id, last_mutation_id FROM rep_client WHERE client_group_id = {:g}`,
	).Bind(dbx.Params{"g": groupID}).All(&rows)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		out[r.ID] = r.LastMutationID
	}
	return out, nil
}

func fetchValues(db dbx.Builder, keys []string, limit int) (map[string]any, error) {
	out := make(map[string]any, len(keys))
	var msgIDs, chanIDs []string
	for _, key := range keys {
		switch {
		case key == keyQuery:
			out[key] = QueryValue{MessageLimit: limit}
		case strings.HasPrefix(key, "message/"):
			msgIDs = append(msgIDs, strings.TrimPrefix(key, "message/"))
		case strings.HasPrefix(key, "channel/"):
			chanIDs = append(chanIDs, strings.TrimPrefix(key, "channel/"))
		default:
			return nil, fmt.Errorf("unexpected client view key %q", key)
		}
	}
	if err := loadChannels(db, chanIDs, out); err != nil {
		return nil, err
	}
	if err := loadMessages(db, msgIDs, out); err != nil {
		return nil, err
	}
	return out, nil
}

func loadChannels(db dbx.Builder, ids []string, out map[string]any) error {
	if len(ids) == 0 {
		return nil
	}
	for _, chunk := range chunks(ids, 400) {
		clause, params := inParams("c", chunk)
		var rows []struct {
			ID        string `db:"id"`
			Name      string `db:"name"`
			CreatedAt int64  `db:"created_at"`
		}
		err := db.NewQuery(
			`SELECT id, name, created_at FROM channel WHERE id IN (` + clause + `)`,
		).Bind(params).All(&rows)
		if err != nil {
			return err
		}
		for _, r := range rows {
			out["channel/"+r.ID] = ChannelValue{ID: r.ID, Name: r.Name, CreatedAt: r.CreatedAt}
		}
	}
	return nil
}

func loadMessages(db dbx.Builder, ids []string, out map[string]any) error {
	if len(ids) == 0 {
		return nil
	}
	for _, chunk := range chunks(ids, 400) {
		clause, params := inParams("m", chunk)
		var rows []struct {
			ID        string `db:"id"`
			ChannelID string `db:"channel_id"`
			Author    string `db:"author"`
			Body      string `db:"body"`
			CreatedAt int64  `db:"created_at"`
		}
		err := db.NewQuery(
			`SELECT id, channel_id, author, body, created_at FROM message WHERE id IN (` + clause + `)`,
		).Bind(params).All(&rows)
		if err != nil {
			return err
		}
		for _, r := range rows {
			out["message/"+r.ID] = MessageValue{
				ID: r.ID, ChannelID: r.ChannelID, Author: r.Author,
				Body: r.Body, CreatedAt: r.CreatedAt,
			}
		}
	}
	return nil
}

func chunks(ids []string, n int) [][]string {
	var out [][]string
	for len(ids) > 0 {
		if len(ids) < n {
			n = len(ids)
		}
		out = append(out, ids[:n])
		ids = ids[n:]
	}
	return out
}

func inParams(prefix string, ids []string) (string, dbx.Params) {
	parts := make([]string, len(ids))
	params := dbx.Params{}
	for i, id := range ids {
		k := fmt.Sprintf("%s%d", prefix, i)
		parts[i] = "{:" + k + "}"
		params[k] = id
	}
	return strings.Join(parts, ","), params
}

func saveCVR(db dbx.Builder, id, groupID string, order int64, entities, lmids map[string]int64) error {
	body, err := json.Marshal(struct {
		Entities        map[string]int64 `json:"entities"`
		LastMutationIDs map[string]int64 `json:"lastMutationIDs"`
	}{entities, lmids})
	if err != nil {
		return err
	}
	_, err = db.NewQuery(
		`INSERT INTO rep_cvr (id, client_group_id, cvr_version, data)
		 VALUES ({:id}, {:g}, {:v}, {:data})`,
	).Bind(dbx.Params{
		"id": id, "g": groupID, "v": order, "data": string(body),
	}).Execute()
	return err
}

func sameIntMap(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
