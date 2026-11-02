package cojson

import (
	"encoding/json"
	"strings"
)

// Dependencies ports getDependedOnCoValuesFromRawData. Group rules and
// session account ids are visible without decrypting private transactions.
// Trusting group ops contribute parent_ refs and co_ keys; child_ refs are
// intentionally ignored, matching getGroupDependentKey.
func Dependencies(self string, header []byte, sessionIDs []string, txs [][]byte) []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(id string) {
		if !IsRawCoID(id) || id == self {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}

	var view struct {
		Ruleset struct {
			Type  string `json:"type"`
			Group string `json:"group"`
		} `json:"ruleset"`
		Meta json.RawMessage `json:"meta"`
	}
	_ = json.Unmarshal(header, &view)
	if view.Ruleset.Type == "ownedByGroup" {
		add(view.Ruleset.Group)
	}
	if src := metaSource(view.Meta); src != "" {
		add(src)
	}
	for _, sid := range sessionIDs {
		add(accountFromSession(sid))
	}
	if view.Ruleset.Type == "group" {
		for _, tx := range txs {
			for _, id := range groupTxDeps(tx) {
				add(id)
			}
		}
	}
	return out
}

func metaSource(meta json.RawMessage) string {
	meta = json.RawMessage(strings.TrimSpace(string(meta)))
	if len(meta) == 0 || meta[0] != '{' {
		return ""
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(meta, &m); err != nil {
		return ""
	}
	raw, ok := m["source"]
	if !ok {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

func accountFromSession(sessionID string) string {
	i := strings.Index(sessionID, "_session")
	if i <= 0 {
		return ""
	}
	id := sessionID[:i]
	if strings.HasPrefix(id, "co_") && IsRawCoID(id) {
		return id
	}
	return ""
}

func groupTxDeps(tx []byte) []string {
	var probe struct {
		Privacy string          `json:"privacy"`
		Changes json.RawMessage `json:"changes"`
	}
	if err := json.Unmarshal(tx, &probe); err != nil || probe.Privacy != "trusting" {
		return nil
	}
	var changes string
	if err := json.Unmarshal(probe.Changes, &changes); err != nil {
		return nil
	}
	var ops []struct {
		Op  string `json:"op"`
		Key string `json:"key"`
	}
	if err := json.Unmarshal([]byte(changes), &ops); err != nil {
		return nil
	}
	var ids []string
	for _, op := range ops {
		if op.Op != "set" || op.Key == "" {
			continue
		}
		if id := groupDependentKey(op.Key); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// DependencyIDs is the set sendNewContent pushes before this CoValue.
// It is recomputed from the stored header, session ids, and trusting group
// transactions. Private transaction bodies are not decrypted.
func (cv *CoValue) DependencyIDs() []string {
	if cv == nil || len(cv.Header) == 0 {
		return nil
	}
	sids := make([]string, 0, len(cv.SessionOrder))
	var txs [][]byte
	for _, sid := range cv.SessionOrder {
		s := cv.Sessions[sid]
		if s == nil {
			continue
		}
		sids = append(sids, sid)
		txs = append(txs, s.Txs...)
	}
	return Dependencies(cv.ID, cv.Header, sids, txs)
}

func groupDependentKey(key string) string {
	if strings.HasPrefix(key, "parent_") {
		return key[len("parent_"):]
	}
	if strings.HasPrefix(key, "co_") {
		return key
	}
	return ""
}
