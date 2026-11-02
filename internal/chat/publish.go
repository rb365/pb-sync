package chat

import (
	"slices"
	"strings"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"pocketddp/internal/ddp"
)

func channelsPublication() ddp.Publication {
	return ddp.Publication{
		Name:        "channels",
		Collections: []string{channelsCollection},
		Open: func(app core.App, params []any) (any, ddp.View, error) {
			st, err := loadChannels(app)
			if err != nil {
				return nil, ddp.View{}, err
			}
			return st, st.view(), nil
		},
		Apply: func(app core.App, state any, ev ddp.Event) (any, ddp.View, bool, error) {
			st, _ := state.(*channelState)
			if st == nil || ev.Collection != channelsCollection {
				return state, ddp.View{}, false, nil
			}
			switch ev.Action {
			case "delete":
				if _, ok := st.byID[ev.ID]; !ok {
					return st, st.view(), false, nil
				}
				delete(st.byID, ev.ID)
				return st, st.view(), true, nil
			default:
				name, _ := ev.Fields["name"].(string)
				created, _ := ev.Fields["created"].(string)
				prev, ok := st.byID[ev.ID]
				next := map[string]any{"name": name, "created": created}
				if ok && prev["name"] == next["name"] && prev["created"] == next["created"] {
					return st, st.view(), false, nil
				}
				st.byID[ev.ID] = next
				return st, st.view(), true, nil
			}
		},
	}
}

type channelState struct {
	byID map[string]map[string]any
}

func (st *channelState) view() ddp.View {
	docs := make(map[string]map[string]any, len(st.byID))
	for id, fields := range st.byID {
		copied := make(map[string]any, len(fields))
		for k, v := range fields {
			copied[k] = v
		}
		docs[id] = copied
	}
	return ddp.View{Docs: ddp.Snapshot{channelsCollection: docs}}
}

func loadChannels(app core.App) (*channelState, error) {
	recs, err := app.FindRecordsByFilter(channelsCollection, "", "name,id", 0, 0)
	if err != nil {
		return nil, err
	}
	st := &channelState{byID: make(map[string]map[string]any, len(recs))}
	for _, rec := range recs {
		st.byID[rec.Id] = channelFields(rec)
	}
	return st, nil
}

func messagesPublication() ddp.Publication {
	return ddp.Publication{
		Name:        "messages",
		Collections: []string{messagesCollection},
		Open: func(app core.App, params []any) (any, ddp.View, error) {
			channelID, limit, err := messageParams(params)
			if err != nil {
				return nil, ddp.View{}, err
			}
			st, err := loadMessages(app, channelID, limit)
			if err != nil {
				return nil, ddp.View{}, err
			}
			return st, st.view(), nil
		},
		Apply: func(app core.App, state any, ev ddp.Event) (any, ddp.View, bool, error) {
			st, _ := state.(*msgState)
			if st == nil || ev.Collection != messagesCollection {
				return state, ddp.View{}, false, nil
			}
			switch ev.Action {
			case "delete":
				if !st.remove(ev.ID) {
					return st, st.view(), false, nil
				}
				if st.limit > 0 {
					reloaded, err := loadMessages(app, st.channelID, st.limit)
					if err != nil {
						return st, st.view(), true, nil
					}
					return reloaded, reloaded.view(), true, nil
				}
				return st, st.view(), true, nil
			default:
				channelID, _ := ev.Fields["channelId"].(string)
				if channelID != st.channelID {
					if st.remove(ev.ID) {
						return st, st.view(), true, nil
					}
					return st, st.view(), false, nil
				}
				it := msgItem{
					id:      ev.ID,
					created: asString(ev.Fields["created"]),
					fields: map[string]any{
						"channelId": channelID,
						"author":    asString(ev.Fields["author"]),
						"body":      asString(ev.Fields["body"]),
						"created":   asString(ev.Fields["created"]),
					},
				}
				if !st.upsert(it) {
					return st, st.view(), false, nil
				}
				return st, st.view(), true, nil
			}
		},
	}
}

type msgItem struct {
	id      string
	created string
	fields  map[string]any
}

type msgState struct {
	channelID string
	limit     int
	order     []string
	byID      map[string]msgItem
}

func (st *msgState) view() ddp.View {
	docs := make(map[string]map[string]any, len(st.order))
	for _, id := range st.order {
		it := st.byID[id]
		copied := make(map[string]any, len(it.fields))
		for k, v := range it.fields {
			copied[k] = v
		}
		docs[id] = copied
	}
	return ddp.View{Docs: ddp.Snapshot{messagesCollection: docs}}
}

func (st *msgState) remove(id string) bool {
	if _, ok := st.byID[id]; !ok {
		return false
	}
	delete(st.byID, id)
	st.order = slices.DeleteFunc(st.order, func(v string) bool { return v == id })
	return true
}

func (st *msgState) upsert(it msgItem) bool {
	removed := false
	if prev, ok := st.byID[it.id]; ok {
		if prev.created == it.created && prev.fields["author"] == it.fields["author"] && prev.fields["body"] == it.fields["body"] && prev.fields["channelId"] == it.fields["channelId"] {
			return false
		}
		st.remove(it.id)
		removed = true
	}
	if st.limit > 0 && len(st.order) >= st.limit {
		oldest := st.byID[st.order[0]]
		if itemLess(it, oldest) {
			return removed
		}
	}
	pos := len(st.order)
	for i, id := range st.order {
		if itemLess(it, st.byID[id]) {
			pos = i
			break
		}
	}
	st.order = append(st.order, "")
	copy(st.order[pos+1:], st.order[pos:])
	st.order[pos] = it.id
	st.byID[it.id] = it
	if st.limit > 0 && len(st.order) > st.limit {
		st.remove(st.order[0])
	}
	return true
}

func itemLess(a, b msgItem) bool {
	if a.created != b.created {
		return a.created < b.created
	}
	return a.id < b.id
}

func loadMessages(app core.App, channelID string, limit int) (*msgState, error) {
	sort := "created,id"
	queryLimit := limit
	if limit > 0 {
		sort = "-created,-id"
	} else {
		queryLimit = 0
	}
	recs, err := app.FindRecordsByFilter(
		messagesCollection,
		"channel = {:c}",
		sort,
		queryLimit,
		0,
		dbx.Params{"c": channelID},
	)
	if err != nil {
		return nil, err
	}
	st := &msgState{
		channelID: channelID,
		limit:     limit,
		byID:      make(map[string]msgItem, len(recs)),
	}
	items := make([]msgItem, 0, len(recs))
	for _, rec := range recs {
		fields := messageFields(rec)
		items = append(items, msgItem{
			id:      rec.Id,
			created: asString(fields["created"]),
			fields:  fields,
		})
	}
	slices.SortFunc(items, func(a, b msgItem) int {
		if a.created != b.created {
			return strings.Compare(a.created, b.created)
		}
		return strings.Compare(a.id, b.id)
	})
	for _, it := range items {
		st.order = append(st.order, it.id)
		st.byID[it.id] = it
	}
	return st, nil
}

func messageParams(params []any) (string, int, error) {
	if len(params) < 1 {
		return "", 0, ddp.Fail("validation", "messages requires a channel id")
	}
	channelID := strings.TrimSpace(asString(params[0]))
	if channelID == "" {
		return "", 0, ddp.Fail("validation", "messages requires a channel id")
	}
	limit := 120
	if len(params) >= 2 && params[1] != nil {
		n, ok := asInt(params[1])
		if !ok || n < 0 {
			return "", 0, ddp.Fail("validation", "limit must be a non-negative number")
		}
		limit = n
	}
	return channelID, limit, nil
}
