package repsync

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pocketbase/dbx"
)

func applyMutation(db dbx.Builder, profileID string, m Mutation) error {
	raw, err := argsJSON(m.Args)
	if err != nil {
		return permanent(err)
	}
	switch m.Name {
	case "createChannel":
		return mutCreateChannel(db, raw)
	case "createMessage":
		return mutCreateMessage(db, raw)
	case "deleteMessage":
		return mutDeleteMessage(db, raw)
	case "setWindow":
		return mutSetWindow(db, profileID, raw)
	default:
		return permanent(fmt.Errorf("unknown mutator %q", m.Name))
	}
}

func argsJSON(args any) ([]byte, error) {
	switch v := args.(type) {
	case nil:
		return []byte("null"), nil
	case json.RawMessage:
		if len(v) == 0 {
			return []byte("null"), nil
		}
		return v, nil
	default:
		return json.Marshal(v)
	}
}

type channelArgs struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	CreatedAt int64  `json:"createdAt"`
}

func mutCreateChannel(db dbx.Builder, raw []byte) error {
	var a channelArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return permanent(err)
	}
	if !validID(a.ID) {
		return permanent(fmt.Errorf("invalid channel id"))
	}
	name := strings.TrimSpace(a.Name)
	if name == "" || utf8.RuneCountInString(name) > 80 {
		return permanent(fmt.Errorf("invalid channel name"))
	}
	a.CreatedAt = clampTime(a.CreatedAt)
	var n int
	if err := db.NewQuery(`SELECT COUNT(*) FROM channel WHERE id = {:id}`).
		Bind(dbx.Params{"id": a.ID}).Row(&n); err != nil {
		return err
	}
	ver, err := nextVersion(db)
	if err != nil {
		return err
	}
	if n == 0 {
		_, err = db.NewQuery(
			`INSERT INTO channel (id, name, created_at, version) VALUES ({:id}, {:name}, {:created}, {:ver})`,
		).Bind(dbx.Params{"id": a.ID, "name": name, "created": a.CreatedAt, "ver": ver}).Execute()
		return err
	}
	_, err = db.NewQuery(
		`UPDATE channel SET name = {:name}, version = {:ver} WHERE id = {:id}`,
	).Bind(dbx.Params{"id": a.ID, "name": name, "ver": ver}).Execute()
	return err
}

type messageArgs struct {
	ID        string `json:"id"`
	ChannelID string `json:"channelID"`
	Author    string `json:"author"`
	Body      string `json:"body"`
	CreatedAt int64  `json:"createdAt"`
}

func mutCreateMessage(db dbx.Builder, raw []byte) error {
	var a messageArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return permanent(err)
	}
	if !validID(a.ID) || !validID(a.ChannelID) {
		return permanent(fmt.Errorf("invalid message id"))
	}
	author := strings.TrimSpace(a.Author)
	body := strings.TrimSpace(a.Body)
	if author == "" || utf8.RuneCountInString(author) > 80 {
		return permanent(fmt.Errorf("invalid author"))
	}
	if body == "" || utf8.RuneCountInString(body) > 4000 {
		return permanent(fmt.Errorf("invalid body"))
	}
	var channels int
	if err := db.NewQuery(`SELECT COUNT(*) FROM channel WHERE id = {:id}`).
		Bind(dbx.Params{"id": a.ChannelID}).Row(&channels); err != nil {
		return err
	}
	if channels == 0 {
		return permanent(fmt.Errorf("unknown channel %q", a.ChannelID))
	}
	a.CreatedAt = clampTime(a.CreatedAt)
	var n int
	if err := db.NewQuery(`SELECT COUNT(*) FROM message WHERE id = {:id}`).
		Bind(dbx.Params{"id": a.ID}).Row(&n); err != nil {
		return err
	}
	ver, err := nextVersion(db)
	if err != nil {
		return err
	}
	params := dbx.Params{
		"id": a.ID, "channel": a.ChannelID, "author": author,
		"body": body, "created": a.CreatedAt, "ver": ver,
	}
	if n == 0 {
		_, err = db.NewQuery(
			`INSERT INTO message (id, channel_id, author, body, created_at, version)
			 VALUES ({:id}, {:channel}, {:author}, {:body}, {:created}, {:ver})`,
		).Bind(params).Execute()
		return err
	}
	_, err = db.NewQuery(
		`UPDATE message
		 SET channel_id = {:channel}, author = {:author}, body = {:body},
		     created_at = {:created}, version = {:ver}
		 WHERE id = {:id}`,
	).Bind(params).Execute()
	return err
}

func mutDeleteMessage(db dbx.Builder, raw []byte) error {
	var a struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &a); err != nil {
		return permanent(err)
	}
	if !validID(a.ID) {
		return permanent(fmt.Errorf("invalid message id"))
	}
	// Hard delete. Row versioning does not need a tombstone: the key falls
	// out of the next client-view record and the diff emits op:del.
	_, err := db.NewQuery(`DELETE FROM message WHERE id = {:id}`).
		Bind(dbx.Params{"id": a.ID}).Execute()
	return err
}

func mutSetWindow(db dbx.Builder, profileID string, raw []byte) error {
	var a struct {
		MessageLimit int `json:"messageLimit"`
	}
	if err := json.Unmarshal(raw, &a); err != nil {
		return permanent(err)
	}
	return writeWindow(db, profileID, a.MessageLimit)
}

func writeWindow(db dbx.Builder, profileID string, limit int) error {
	if !validID(profileID) {
		return permanent(fmt.Errorf("invalid profile id"))
	}
	if limit < 0 || limit > 100000 {
		return permanent(fmt.Errorf("invalid message limit"))
	}
	ver, err := nextVersion(db)
	if err != nil {
		return err
	}
	_, err = db.NewQuery(
		`INSERT INTO profile_query (profile_id, message_limit, version)
		 VALUES ({:id}, {:limit}, {:ver})
		 ON CONFLICT(profile_id) DO UPDATE SET message_limit = {:limit}, version = {:ver}`,
	).Bind(dbx.Params{"id": profileID, "limit": limit, "ver": ver}).Execute()
	return err
}

func clampTime(ms int64) int64 {
	now := time.Now().UnixMilli()
	const day = int64(24 * time.Hour / time.Millisecond)
	if ms <= 0 || ms > now+day {
		return now
	}
	return ms
}
