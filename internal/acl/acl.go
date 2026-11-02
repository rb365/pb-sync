// Package acl stores per-document membership in a PocketBase collection
// and decides whether a websocket may read or write a Y.Doc.
//
// A document with no row is public. Rows exist for private rooms and for
// rooms that an owner wants to list in the admin UI. Websocket decisions
// are made here, not by the collection API rules. The rules exist so the
// demo can create membership through the ordinary PocketBase REST API.
package acl

import (
	"database/sql"
	"errors"
	"net/http"
	"strings"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"
)

const CollectionName = "documents"

// Access is the result of a websocket authorization check.
type Access struct {
	Allow    bool
	ReadOnly bool
	UserID   string
	Code     int
	Reason   string
}

// Ensure creates the documents collection on first boot.
func Ensure(app core.App) error {
	if _, err := app.FindCollectionByNameOrId(CollectionName); err == nil {
		return nil
	}
	users, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		return err
	}
	col := core.NewBaseCollection(CollectionName)
	col.Fields.Add(
		&core.TextField{
			Name:     "name",
			Required: true,
			Min:      1,
			Max:      512,
			Pattern:  `^[A-Za-z0-9][A-Za-z0-9_./-]{0,511}$`,
		},
		&core.BoolField{Name: "public"},
		&core.RelationField{
			Name:         "owner",
			CollectionId: users.Id,
			MaxSelect:    1,
		},
		&core.RelationField{
			Name:         "writers",
			CollectionId: users.Id,
			MaxSelect:    999,
		},
		&core.RelationField{
			Name:         "readers",
			CollectionId: users.Id,
			MaxSelect:    999,
		},
	)
	member := `public = true || owner = @request.auth.id || writers.id ?= @request.auth.id || readers.id ?= @request.auth.id`
	col.ListRule = types.Pointer(member)
	col.ViewRule = types.Pointer(member)
	col.CreateRule = types.Pointer(`@request.auth.id != "" && owner = @request.auth.id`)
	col.UpdateRule = types.Pointer(`owner = @request.auth.id`)
	col.DeleteRule = types.Pointer(`owner = @request.auth.id`)
	col.Indexes = types.JSONArray[string]{
		"CREATE UNIQUE INDEX idx_documents_name ON " + CollectionName + " (name)",
	}
	return app.Save(col)
}

// Decide authorizes docName for a PocketBase auth token.
//
// An empty or invalid token is anonymous. Anonymous callers may open
// public documents (and documents with no row). A valid token that is not
// a member of a private document is forbidden. forceRead downgrades an
// otherwise writable grant; readers are always read-only.
func Decide(app core.App, docName, token string, forceRead bool) (Access, error) {
	rec, err := app.FindFirstRecordByData(CollectionName, "name", docName)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			userID := softUser(app, token)
			return Access{Allow: true, ReadOnly: forceRead, UserID: userID}, nil
		}
		return Access{}, err
	}

	userID, ok := strictUser(app, token)
	public := rec.GetBool("public")
	if !ok {
		if public {
			return Access{Allow: true, ReadOnly: forceRead}, nil
		}
		return Access{Allow: false, Code: 4401, Reason: "authentication required"}, nil
	}
	if rec.GetString("owner") == userID || containsID(rec.GetStringSlice("writers"), userID) {
		return Access{Allow: true, ReadOnly: forceRead, UserID: userID}, nil
	}
	if containsID(rec.GetStringSlice("readers"), userID) {
		return Access{Allow: true, ReadOnly: true, UserID: userID}, nil
	}
	if public {
		return Access{Allow: true, ReadOnly: forceRead, UserID: userID}, nil
	}
	return Access{Allow: false, Code: 4403, Reason: "forbidden"}, nil
}

func containsID(ids []string, id string) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

func strictUser(app core.App, token string) (string, bool) {
	token = strings.TrimSpace(token)
	if token == "" {
		return "", false
	}
	rec, err := app.FindAuthRecordByToken(token, core.TokenTypeAuth)
	if err != nil || rec == nil {
		return "", false
	}
	return rec.Id, true
}

func softUser(app core.App, token string) string {
	id, ok := strictUser(app, token)
	if !ok {
		return ""
	}
	return id
}

// StatusFor maps an Access denial onto an HTTP status for non-websocket callers.
func StatusFor(a Access) int {
	if a.Code == 4403 {
		return http.StatusForbidden
	}
	return http.StatusUnauthorized
}
