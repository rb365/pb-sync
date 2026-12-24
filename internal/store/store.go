package store

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/vassili/instant-pb/internal/id"
)

// Store is the triples database for one PocketBase process.
// Methods are safe for concurrent use. A process-wide mutex keeps a query
// from observing a half-applied transaction.
type Store struct {
	db *sql.DB
	mu sync.Mutex
}

// Open creates or opens the SQLite file at path.
//
// Pragmas: journal_mode=WAL, synchronous=NORMAL, busy_timeout=5000,
// foreign_keys=ON. The connection pool is one connection plus the mutex, so
// writers do not interleave statements. synchronous is not turned off.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	db, err := sql.Open(sqliteDriver, sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s := &Store{db: db}
	if err := s.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) init() error {
	if _, err := s.db.Exec(schemaSQL); err != nil {
		return err
	}
	var mode string
	if err := s.db.QueryRow(`PRAGMA journal_mode=WAL`).Scan(&mode); err != nil {
		return err
	}
	if _, err := s.db.Exec(`PRAGMA synchronous=NORMAL`); err != nil {
		return err
	}
	if _, err := s.db.Exec(`PRAGMA busy_timeout=5000`); err != nil {
		return err
	}
	if _, err := s.db.Exec(`PRAGMA foreign_keys=ON`); err != nil {
		return err
	}
	return s.checkPragmas(mode)
}

func (s *Store) checkPragmas(journalMode string) error {
	if !strings.EqualFold(journalMode, "wal") {
		return errf("validation-failed", "journal_mode=%s, want wal", journalMode)
	}
	var synchronous, busyTimeout, foreignKeys int
	if err := s.db.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil {
		return err
	}
	if err := s.db.QueryRow(`PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		return err
	}
	if err := s.db.QueryRow(`PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		return err
	}
	if synchronous != 1 {
		return errf("validation-failed", "synchronous=%d, want 1 (NORMAL)", synchronous)
	}
	if busyTimeout != 5000 {
		return errf("validation-failed", "busy_timeout=%d, want 5000", busyTimeout)
	}
	if foreignKeys != 1 {
		return errf("validation-failed", "foreign_keys=%d, want 1", foreignKeys)
	}
	return nil
}

// Close releases the database.
func (s *Store) Close() error {
	return s.db.Close()
}

// Ping checks that SQLite answers. The health endpoint uses this so cold
// start includes opening this database, not only PocketBase's own file.
func (s *Store) Ping() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var one int
	return s.db.QueryRow(`SELECT 1`).Scan(&one)
}

// EnsureApp inserts the app row if it is missing. Any UUID is provisioned;
// there is no dashboard step.
func (s *Store) EnsureApp(appID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ensureApp(appID)
}

func (s *Store) ensureApp(appID string) error {
	if appID == "" || !id.Valid(appID) {
		return errf("validation-failed", "app id must be a UUID")
	}
	_, err := s.db.Exec(
		`INSERT INTO apps (id, title, created_at) VALUES (?, '', ?) ON CONFLICT(id) DO NOTHING`,
		appID, nowMS(),
	)
	return err
}

// ClientAttrs returns the attr list init-ok and refresh-ok send. The slice is
// empty, never nil, because the client reduces it.
func (s *Store) ClientAttrs(appID string) ([]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx, err := loadAttrs(s.db, appID)
	if err != nil {
		return nil, err
	}
	return idx.clientJSON(), nil
}

func (idx *attrIndex) clientJSON() []any {
	out := make([]any, 0, len(idx.list))
	for _, a := range idx.list {
		out = append(out, a.ClientJSON())
	}
	return out
}

// HasEntity reports whether any triple for the entity exists.
func (s *Store) HasEntity(appID, entityID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var one int
	err := s.db.QueryRow(
		`SELECT 1 FROM triples WHERE app_id=? AND entity_id=? LIMIT 1`,
		appID, entityID,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// User is a guest (or later, a PocketBase-mapped user). Guest rows are not
// materialized as $users triples.
type User struct {
	ID           string
	AppID        string
	RefreshToken string
	Email        string
	Type         string
	CreatedAt    int64
}

// ClientJSON matches the user object the Instant auth HTTP routes return.
func (u User) ClientJSON() map[string]any {
	var email any
	if u.Email != "" {
		email = u.Email
	}
	return map[string]any{
		"id":            u.ID,
		"email":         email,
		"type":          u.Type,
		"isGuest":       u.Type == "guest",
		"refresh_token": u.RefreshToken,
	}
}

// CreateGuest inserts a guest user and returns a refresh token.
func (s *Store) CreateGuest(appID, email string) (User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureApp(appID); err != nil {
		return User{}, err
	}
	u := User{
		ID:           id.New(),
		AppID:        appID,
		RefreshToken: id.New(),
		Email:        email,
		Type:         "guest",
		CreatedAt:    nowMS(),
	}
	_, err := s.db.Exec(
		`INSERT INTO app_users (id, app_id, refresh_token, email, type, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		u.ID, u.AppID, u.RefreshToken, nullString(u.Email), u.Type, u.CreatedAt,
	)
	if err != nil {
		return User{}, err
	}
	return u, nil
}

// UserByToken loads the user for a refresh token in an app.
func (s *Store) UserByToken(appID, token string) (User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var u User
	var email sql.NullString
	err := s.db.QueryRow(
		`SELECT id, app_id, refresh_token, email, type, created_at FROM app_users WHERE app_id=? AND refresh_token=?`,
		appID, token,
	).Scan(&u.ID, &u.AppID, &u.RefreshToken, &email, &u.Type, &u.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, errf("record-not-found", "refresh token not found")
	}
	if err != nil {
		return User{}, err
	}
	u.Email = email.String
	return u, nil
}

// DeleteToken removes a refresh token. Missing tokens are not an error.
func (s *Store) DeleteToken(appID, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM app_users WHERE app_id=? AND refresh_token=?`, appID, token)
	return err
}

func nowMS() int64 { return time.Now().UnixMilli() }

func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

type rowQuery interface {
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
	Exec(query string, args ...any) (sql.Result, error)
}

func loadAttrs(q rowQuery, appID string) (*attrIndex, error) {
	rows, err := q.Query(`
		SELECT id, app_id, value_type, cardinality, is_unique, is_indexed, is_required,
		       forward_ident, etype, label, reverse_ident, reverse_etype, reverse_label,
		       checked_data_type, on_delete, on_delete_reverse, catalog, created_at
		FROM attrs WHERE app_id=? ORDER BY created_at, id`, appID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Attr
	for rows.Next() {
		var a Attr
		var fwdIdent string
		var revIdent, revEtype, revLabel, checked, onDel, onDelRev sql.NullString
		var uniq, indexed, required int
		if err := rows.Scan(
			&a.ID, &a.AppID, &a.ValueType, &a.Cardinality, &uniq, &indexed, &required,
			&fwdIdent, &a.FwdIdent[1], &a.FwdIdent[2], &revIdent, &revEtype, &revLabel,
			&checked, &onDel, &onDelRev, &a.Catalog, &a.CreatedAt,
		); err != nil {
			return nil, err
		}
		a.Unique = uniq != 0
		a.Indexed = indexed != 0
		a.Required = required != 0
		var ident []string
		if err := unmarshalJSON([]byte(fwdIdent), &ident); err != nil || len(ident) != 3 {
			return nil, errf("validation-failed", "attr %s has a bad forward-identity", a.ID)
		}
		a.FwdIdent = [3]string{ident[0], ident[1], ident[2]}
		if revIdent.Valid && revIdent.String != "" {
			var rev []string
			if err := unmarshalJSON([]byte(revIdent.String), &rev); err != nil || len(rev) != 3 {
				return nil, errf("validation-failed", "attr %s has a bad reverse-identity", a.ID)
			}
			a.RevIdent = &[3]string{rev[0], rev[1], rev[2]}
		}
		a.CheckedDataType = checked.String
		a.OnDelete = onDel.String
		a.OnDeleteReverse = onDelRev.String
		list = append(list, a)
	}
	return newAttrIndex(list), rows.Err()
}

func maxTx(q rowQuery, appID string) (int64, error) {
	var id sql.NullInt64
	err := q.QueryRow(`SELECT MAX(id) FROM tx_log WHERE app_id=?`, appID).Scan(&id)
	if err != nil {
		return 0, err
	}
	return id.Int64, nil
}
