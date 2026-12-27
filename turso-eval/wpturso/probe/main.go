// Command probe checks the SQLite features the pbsync engine relies on
// against the Turso engine (turso.tech/database/tursogo, upstream prebuilt
// library), in WAL and MVCC journal modes, and against modernc SQLite for
// reference: change-log triggers rendering json_object (with json(CASE ..)),
// json_each, the correlated LIMIT subquery with CROSS JOIN from
// sync/query.go, a view like inbox_last, AUTOINCREMENT without gaps after a
// rollback, and a read transaction keeping a stable snapshot while another
// connection commits.
//
//	probe -dir /path
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
	_ "turso.tech/database/tursogo"
)

var dir = flag.String("dir", "", "scratch directory")

const ddl = `CREATE TABLE messages (id TEXT PRIMARY KEY NOT NULL, conversation TEXT NOT NULL DEFAULT '', author TEXT NOT NULL DEFAULT '', text TEXT NOT NULL DEFAULT '', internal BOOLEAN NOT NULL DEFAULT FALSE, created TEXT NOT NULL DEFAULT '');
CREATE INDEX idx_messages_conversation_created ON messages (conversation, created, id);
CREATE TABLE _changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, tbl TEXT NOT NULL, rid TEXT NOT NULL, old TEXT, new TEXT);
CREATE TRIGGER "_pbsync_messages_ins" AFTER INSERT ON "messages" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', NEW.id, NULL, json_object('id', NEW."id", 'author', NEW."author", 'conversation', NEW."conversation", 'created', NEW."created", 'internal', json(CASE WHEN NEW."internal" THEN 'true' ELSE 'false' END), 'text', NEW."text")); END;
CREATE TRIGGER "_pbsync_messages_upd" AFTER UPDATE ON "messages" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', NEW.id, json_object('id', OLD."id", 'text', OLD."text"), json_object('id', NEW."id", 'text', NEW."text")); END;
CREATE TRIGGER "_pbsync_messages_del" AFTER DELETE ON "messages" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', OLD.id, json_object('id', OLD."id", 'text', OLD."text"), NULL); END;
CREATE VIEW inbox_last AS SELECT m.conversation AS id, m.text AS text FROM messages m WHERE m.id = (SELECT m2.id FROM messages m2 WHERE m2.conversation = m.conversation ORDER BY m2.created DESC, m2.id DESC LIMIT 1)`

func main() {
	flag.Parse()
	for _, eng := range []struct{ name, driver, mode string }{
		{"sqlite(modernc)", "sqlite", "wal"}, {"turso", "turso", "wal"}, {"turso", "turso", "mvcc"},
	} {
		fmt.Printf("== %s journal_mode=%s\n", eng.name, eng.mode)
		probe(eng.driver, eng.mode)
		if eng.driver == "turso" {
			fmt.Println("   provenance:", provenance())
		}
	}
}

func probe(driver, mode string) {
	ctx := context.Background()
	path := filepath.Join(*dir, fmt.Sprintf("probe-%s-%s.db", driver, mode))
	matches, _ := filepath.Glob(path + "*")
	for _, m := range matches {
		os.Remove(m)
	}
	db, err := sql.Open(driver, path)
	if err != nil {
		fmt.Println("  open:", err)
		return
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	a, _ := db.Conn(ctx)
	b, _ := db.Conn(ctx)
	defer a.Close()
	defer b.Close()
	check := func(what string, err error) bool {
		if err != nil {
			fmt.Printf("  FAIL %-34s %v\n", what, err)
			return false
		}
		fmt.Printf("  ok   %s\n", what)
		return true
	}
	var jm string
	check("journal_mode="+mode, a.QueryRowContext(ctx, "PRAGMA journal_mode = "+mode).Scan(&jm))
	for _, q := range strings.Split(ddl, ";\n") {
		if _, err := a.ExecContext(ctx, q); err != nil {
			check("DDL "+q[:min(40, len(q))], err)
		}
	}
	ins := func(c *sql.Conn, id, conv, created string) error {
		_, err := c.ExecContext(ctx, "INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, 'u1', ?, ?, ?)",
			id, conv, "hello "+id, false, created)
		return err
	}
	for i := 1; i <= 6; i++ {
		ins(a, fmt.Sprintf("m%d", i), fmt.Sprintf("c%d", i%2+1), fmt.Sprintf("2026-01-01 00:00:0%d.000Z", i))
	}
	a.ExecContext(ctx, "UPDATE messages SET text = 'edited' WHERE id = 'm1'")
	a.ExecContext(ctx, "DELETE FROM messages WHERE id = 'm2'")
	var n int
	var newRow string
	err = a.QueryRowContext(ctx, "SELECT count(*) FROM _changes").Scan(&n)
	if err == nil && n != 8 {
		err = fmt.Errorf("%d log rows, want 8", n)
	}
	check("triggers ins/upd/del -> _changes", err)
	err = a.QueryRowContext(ctx, "SELECT new FROM _changes WHERE seq = 1").Scan(&newRow)
	want := `{"id":"m1","author":"u1","conversation":"c2","created":"2026-01-01 00:00:01.000Z","internal":false,"text":"hello m1"}`
	if err == nil && newRow != want {
		err = fmt.Errorf("got %s", newRow)
	}
	check("json_object + json(CASE) in trigger", err)
	err = a.QueryRowContext(ctx, "SELECT count(*) FROM messages WHERE id IN (SELECT value FROM json_each(?))", `["m1","m3","zz"]`).Scan(&n)
	if err == nil && n != 2 {
		err = fmt.Errorf("count %d, want 2", n)
	}
	check("json_each in IN (...)", err)
	rows, err := a.QueryContext(ctx, `SELECT t.id AS id, t.conversation AS par FROM json_each(?) p CROSS JOIN messages t
		WHERE t.id IN (SELECT t.id FROM messages t WHERE t.conversation = p.value ORDER BY t.created DESC, t.id DESC LIMIT 2)`, `["c1","c2"]`)
	var got []string
	if err == nil {
		for rows.Next() {
			var id, par string
			rows.Scan(&id, &par)
			got = append(got, par+":"+id)
		}
		err = rows.Err()
		rows.Close()
	}
	if err == nil && strings.Join(sorted(got), ",") != "c1:m4,c1:m6,c2:m3,c2:m5" {
		err = fmt.Errorf("got %v", got)
	}
	check("correlated LIMIT subquery, CROSS JOIN json_each", err)
	err = a.QueryRowContext(ctx, "SELECT count(*) FROM inbox_last").Scan(&n)
	if err == nil && n != 2 {
		err = fmt.Errorf("%d rows, want 2", n)
	}
	check("view with correlated subquery", err)
	// AUTOINCREMENT: a rolled-back insert must not leave a gap
	a.ExecContext(ctx, "BEGIN")
	ins(a, "rb", "c1", "2026-01-02 00:00:00.000Z")
	a.ExecContext(ctx, "ROLLBACK")
	ins(a, "m7", "c1", "2026-01-03 00:00:00.000Z")
	var gaps int
	err = a.QueryRowContext(ctx, "SELECT max(seq) - min(seq) + 1 - count(*) FROM _changes").Scan(&gaps)
	if err == nil && gaps != 0 {
		err = fmt.Errorf("%d gaps", gaps)
	}
	check("AUTOINCREMENT, no gap after rollback", err)
	// snapshot: a read transaction on a keeps its view while b commits
	var before, after int
	if _, err = a.ExecContext(ctx, "BEGIN"); err == nil {
		err = a.QueryRowContext(ctx, "SELECT count(*) FROM _changes").Scan(&before)
	}
	if err == nil {
		err = ins(b, "m8", "c2", "2026-01-04 00:00:00.000Z")
	}
	if err == nil {
		err = a.QueryRowContext(ctx, "SELECT count(*) FROM _changes").Scan(&after)
	}
	a.ExecContext(ctx, "ROLLBACK")
	if err == nil && after != before {
		err = fmt.Errorf("count changed inside the read transaction: %d -> %d", before, after)
	}
	check("read transaction keeps a stable snapshot", err)
	_, err = a.ExecContext(ctx, "SAVEPOINT s1")
	if err == nil {
		_, err = a.ExecContext(ctx, "RELEASE s1")
	}
	check("SAVEPOINT / RELEASE", err)
}

func sorted(s []string) []string {
	for i := range s {
		for j := i + 1; j < len(s); j++ {
			if s[j] < s[i] {
				s[i], s[j] = s[j], s[i]
			}
		}
	}
	return s
}
