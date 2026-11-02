package electric

import "testing"

func TestCompileWhere(t *testing.T) {
	c, err := CompileWhere(`channel = $1 AND status IN ('open', 'done')`)
	if err != nil {
		t.Fatal(err)
	}
	got := c.SQL("__rec", "p")
	want := `(("__rec"."channel" = {:p1}) AND ("__rec"."status" IN ('open', 'done')))`
	if got != want {
		t.Fatalf("sql:\n got %s\nwant %s", got, want)
	}
	if c.MaxParam != 1 {
		t.Fatalf("max param %d", c.MaxParam)
	}

	c, err = CompileWhere(`"room" IS NOT NULL OR priority > 2`)
	if err != nil {
		t.Fatal(err)
	}
	got = c.SQL("messages", "p")
	if !containsAll(got, `"messages"."room" IS NOT NULL`, `"messages"."priority" > 2`) {
		t.Fatal(got)
	}

	c, err = CompileWhere(`title LIKE $2 AND NOT done = false`)
	if err != nil {
		t.Fatal(err)
	}
	got = c.SQL("__rec", "s")
	if !containsAll(got, `{:s2}`, "LIKE", "NOT", "= 0") {
		t.Fatal(got)
	}

	for _, bad := range []string{
		`title = 'a'; DROP TABLE items`,
		`title = 'a' -- comment`,
		`id = 1 OR 1=1); DELETE FROM items; --`,
		`lower(title) = 'a'`,
		`title = $0`,
		`status IN ()`,
	} {
		// "1=1); DELETE" may fail as unexpected token rather than semicolon
		// depending on tokenization. Either way it must not compile to multi-statement SQL.
		c, err := CompileWhere(bad)
		if err == nil {
			sql := c.SQL("t", "p")
			if containsAny(sql, "DROP", "DELETE", ";", "--") {
				t.Fatalf("compiled dangerous sql for %q: %s", bad, sql)
			}
		}
	}

	if _, err := CompileWhere(`title = 'a'; DROP TABLE items`); err == nil {
		t.Fatal("semicolon should be rejected")
	}
}

func TestParseOrderBy(t *testing.T) {
	items, err := ParseOrderBy(`created DESC, title ASC NULLS LAST`)
	if err != nil {
		t.Fatal(err)
	}
	got := RenderOrderBy(items, "messages")
	want := `"messages"."created" DESC, "messages"."title" ASC NULLS LAST`
	if got != want {
		t.Fatalf("got %s", got)
	}
	if _, err := ParseOrderBy(`created; DROP`); err == nil {
		t.Fatal("expected error")
	}
}

func containsAll(s string, parts ...string) bool {
	for _, p := range parts {
		if !stringsContains(s, p) {
			return false
		}
	}
	return true
}

func containsAny(s string, parts ...string) bool {
	for _, p := range parts {
		if stringsContains(s, p) {
			return true
		}
	}
	return false
}

func stringsContains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && (s == sub || len(s) > 0 && containsLoop(s, sub)))
}

func containsLoop(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
