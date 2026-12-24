package main

import "testing"

func TestSplitSQLStatements(t *testing.T) {
	script := `
		CREATE TABLE IF NOT EXISTS logs (
			message TEXT DEFAULT "" NOT NULL,
			data JSON DEFAULT "{}" NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_logs_message on logs (message);
		-- trailing comment with a semicolon;
		CREATE INDEX IF NOT EXISTS idx_created on logs (strftime('%Y-%m-%d %H:00:00', created));
	`
	got := splitSQLStatements(script)
	if len(got) != 3 {
		t.Fatalf("got %d statements: %#v", len(got), got)
	}
}
