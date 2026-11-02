package zql

import "testing"

type mem struct{ tables map[string][]Row }

func (m mem) Scan(table string) ([]Row, error) { return m.tables[table], nil }

func i(n int) *int { return &n }

func TestEvalLimitAndRelated(t *testing.T) {
	db := mem{tables: map[string][]Row{
		"author": {
			{"id": "ada", "name": "Ada"},
			{"id": "lin", "name": "Lin"},
			{"id": "grace", "name": "Grace"},
		},
		"message": {
			{"id": "m1", "channelID": "general", "authorID": "ada", "body": "a", "createdAt": float64(1)},
			{"id": "m2", "channelID": "general", "authorID": "lin", "body": "b", "createdAt": float64(3)},
			{"id": "m3", "channelID": "general", "authorID": "grace", "body": "c", "createdAt": float64(2)},
			{"id": "m4", "channelID": "design", "authorID": "ada", "body": "d", "createdAt": float64(9)},
		},
	}}
	ast := AST{
		Table: "message",
		Where: &Condition{
			Type:  "simple",
			Op:    "=",
			Left:  &ValuePos{Type: "column", Name: "channelID"},
			Right: &ValuePos{Type: "literal", Value: "general"},
		},
		OrderBy: []OrderPart{{Column: "createdAt", Dir: "desc"}},
		Limit:   i(2),
		Related: []Correlated{{
			Correlation: Correlation{ParentField: []string{"authorID"}, ChildField: []string{"id"}},
			Subquery:    AST{Table: "author", Alias: "author"},
		}},
	}
	hits, err := Eval(ast, db)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, h := range hits {
		id, _ := PK(h.Row)
		got[h.Table+"/"+id] = true
	}
	for _, want := range []string{"message/m2", "message/m3", "author/lin", "author/grace"} {
		if !got[want] {
			t.Fatalf("missing %s in %#v", want, got)
		}
	}
	if got["message/m1"] || got["message/m4"] || got["author/ada"] {
		t.Fatalf("unexpected rows: %#v", got)
	}
}

func TestLikeIsCaseSensitive(t *testing.T) {
	db := mem{tables: map[string][]Row{
		"channel": {{"id": "general", "name": "General"}, {"id": "design", "name": "design"}},
	}}
	ast := AST{
		Table: "channel",
		Where: &Condition{
			Type:  "simple",
			Op:    "LIKE",
			Left:  &ValuePos{Type: "column", Name: "name"},
			Right: &ValuePos{Type: "literal", Value: "G%"},
		},
	}
	hits, err := Eval(ast, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Row["id"] != "general" {
		t.Fatalf("got %#v", hits)
	}
}

func TestExists(t *testing.T) {
	db := mem{tables: map[string][]Row{
		"channel": {{"id": "general", "name": "General"}, {"id": "empty", "name": "Empty"}},
		"message": {{"id": "m1", "channelID": "general", "authorID": "ada", "body": "a", "createdAt": float64(1)}},
	}}
	ast := AST{
		Table: "channel",
		Where: &Condition{
			Type: "correlatedSubquery",
			Op:   "EXISTS",
			Related: &Correlated{
				Correlation: Correlation{ParentField: []string{"id"}, ChildField: []string{"channelID"}},
				Subquery:    AST{Table: "message", Alias: "zsubq_messages"},
			},
		},
	}
	hits, err := Eval(ast, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Row["id"] != "general" {
		t.Fatalf("got %#v", hits)
	}
}

func TestTieBreakIDAsc(t *testing.T) {
	db := mem{tables: map[string][]Row{
		"message": {
			{"id": "b", "createdAt": float64(1)},
			{"id": "a", "createdAt": float64(1)},
		},
	}}
	ast := AST{Table: "message", OrderBy: []OrderPart{{Column: "createdAt", Dir: "desc"}}, Limit: i(1)}
	hits, err := Eval(ast, db)
	if err != nil {
		t.Fatal(err)
	}
	if hits[0].Row["id"] != "a" {
		t.Fatalf("tie break got %v", hits[0].Row["id"])
	}
}

func TestTryPlanEquality(t *testing.T) {
	ast := AST{
		Table: "message",
		Where: &Condition{
			Type:  "simple",
			Op:    "=",
			Left:  &ValuePos{Type: "column", Name: "channelID"},
			Right: &ValuePos{Type: "literal", Value: "general"},
		},
		OrderBy: []OrderPart{{Column: "createdAt", Dir: "desc"}},
		Limit:   i(120),
		Related: []Correlated{{
			Correlation: Correlation{ParentField: []string{"authorID"}, ChildField: []string{"id"}},
			Subquery:    AST{Table: "author"},
		}},
	}
	plan, ok := TryPlan(ast, []string{"id", "channelID", "authorID", "body", "createdAt"})
	if !ok {
		t.Fatal("expected sql plan")
	}
	if plan.SQL == "" || len(plan.Args) != 1 || plan.Args[0] != "general" || len(plan.Related) != 1 {
		t.Fatalf("%#v", plan)
	}
	if _, ok := TryPlan(AST{Table: "channel", Where: &Condition{Type: "or"}}, []string{"id"}); ok {
		t.Fatal("OR should not plan to SQL")
	}
}
