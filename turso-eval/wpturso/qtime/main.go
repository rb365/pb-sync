// Command qtime times the read queries of one inbox subscription (as built by
// pbsync's sync/query.go) on a copy of a benchmark database, with Turso (patched
// driver/library) or modernc SQLite, and prints EXPLAIN QUERY PLAN for each.
//
//	qtime -driver turso -db /path/data.db -n 20
package main

import (
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	_ "modernc.org/sqlite"
	_ "turso.tech/database/tursogo"
)

func main() {
	driver := flag.String("driver", "turso", "turso|sqlite")
	path := flag.String("db", "", "database file")
	n := flag.Int("n", 20, "subscriptions (distinct workspaces) to time")
	flag.Parse()
	db, err := sql.Open(*driver, *path)
	if err != nil {
		panic(err)
	}
	db.SetMaxOpenConns(1)
	var ws []string
	rows, err := db.Query("SELECT DISTINCT workspace FROM conversations ORDER BY workspace LIMIT ?", *n)
	if err != nil {
		panic(err)
	}
	for rows.Next() {
		var w string
		rows.Scan(&w)
		ws = append(ws, w)
	}
	rows.Close()
	if *driver == "turso" {
		fmt.Fprintln(os.Stderr, "provenance:", provenance())
	}
	if qp := os.Getenv("QPLAN"); qp != "" {
		for _, q := range strings.Split(qp, ";;") {
			fmt.Println("PLAN", q)
			var qa []any
			for i := 0; i < strings.Count(q, "?"); i++ {
				qa = append(qa, os.Getenv("QARG"))
			}
			t0 := time.Now()
			for i := 0; i < 1000; i++ {
				rr, err := db.Query(q, qa...)
				if err != nil {
					break
				}
				for rr.Next() {
				}
				rr.Close()
			}
			fmt.Printf("   %.1f us/exec\n", float64(time.Since(t0).Microseconds())/1000)
			r, err := db.Query("EXPLAIN QUERY PLAN "+q, qa...)
			if err != nil {
				fmt.Println("   error:", err)
				continue
			}
			cols, _ := r.Columns()
			vals := make([]any, len(cols))
			ptr := make([]any, len(cols))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			for r.Next() {
				r.Scan(ptr...)
				fmt.Println("   ", vals)
			}
			r.Close()
		}
		return
	}
	root := "SELECT t.id, '', json_object('id', t.id, 'subject', t.subject, 'status', t.status, 'customer', t.customer, 'updated', t.updated) FROM conversations t WHERE t.workspace = ? AND t.status = ? ORDER BY t.id"
	many := "SELECT t.id AS id, t.conversation AS par, json_object('id', t.id, 'text', t.text, 'author', t.author, 'internal', t.internal, 'created', t.created) AS obj FROM json_each(?) p CROSS JOIN messages t WHERE t.id IN (SELECT t.id FROM messages t WHERE t.conversation = p.value AND 1 ORDER BY t.created DESC, t.id DESC LIMIT 1)"
	one := "SELECT t.id, '', json_object('id', t.id, 'name', t.name) FROM users t WHERE t.id IN (SELECT value FROM json_each(?)) AND 1"
	if os.Getenv("QALT") != "" {
		many = "SELECT t.id AS id, t.conversation AS par, json_object('id', t.id, 'text', t.text, 'author', t.author, 'internal', t.internal, 'created', t.created) AS obj FROM json_each(?) p JOIN messages t ON t.id = (SELECT t2.id FROM messages t2 WHERE t2.conversation = p.value AND 1 ORDER BY t2.created DESC, t2.id DESC LIMIT 1)"
		one = "SELECT t.id, '', json_object('id', t.id, 'name', t.name) FROM json_each(?) p JOIN users t ON t.id = p.value WHERE 1"
	}
	for _, q := range []string{root, many, one} {
		fmt.Println("PLAN", q[:60]+"...")
		r, err := db.Query("EXPLAIN QUERY PLAN "+q, "x", "open")
		if err != nil {
			r, err = db.Query("EXPLAIN QUERY PLAN "+q, "[]")
		}
		if err == nil {
			cols, _ := r.Columns()
			vals := make([]any, len(cols))
			ptr := make([]any, len(cols))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			for r.Next() {
				r.Scan(ptr...)
				fmt.Println("   ", vals)
			}
			r.Close()
		} else {
			fmt.Println("   explain error:", err)
		}
	}
	var tRoot, tMany, tOne time.Duration
	for _, w := range ws {
		t0 := time.Now()
		var convs []string
		r, err := db.Query(root, w, "open")
		if err != nil {
			panic(err)
		}
		for r.Next() {
			var id, p, o string
			r.Scan(&id, &p, &o)
			convs = append(convs, id)
		}
		r.Close()
		t1 := time.Now()
		b, _ := json.Marshal(convs)
		var authors []string
		if os.Getenv("QALT") == "2" {
			for _, c := range convs {
				var id, p, o string
				if err := db.QueryRow("SELECT t.id, t.conversation, json_object('id', t.id, 'text', t.text, 'author', t.author, 'internal', t.internal, 'created', t.created) FROM messages t WHERE t.conversation = ? AND 1 ORDER BY t.created DESC, t.id DESC LIMIT 1", c).Scan(&id, &p, &o); err == nil {
					var m map[string]any
					json.Unmarshal([]byte(o), &m)
					if a, ok := m["author"].(string); ok {
						authors = append(authors, a)
					}
				}
			}
			t2 := time.Now()
			for _, a := range authors {
				var id, p, o string
				db.QueryRow("SELECT t.id, '', json_object('id', t.id, 'name', t.name) FROM users t WHERE t.id = ? AND 1", a).Scan(&id, &p, &o)
			}
			t3 := time.Now()
			tRoot += t1.Sub(t0)
			tMany += t2.Sub(t1)
			tOne += t3.Sub(t2)
			continue
		}
		r, err = db.Query(many, string(b))
		if err != nil {
			panic(err)
		}
		for r.Next() {
			var id, p, o string
			r.Scan(&id, &p, &o)
			var m map[string]any
			json.Unmarshal([]byte(o), &m)
			if a, ok := m["author"].(string); ok {
				authors = append(authors, a)
			}
		}
		r.Close()
		t2 := time.Now()
		b, _ = json.Marshal(authors)
		r, err = db.Query(one, string(b))
		if err != nil {
			panic(err)
		}
		for r.Next() {
		}
		r.Close()
		t3 := time.Now()
		tRoot += t1.Sub(t0)
		tMany += t2.Sub(t1)
		tOne += t3.Sub(t2)
		_ = strings.TrimSpace
	}
	k := time.Duration(len(ws))
	fmt.Printf("%s: %d subscriptions | root %v  many(window LIMIT 1) %v  one %v  per subscription\n", *driver, len(ws), tRoot/k, tMany/k, tOne/k)
}
