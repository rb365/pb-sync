//go:build turso

package sync

// turso-eval: Turso v0.8.3 (with the user's patch) does not use an index for
// a lookup whose value comes from json_each(?) or from a correlated outer
// column: `t.id IN (SELECT value FROM json_each(?))`, `JOIN t ON t.id = p.value`
// and the correlated `... WHERE via = p.value ORDER BY .. LIMIT n` subquery all
// plan as full scans (EXPLAIN QUERY PLAN in results/qtime-*.txt). One inbox
// subscription's initial read took ~3.5 s instead of ~0.4 ms, and S2/S4 could
// not load 500 clients in 300 s. Under -tags turso the multi-parent reads run
// one bound-parameter query per parent / per id instead, which Turso plans as
// index searches.
const perParentReads = true
