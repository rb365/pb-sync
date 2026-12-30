# WIP: a thinner write path for the Go server (branch wip-thin-go)

Notes for whoever continues. Machine of 30 December (4 vCPU Xeon 2.10 GHz); compare only within it.

## State

Everything asked for is written, tested and measured. Flags: `server/README.md`. Open: nothing that blocks
integration; ideas at the end.

## Surprises

- The `--db-*` flags never did anything: PocketBase opens the database before cobra parses the flags.
  Fixed in `main.go` by parsing them first. (Checked on the Go driver with a broken `--db-sync`: the old
  build runs, the new one refuses it. The C driver still takes only `--db-stmts`.)
- mattn/go-sqlite3 v1.14.53 has a statement cache (`_stmt_cache_size` in the DSN), off by default. It
  also prepares PocketBase's own statements.
- `sql.Rows.Scan` cannot store NULL in a `*driver.Value`.

## First profile (1 run each, 20,000-write burst, 500 workspaces, C driver, unchanged server)

| µs per call | default | group commit 32 + prepare |
|---|---|---|
| in the transaction (checks, method, bookkeeping) | 424 | 213 |
| commit | 144 | 52 |
| after-commit hooks | 6 | 4 |
| loop, whole | 137 | 48 |
| writes/s | 1,511 | 3,489 |

First run of all steps together (1 run each, same cell): 4,094 writes/s and 8.1 s CPU without group
commit (`--direct --thin --checkpoint-thread`), 9,033 writes/s and 3.7 s CPU with
`--group-commit 32 --queue-calls 16` added.

Small machine items (written, not yet measured): frames refer to one copy of a large list's rows
(`frame.encode`, `message` in `sync/conn.go`); `AuthAlert` off for new databases (`schema.go`), so a
login writes nothing. Causes: see origin/wip-scenarios:WIP-scenarios.md, 1 and 3.

The benchmark matrix measures the build of commit 05bbabd plus `--direct` on by default.
Resume it with: `WORK=<scratch> LOCK=<machine.lock> REPS=... CELLS=... SYSTEMS=... bench/thin_run_matrix.sh`.

## Time per write, burst of 20,000 (1 run each with --timing, C driver, µs per call)

| | Go before | Go before, gc 32 + prepare | Go all steps | Go all steps, gc 32 | Bun | Bun gc 32 | Bun gc 32 + checkpoint thread |
|---|---|---|---|---|---|---|---|
| method | in "bookkeeping" | | 67 | 38 | 50 | 38 | 35 |
| call bookkeeping | 424 (with method) | 213 (with method) | 36 | 19 | 12 | 11 | 11 |
| commit | 144 | 52 | 68 | 24 | 131 | 64 | 18 |
| log read | 69 | 12 | 38 | 10 | 7 | 6 | 6 |
| apply | 63 | 34 | 28 | 19 | 23 | 19 | 17 |
| requests | <1 | <1 | <1 | <1 | 20 | 18 | 19 |
| send | 4 | 2 | 5 | 4 | 21 | 18 | 16 |
| writes/s | 1,511 | 3,489 | 4,094 | 9,033 | 3,878 | 6,162 | 8,430 |

(Go's loop runs beside its writer; everything in Bun is one thread. Go writes to sockets on a goroutine
per connection, which "send" does not contain.)

## Working on the shared machine

One sequential driver, at most two of our processes on the lock; a hold is one block (one cell, one
round, all systems) and stays under 10 minutes.

## Tests so far

All pass (96 tests on the C driver, 94 on the Go driver, both with package sync), on: default flags; group commit 16 +
prepare; and everything on. On the C driver also each of direct, thin, checkpoint thread and queued calls.
The 43 client tests pass with default flags and with everything on.

Breaks, each caught by the test named: no rollback to the savepoint (BatchSavepoints); hooks of a failed
call left in PocketBase's list (BatchSavepoints); broken transaction not run again (BatchBrokenTransaction);
savepoints off (BatchSavepoints); insert without a required field (ThinChecks); update blanks a
required field (ThinChecks, test added); no relation check (ThinChecks); tables kept across a schema change
(ThinSchemaChange) and after its rollback (ThinSchemaChange, test added); autodate not touched
(ThinReadWrite); slot not given back, newest first (QueueCalls); no checkpoints, log never written from the
start again (Checkpoints); no duplicate check (ExactlyOnce); context used after the method (ThinReadWrite).

## Steps added up (burst without group commit, 3 rounds, median)

`python3 results-thin/table.py steps`: before 1,326 writes/s and 23.1 s CPU; prepared and direct 1,952
and 14.6; + thin 3,202 and 8.5; + checkpoint thread 3,916 and 8.4; + `--loop-delay 1ms` 6,588 and 5.4;
Bun with checkpoint thread 6,996 and 3.5.

## Loop pacing (all steps on, 2 rounds, median)

| | shared-s4 writes/s, CPU s | iso-s4 | iso-s4-gc | iso-s1-gc p50, p95 ms |
|---|---|---|---|---|
| none | 761, 4.5 | 3,434, 9.7 | 7,919, 4.1 | 0.67, 1.07 |
| --loop-delay 1ms | 820, 4.2 | 5,915, 6.0 | 7,696, 4.2 | 1.73, 2.38 |
| --send-wait 4ms | 894, 3.8 | 3,880, 8.9 | 8,564, 4.0 | 0.69, 1.08 |

A shared list is where Bun stays ahead (1,574): per frame both cost 7-8 µs, but Bun's single thread
puts more writes in each frame (152,834 frames for 2,000 writes; Go about 600,000, estimated from its iterations per second).

## Small machine, one CPU (3 rounds, the event 3 times in each: 9 events, median and range)

| | before | after |
|---|---|---|
| 50 users open one 3.4 MB list, no limit: peak MB | 482 (403-568) | 101 (86-120) |
| the same at 512 MB: peak MB; deaths | 462 (412-510); 1 | 104 (83-138); 0 |
| longest delivery delay of the canary meanwhile, ms (512 MB) | 399 (217-2,456) | 61 (22-131) |
| login during a method of 1 s, ms | 1,009 (1,004-1,018) | 22 (12-64) |

`pbsyncbench real -kind go -exp slow -users 50 -cpus 0 -mem 512 -times 3 -events bigloads` (or `burn:1000`),
a `-work` folder per binary: the login setting is only made in a new database.

## Ideas not done

- 10,000 connections cost Go 536-564 MB and Bun 243 MB idle: goroutines and buffers per connection, not the write path.
- Shared lists: fewer, fuller frames (see Loop pacing).

## Final comparison (3 rounds, median and range; each round starts with another system)

Systems: head of `bench/thin_run_matrix.sh`. go = commit 8675266.

#### big-s1

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 |  | 1.41 (1.41–1.49) | 1.88 (1.85–1.97) | 6.11 (6.05–6.48) | 2,037 (2,017–2,160) | 0.41 (0.40–0.43) | 4.40 (4.08–5.29) | 536 (534–537) | 563 (562–572) |
| go-all | 3 |  | 0.84 (0.84–0.86) | 1.21 (1.18–1.23) | 3.59 (3.52–3.61) | 1,197 (1,173–1,203) | 0.24 (0.23–0.24) | 3.26 (3.18–3.29) | 564 (563–571) | 569 (566–577) |
| bun | 3 |  | 0.73 (0.72–0.75) | 1.06 (1.03–1.30) | 2.16 (2.08–2.19) | 720 (693–730) | 0.14 (0.14–0.15) | 2.11 (2.09–2.26) | 243 (238–247) | 287 (267–300) |
| bun-cp | 3 |  | 0.75 (0.73–0.76) | 1.03 (0.99–1.05) | 2.27 (2.24–2.27) | 757 (747–757) | 0.15 (0.15–0.15) | 2.33 (2.20–2.35) | 250 (245–254) | 295 (278–300) |

#### iso-s1-gc

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 |  | 1.17 (1.14–1.23) | 6.59 (5.81–7.79) | 17.4 (17.2–18.3) | 1,448 (1,433–1,526) | 1.16 (1.15–1.22) | 1.47 (1.43–1.52) | 120 (117–121) | 141 (138–143) |
| go-all | 3 |  | 0.64 (0.60–0.67) | 0.93 (0.93–0.99) | 9.3 (8.9–10.1) | 776 (743–838) | 0.62 (0.59–0.67) | 1.11 (1.04–1.24) | 119 (117–119) | 139 (137–141) |
| bun | 3 |  | 0.57 (0.55–0.59) | 3.87 (3.35–4.60) | 5.44 (5.06–5.61) | 453 (422–468) | 0.36 (0.34–0.37) | 0.97 (0.79–1.02) | 140 (140–140) | 171 (171–173) |
| bun-cp | 3 |  | 0.56 (0.52–0.57) | 0.83 (0.76–0.83) | 5.66 (5.21–5.84) | 472 (434–487) | 0.38 (0.35–0.39) | 0.95 (0.86–0.98) | 144 (144–147) | 170 (170–172) |

#### iso-s4-gc

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 | 2,883 (2,338–2,981) |  |  | 10.7 (10.2–13.5) | 534 (510–673) | 1.54 (1.52–1.57) | 1.41 (1.30–1.81) | 120 (117–121) | 151 (151–153) |
| go-pb | 3 | 3,317 (2,394–3,358) |  |  | 9.0 (9.0–12.6) | 450 (449–630) | 1.51 (1.49–1.51) | 1.15 (1.00–1.42) | 121 (119–121) | 150 (149–155) |
| go-stmts | 3 | 3,875 (2,956–4,040) |  |  | 8.1 (7.7–10.6) | 406 (384–528) | 1.56 (1.55–1.57) | 1.01 (1.00–1.37) | 122 (120–123) | 151 (151–151) |
| go-direct | 3 | 3,423 (2,712–3,449) |  |  | 8.5 (8.4–10.8) | 426 (422–539) | 1.46 (1.46–1.46) | 1.17 (1.14–1.37) | 117 (117–120) | 154 (151–155) |
| go-thin | 3 | 5,263 (4,350–5,593) |  |  | 5.59 (5.30–6.94) | 280 (265–347) | 1.48 (1.47–1.51) | 1.14 (1.05–1.36) | 121 (119–122) | 152 (147–153) |
| go-cp | 3 | 3,947 (2,778–3,961) |  |  | 8.7 (8.6–12.3) | 433 (428–617) | 1.71 (1.69–1.72) | 1.00 (0.98–1.43) | 121 (120–123) | 156 (153–157) |
| go-queue | 3 | 3,084 (2,345–3,180) |  |  | 9.8 (9.3–12.8) | 490 (466–642) | 1.51 (1.48–1.51) | 1.19 (0.95–1.43) | 118 (118–121) | 153 (151–156) |
| go-all | 3 | 9,579 (7,831–10,062) |  |  | 3.48 (3.26–4.36) | 174 (163–218) | 1.67 (1.64–1.71) | 1.10 (1.00–1.32) | 119 (118–120) | 148 (146–151) |
| bun | 3 | 6,727 (4,683–6,938) |  |  | 2.83 (2.78–4.08) | 142 (139–204) | 0.96 (0.94–0.98) | 0.90 (0.72–1.12) | 139 (138–140) | 215 (202–216) |
| bun-cp | 3 | 9,581 (6,409–9,802) |  |  | 2.62 (2.61–3.90) | 131 (130–195) | 1.25 (1.25–1.28) | 0.84 (0.70–1.03) | 145 (143–145) | 207 (204–218) |

#### iso-s4

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 | 1,199 (1,139–1,380) |  |  | 25.6 (22.4–27.6) | 1,279 (1,121–1,382) | 1.55 (1.53–1.57) | 1.58 (1.42–1.69) | 120 (117–120) | 148 (147–150) |
| go-pb | 3 | 1,307 (1,243–1,378) |  |  | 22.5 (21.1–23.5) | 1,124 (1,056–1,176) | 1.46 (1.46–1.47) | 1.31 (1.19–1.38) | 119 (116–120) | 154 (151–155) |
| go-stmts | 3 | 1,508 (1,487–1,630) |  |  | 19.9 (18.4–20.1) | 997 (918–1,005) | 1.50 (1.50–1.50) | 1.23 (1.22–1.26) | 122 (120–123) | 153 (153–163) |
| go-direct | 3 | 1,408 (1,326–1,436) |  |  | 20.4 (20.2–21.8) | 1,019 (1,010–1,091) | 1.45 (1.43–1.45) | 1.25 (1.24–1.36) | 119 (118–121) | 153 (152–155) |
| go-thin | 3 | 1,470 (1,454–1,483) |  |  | 20.1 (19.6–20.2) | 1,004 (979–1,011) | 1.47 (1.45–1.48) | 1.33 (1.26–1.43) | 119 (117–120) | 151 (151–154) |
| go-cp | 3 | 1,329 (1,257–1,341) |  |  | 24.2 (24.1–25.8) | 1,210 (1,207–1,292) | 1.62 (1.61–1.62) | 1.33 (1.33–1.36) | 120 (118–120) | 156 (152–156) |
| go-all | 3 | 3,238 (3,135–3,268) |  |  | 10.4 (10.3–10.8) | 520 (516–538) | 1.69 (1.68–1.69) | 1.32 (1.27–1.36) | 121 (120–122) | 147 (146–148) |
| bun | 3 | 3,688 (3,662–4,028) |  |  | 4.53 (4.49–4.74) | 226 (224–237) | 0.87 (0.83–0.91) | 1.10 (1.02–1.14) | 139 (138–140) | 194 (188–196) |
| bun-cp | 3 | 5,593 (5,388–5,905) |  |  | 4.38 (4.13–4.49) | 219 (206–224) | 1.22 (1.21–1.22) | 1.03 (1.01–1.03) | 145 (145–146) | 203 (198–220) |

#### shared-s4

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 | 489 (477–610) |  |  | 7.71 (6.42–7.76) | 3,855 (3,210–3,880) | 1.88 (1.85–1.96) | 1.50 (1.34–1.53) | 60.4 (60.2–60.9) | 81.9 (80.5–81.9) |
| go-all | 3 | 674 (619–742) |  |  | 5.35 (4.88–5.90) | 2,675 (2,440–2,950) | 1.81 (1.80–1.83) | 1.28 (0.98–1.32) | 60.9 (60.8–62.3) | 80.9 (80.2–83.9) |
| bun | 3 | 1,408 (1,163–1,575) |  |  | 1.26 (1.14–1.51) | 630 (570–755) | 0.89 (0.88–0.89) | 1.07 (0.99–1.31) | 69.4 (69.4–69.6) | 88.0 (87.7–88.7) |
| bun-cp | 3 | 1,574 (1,348–1,649) |  |  | 1.22 (1.15–1.39) | 610 (575–695) | 0.94 (0.93–0.96) | 1.12 (1.00–1.18) | 74.1 (74.1–74.2) | 93.1 (92.5–93.5) |

## Steps added up (3 rounds)

#### iso-s1-gc

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 |  | 1.28 (1.28–1.29) | 8.24 (8.11–8.74) | 18.7 (18.6–18.7) | 1,557 (1,549–1,559) | 1.24 (1.24–1.25) | 1.64 (1.63–1.73) | 119 (118–121) | 141 (139–143) |
| go-new | 3 |  | 0.90 (0.89–0.93) | 6.31 (6.21–6.70) | 13.8 (13.7–14.1) | 1,154 (1,138–1,178) | 0.92 (0.91–0.94) | 1.31 (1.22–1.31) | 122 (117–122) | 144 (142–145) |
| go-new-thin | 3 |  | 0.69 (0.68–0.72) | 4.68 (4.52–5.58) | 10.1 (10.1–10.7) | 842 (840–888) | 0.67 (0.67–0.71) | 1.25 (1.23–1.46) | 119 (118–123) | 141 (138–142) |
| go-all | 3 |  | 0.67 (0.66–0.70) | 1.03 (0.99–1.09) | 10.1 (9.8–10.6) | 843 (816–883) | 0.67 (0.65–0.71) | 1.29 (1.26–1.31) | 120 (117–121) | 139 (137–139) |
| go-all-ld | 3 |  | 1.74 (1.70–1.76) | 2.35 (2.31–2.40) | 9.08 (8.51–9.29) | 757 (709–774) | 0.60 (0.57–0.62) | 1.81 (1.73–1.88) | 120 (119–123) | 140 (140–144) |
| bun-cp | 3 |  | 0.59 (0.58–0.59) | 0.88 (0.86–0.88) | 5.94 (5.85–6.06) | 495 (488–505) | 0.40 (0.39–0.40) | 1.00 (1.00–1.04) | 145 (145–146) | 177 (173–177) |

#### iso-s4-gc

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 | 2,692 (2,254–3,177) |  |  | 11.5 (9.7–13.9) | 576 (484–694) | 1.55 (1.54–1.56) | 1.47 (1.29–1.69) | 119 (119–120) | 153 (150–156) |
| go-new | 3 | 3,620 (3,383–3,701) |  |  | 8.36 (8.10–8.87) | 418 (405–443) | 1.50 (1.50–1.51) | 1.34 (1.12–1.38) | 119 (118–120) | 153 (153–157) |
| go-new-thin | 3 | 5,949 (5,528–6,514) |  |  | 4.37 (3.92–4.72) | 218 (196–236) | 1.30 (1.28–1.30) | 1.25 (1.16–1.34) | 119 (119–120) | 145 (144–146) |
| go-all | 3 | 7,912 (7,200–8,097) |  |  | 4.21 (4.01–4.65) | 210 (200–232) | 1.67 (1.62–1.67) | 1.27 (1.25–1.41) | 122 (119–123) | 146 (145–149) |
| go-all-ld | 3 | 7,714 (7,134–8,231) |  |  | 4.23 (3.93–4.68) | 212 (196–234) | 1.63 (1.62–1.67) | 1.85 (1.72–2.04) | 120 (120–123) | 148 (147–149) |
| bun-cp | 3 | 8,573 (6,663–9,355) |  |  | 2.95 (2.73–3.71) | 148 (136–186) | 1.26 (1.24–1.28) | 0.91 (0.90–1.08) | 145 (144–147) | 212 (203–216) |

#### iso-s4

| | n | writes/s | p50 ms | p95 ms | cpu s | cpu µs/write | cores | load s | idle MB | peak MB |
|---|---|---|---|---|---|---|---|---|---|---|
| go | 3 | 1,326 (1,260–1,336) |  |  | 23.1 (23.0–23.9) | 1,154 (1,149–1,196) | 1.53 (1.51–1.53) | 1.50 (1.26–1.59) | 121 (118–121) | 147 (147–149) |
| go-new | 3 | 1,952 (1,729–2,025) |  |  | 14.6 (14.2–16.9) | 728 (708–844) | 1.43 (1.42–1.46) | 1.17 (1.07–1.21) | 121 (119–122) | 153 (152–154) |
| go-new-thin | 3 | 3,202 (2,786–3,312) |  |  | 8.49 (8.20–9.73) | 424 (410–486) | 1.36 (1.36–1.36) | 1.10 (1.01–1.35) | 118 (118–122) | 149 (145–149) |
| go-all | 3 | 3,916 (3,736–4,429) |  |  | 8.37 (7.55–8.88) | 418 (378–444) | 1.66 (1.64–1.67) | 1.06 (1.04–1.19) | 122 (120–122) | 150 (148–152) |
| go-all-ld | 3 | 6,588 (6,519–7,451) |  |  | 5.39 (4.72–5.52) | 270 (236–276) | 1.78 (1.76–1.80) | 1.66 (1.54–1.83) | 122 (117–122) | 148 (147–149) |
| bun-cp | 3 | 6,996 (6,819–7,349) |  |  | 3.53 (3.37–3.58) | 176 (168–179) | 1.23 (1.22–1.24) | 0.89 (0.84–0.90) | 144 (144–146) | 221 (217–223) |
