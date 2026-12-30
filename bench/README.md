# Load harness

`main.go`, `run.go`: the comparison of pbsync, PocketBase and Meteor (`../PLAN.md`,
"Benchmark"). `real*.go`: what real apps do to a server on a small machine, below.

## Real-life scenarios: `pbsyncbench real`

They run unchanged against the Go and the Bun server, with the bench app
(`serve --bench-app`: `../server/benchapp.go`, `../server-bun/src/demo/bench.ts`): the help
desk plus an ordered list `items`, bulk writes, slow methods and a slow query.

```sh
(cd server && ./build.sh c ../bench/bin/pbsync-server-c)
(cd server-bun && bun install && ./build.sh ../bench/bin/pbsync-server-bun)
(cd bench && go build -o bin/pbsyncbench .)
```

One case, on one CPU with 512 MB (as root: it uses a memory cgroup, version 1):

```sh
cd bench && ulimit -n 20000 && taskset -c 1-3 bin/pbsyncbench real -kind bun -server-bin bin/pbsync-server-bun \
  -exp slow -events burn:200 -times 5 -cpus 0 -mem 512 -work /a/scratch/folder -out /a/folder
```

`-kind go|bun` says which server it is; `-serve "--workers 1"` gives it more flags, `-env` an
environment. The first run of a kind makes the data set (19,000 users in 1,900 workspaces)
and keeps it in `-work`, with login tokens: use a folder that is not committed.

Everything, or parts of it: `real_run_matrix.sh` (see its head), for example

```sh
WORK=/scratch CELLS=slow SYSTEMS="bun bun-threads=/path/to/another-server" OUT=/tmp/res ./real_run_matrix.sh
python3 ../results-real/table.py e1 /tmp/res
```

| `-exp` | |
|---|---|
| `slow` | 50 virtual users and the canary, then each of `-events` (`event()` in `real_exp.go`) `-times` times |
| `idle` | connected users who do nothing, by `-steps`; then all leave |
| `capacity` | active users by `-steps`, until p95 of delivery passes 100 ms, errors, or the end of the server; then half of them leave |
| `rate` | writes per second by `-steps`, sent at that rate whatever the answers, until p95 passes 50 ms |
| `restart` | `kill -9` with everybody connected and writes on their way, then a start |
| `day` | the full mix for `-minutes` |

`-subs 0|1|2` and `-sparse` (idle users): fewer open queries, or one user per workspace; what a
connection, a query and a workspace cost (`table.py percost`). `-quick`: a shorter look at what
happens past the limit. `real_run_matrix.sh` with `SKIP=1` leaves out the runs that have a result, and
its cell `all` is `slow`, `big` and `logins` in one run. `table.py` prints `e1` to `e6`, `grid` (users
and writes that fit, by memory and CPUs), `cpu` (by thread), `checks` and `noise`.

- **A virtual user** logs in with a stored token, has its workspace's inbox and list open, waits
  (exponential, mean `-think`), and then sends a message (30 of 100), changes an item (25), adds
  one (8), removes one (8), opens or closes a conversation (4), opens a conversation with
  presence and typing (12), goes to another page and back (8), or loses its connection for up
  to 2 s (5). Ten users share a workspace and are owed each other's writes.
- **The canary**, a process of its own, sends a small message every 100 ms, whatever happened to
  the ones before, and measures from the time it was due to its arrival at another client. Its
  longest delay is the stall as people see it.
- **A bystander** comes 10 ms after each slow event: plain HTTP, a login, a new connection with data.
- **Checks**, in every run: each write reaches everyone who was subscribed when it was sent; every
  row a client gets belongs to its workspace; at the end the data of 40 users equals a fresh load;
  each message is in the database once if it was acknowledged, at most once if not.
- When the server dies it is started again after a second, as a container platform would do;
  `deaths` in the result has the reason (`oom`).

`missing` in the checks counts messages that a subscribed client never saw; `missing_not_owed` are those
of them that lost a tie: an inbox shows the last message only, and when two are written in the
same millisecond nobody is owed the other one. `machine` in a result has the CPU that others used
during the run (`other_cores`) and what the hypervisor took: repeat a run that `table.py noise` lists.

The load generator should have CPUs of its own (`taskset`). Memory in the results: `rss` counts
the pages of the executable that are in memory; `anon` does not; `cgroup` also has the page cache.
