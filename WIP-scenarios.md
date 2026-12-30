# WIP: real-life scenarios (notes for whoever continues; deleted at integration)

## Commands
Build as in bench/README.md. Then, from bench/:

    LOCK=<machine.lock> WORK=<scratch> CELLS=active PROFILES="256:0 512:0" SYSTEMS="c bun c-gc bun-gc" REPS="1 2" ./real_run_matrix.sh
    python3 results-real/table.py e3     # e1 e2 e4 e5 e6 checks

## Changes to the harness (this branch)
- Every sample has `other` and `steal`: cores used by neither the server nor the load
  generator; `machine` in the result has mean and maximum. A run with much of it does not count.
- `-subs 0|1|2`, `-sparse`: what a connection, a query and a workspace cost.
- After the limit: `held_back_s`, `halved_back_s` (until 97% of the users have data again; -1: never).
- `rate` ends with the first rate again (`after`): does it recover?
- waitLive looked at active users one after the other and so waited many seconds for users who
  were reconnecting on purpose; steps of `capacity` are shorter now.
- c-lim: GOMEMLIMIT is 80% of the cap (was 90%).

## Plan
G1 grid round 1 is running, then foot, then the rest, then round 2, E1 rounds 2-3, restart, day, soak.
