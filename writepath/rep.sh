#!/usr/bin/env bash
# rep.sh N cmd...: run cmd N times, flag runs that overlapped other benchmarks/tests.
n=$1; shift
busy() { pgrep -f "go test|pbsync.test|pbsyncbench run|run_matrix[.]sh" >/dev/null; }
for i in $(seq 1 $n); do
  while busy; do sleep 10; done
  out=$("$@" 2>&1 | tail -1)
  if busy; then flag=" [OVERLAP]"; else flag=""; fi
  echo "$out$flag"
done
