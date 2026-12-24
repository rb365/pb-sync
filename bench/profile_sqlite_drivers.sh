#!/usr/bin/env bash
# Profile each SQLite driver during the burst-write and query workloads.
#
#	./bench/profile_sqlite_drivers.sh
#
# Writes CPU, heap, and allocs profiles plus go tool pprof -top text under
# bench/cgo-compare/profiles/. Does not overwrite docs/RESULTS.md.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

out="$root/bench/cgo-compare/profiles"
work="${TMPDIR:-/tmp}/instant-pb-sqlite-profile"
burst_loops="${BURST_LOOPS:-6}"
query_loops="${QUERY_LOOPS:-400}"

drivers=(
	"modernc|0|"
	"mattn|1|cgo_sqlite,no_default_driver"
	"ncruces|0|ncruces_sqlite,no_default_driver"
	"tailscale|1|tailscale_sqlite,no_default_driver"
	"zombiezen|0|zombiezen_sqlite"
)

rm -rf "$out" "$work"
mkdir -p "$out" "$work"

build_driver() {
	local name="$1" cgo="$2" tags="$3" dest="$4"
	# Keep symbols so pprof can name the hot functions.
	if [[ -n "$tags" ]]; then
		CGO_ENABLED="$cgo" go build -tags "$tags" -o "$dest" ./cmd/instant-pb
	else
		CGO_ENABLED="$cgo" go build -o "$dest" ./cmd/instant-pb
	fi
}

wait_health() {
	local url="$1"
	for _ in $(seq 1 600); do
		if curl -fsS "$url" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.02
	done
	echo "health check failed: $url" >&2
	return 1
}

pprof_top() {
	local bin="$1" prof="$2" dest="$3"
	go tool pprof -top -nodecount=25 "$bin" "$prof" >"$dest"
}

run_workload() {
	local name="$1" bin="$2" workload="$3" loops="$4" http_port="$5" pprof_port="$6"
	local dir log pid
	dir="$(mktemp -d "$work/${name}-${workload}-XXXXXX")"
	log="$dir/server.log"
	INSTANT_PB_PPROF="127.0.0.1:${pprof_port}" "$bin" serve --http "127.0.0.1:${http_port}" --dir "$dir/data" >"$log" 2>&1 &
	pid=$!
	wait_health "http://127.0.0.1:${http_port}/_instant/health"
	wait_health "http://127.0.0.1:${pprof_port}/debug/pprof/"

	local cpu="$out/${name}-${workload}-cpu.prof"
	local cpu_seconds=18
	local bench_pid=""
	if [[ "$workload" == "query" ]]; then
		cpu_seconds=12
		go run ./bench -attach -port "$http_port" -workload "$workload" -loops "$loops" -repo "$work" \
			>"$out/${name}-${workload}-workload.txt" 2>&1 &
		bench_pid=$!
		local ready=0
		for _ in $(seq 1 600); do
			if grep -q '^query-ready$' "$out/${name}-${workload}-workload.txt" 2>/dev/null; then
				ready=1
				break
			fi
			if ! kill -0 "$bench_pid" >/dev/null 2>&1; then
				echo "query workload exited before query-ready" >&2
				cat "$out/${name}-${workload}-workload.txt" >&2
				kill "$pid" >/dev/null 2>&1 || true
				return 1
			fi
			sleep 0.05
		done
		if [[ "$ready" -ne 1 ]]; then
			echo "timed out waiting for query-ready" >&2
			kill "$bench_pid" >/dev/null 2>&1 || true
			kill "$pid" >/dev/null 2>&1 || true
			return 1
		fi
	fi
	curl -fsS "http://127.0.0.1:${pprof_port}/debug/pprof/profile?seconds=${cpu_seconds}" >"$cpu" &
	local cpu_pid=$!
	sleep 0.3
	if [[ "$workload" == "query" ]]; then
		wait "$bench_pid"
		cat "$out/${name}-${workload}-workload.txt"
	else
		go run ./bench -attach -port "$http_port" -workload "$workload" -loops "$loops" -repo "$work" \
			| tee "$out/${name}-${workload}-workload.txt"
	fi
	wait "$cpu_pid"

	curl -fsS "http://127.0.0.1:${pprof_port}/debug/pprof/heap" >"$out/${name}-${workload}-heap.prof"
	curl -fsS "http://127.0.0.1:${pprof_port}/debug/pprof/allocs" >"$out/${name}-${workload}-allocs.prof"

	kill "$pid" >/dev/null 2>&1 || true
	wait "$pid" >/dev/null 2>&1 || true
	rm -rf "$dir"

	pprof_top "$bin" "$cpu" "$out/${name}-${workload}-cpu-top.txt"
	pprof_top "$bin" "$out/${name}-${workload}-heap.prof" "$out/${name}-${workload}-heap-top.txt"
	go tool pprof -top -nodecount=25 -sample_index=alloc_space "$bin" "$out/${name}-${workload}-allocs.prof" \
		>"$out/${name}-${workload}-allocs-top.txt"
}

http_port=20457
pprof_port=21457
for spec in "${drivers[@]}"; do
	IFS='|' read -r name cgo tags <<<"$spec"
	echo "== build profile binary: $name =="
	build_driver "$name" "$cgo" "$tags" "$work/instant-pb-${name}"

	echo "== profile burst: $name =="
	run_workload "$name" "$work/instant-pb-${name}" burst "$burst_loops" "$http_port" "$pprof_port"
	http_port=$((http_port + 1))
	pprof_port=$((pprof_port + 1))

	echo "== profile query: $name =="
	run_workload "$name" "$work/instant-pb-${name}" query "$query_loops" "$http_port" "$pprof_port"
	http_port=$((http_port + 1))
	pprof_port=$((pprof_port + 1))
done

echo "wrote $out"
