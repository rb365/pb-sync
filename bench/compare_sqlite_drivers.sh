#!/usr/bin/env bash
# Build the pure-Go and CGO instant-pb binaries, run the test suites, and
# measure the existing bench plus build time, binary size, and cold start.
#
#	./bench/compare_sqlite_drivers.sh
#
# Writes bench/cgo-compare/*.json. Does not overwrite docs/RESULTS.md.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

out="$root/bench/cgo-compare"
work="${TMPDIR:-/tmp}/instant-pb-cgo-compare"
trials="${TRIALS:-3}"
cold_trials="${COLD_TRIALS:-5}"
pure_tags=""
cgo_tags="cgo_sqlite,no_default_driver"

rm -rf "$out" "$work"
mkdir -p "$out" "$work/pure-cache" "$work/cgo-cache" "$work/pure-repo/bench" "$work/pure-repo/docs" "$work/cgo-repo/bench" "$work/cgo-repo/docs"

time_cmd() {
	local label="$1"
	shift
	local start end
	start="$(python3 -c 'import time; print(time.time())')"
	"$@"
	end="$(python3 -c 'import time; print(time.time())')"
	python3 -c "print(round(($end - $start) * 1000, 1))"
}

echo "== tests: pure-Go =="
CGO_ENABLED=0 go test ./internal/... ./cmd/instant-pb | tee "$out/purego-test.txt"

echo "== tests: CGO =="
CGO_ENABLED=1 go test -tags "$cgo_tags" ./internal/... ./cmd/instant-pb | tee "$out/cgo-test.txt"

echo "== e2e binaries later; building first =="

echo "== clean build: pure-Go =="
rm -rf "$work/pure-cache"
pure_clean_ms="$(GOCACHE="$work/pure-cache" CGO_ENABLED=0 time_cmd pure-clean \
	go build -ldflags '-s -w' -o "$work/instant-pb-purego" ./cmd/instant-pb)"
echo "pure-Go clean build ${pure_clean_ms} ms"

echo "== incremental rebuild: pure-Go =="
touch "$root/cmd/instant-pb/main.go"
pure_incr_ms="$(GOCACHE="$work/pure-cache" CGO_ENABLED=0 time_cmd pure-incr \
	go build -ldflags '-s -w' -o "$work/instant-pb-purego" ./cmd/instant-pb)"
echo "pure-Go incremental rebuild ${pure_incr_ms} ms"

echo "== clean build: CGO =="
rm -rf "$work/cgo-cache"
cgo_clean_ms="$(GOCACHE="$work/cgo-cache" CGO_ENABLED=1 time_cmd cgo-clean \
	go build -tags "$cgo_tags" -ldflags '-s -w' -o "$work/instant-pb-cgo" ./cmd/instant-pb)"
echo "CGO clean build ${cgo_clean_ms} ms"

echo "== incremental rebuild: CGO =="
touch "$root/cmd/instant-pb/main.go"
cgo_incr_ms="$(GOCACHE="$work/cgo-cache" CGO_ENABLED=1 time_cmd cgo-incr \
	go build -tags "$cgo_tags" -ldflags '-s -w' -o "$work/instant-pb-cgo" ./cmd/instant-pb)"
echo "CGO incremental rebuild ${cgo_incr_ms} ms"

pure_size="$(stat -c '%s' "$work/instant-pb-purego")"
cgo_size="$(stat -c '%s' "$work/instant-pb-cgo")"
echo "pure-Go binary ${pure_size} bytes"
echo "CGO binary ${cgo_size} bytes"

cold_start() {
	local bin="$1"
	local port="$2"
	local dir
	dir="$(mktemp -d "$work/cold-XXXXXX")"
	local log="$dir/server.log"
	local start_ns end_ns
	start_ns="$(python3 -c 'import time; print(time.time_ns())')"
	"$bin" serve --http "127.0.0.1:${port}" --dir "$dir/data" >"$log" 2>&1 &
	local pid=$!
	local ok=0
	for _ in $(seq 1 600); do
		if curl -fsS "http://127.0.0.1:${port}/_instant/health" >/dev/null 2>&1; then
			ok=1
			break
		fi
		sleep 0.005
	done
	end_ns="$(python3 -c 'import time; print(time.time_ns())')"
	kill "$pid" >/dev/null 2>&1 || true
	wait "$pid" >/dev/null 2>&1 || true
	rm -rf "$dir"
	if [[ "$ok" -ne 1 ]]; then
		echo "cold start failed for $bin" >&2
		return 1
	fi
	python3 -c "print(round(($end_ns - $start_ns) / 1e6, 3))"
}

echo "== cold start =="
pure_cold=()
cgo_cold=()
port=19457
for i in $(seq 1 "$cold_trials"); do
	pure_cold+=("$(cold_start "$work/instant-pb-purego" "$port")")
	port=$((port + 1))
	cgo_cold+=("$(cold_start "$work/instant-pb-cgo" "$port")")
	port=$((port + 1))
	echo "cold trial $i pure=${pure_cold[-1]}ms cgo=${cgo_cold[-1]}ms"
done

echo "== e2e: pure-Go =="
CGO_ENABLED=0 go build -o "$root/instant-pb" ./cmd/instant-pb
npm run e2e | tee "$out/purego-e2e.txt"

echo "== e2e: CGO =="
CGO_ENABLED=1 go build -tags "$cgo_tags" -o "$root/instant-pb" ./cmd/instant-pb
npm run e2e | tee "$out/cgo-e2e.txt"
rm -f "$root/instant-pb"

echo "== bench trials =="
for i in $(seq 1 "$trials"); do
	echo "-- pure-Go trial $i --"
	go run ./bench -bin "$work/instant-pb-purego" -port $((18457 + i)) -repo "$work/pure-repo" \
		| tee "$out/purego-bench-${i}.txt"
	cp "$work/pure-repo/bench/last-run.json" "$out/purego-bench-${i}.json"

	echo "-- CGO trial $i --"
	go run ./bench -bin "$work/instant-pb-cgo" -port $((18557 + i)) -repo "$work/cgo-repo" \
		| tee "$out/cgo-bench-${i}.txt"
	cp "$work/cgo-repo/bench/last-run.json" "$out/cgo-bench-${i}.json"
done

python3 - "$out" "$pure_clean_ms" "$pure_incr_ms" "$cgo_clean_ms" "$cgo_incr_ms" "$pure_size" "$cgo_size" "${pure_cold[*]}" "${cgo_cold[*]}" <<'PY'
import json, statistics, sys
from pathlib import Path

out = Path(sys.argv[1])
pure_clean, pure_incr, cgo_clean, cgo_incr = map(float, sys.argv[2:6])
pure_size, cgo_size = map(int, sys.argv[6:8])
pure_cold = [float(x) for x in sys.argv[8].split()]
cgo_cold = [float(x) for x in sys.argv[9].split()]

def load_trials(prefix):
    rows = []
    for path in sorted(out.glob(f"{prefix}-bench-*.json")):
        rows.append(json.loads(path.read_text()))
    return rows

def median(vals):
    return statistics.median(vals)

def summarize(rows):
    keys = {
        "coldStartMs": [r["coldStartMs"] for r in rows],
        "idleRSSBytes": [r["idleRSSBytes"] for r in rows],
        "latencyP50Ms": [r["latency"]["p50Ms"] for r in rows],
        "latencyP95Ms": [r["latency"]["p95Ms"] for r in rows],
        "burstAckPerSec": [r["burst"]["ackPerSec"] for r in rows],
        "burstVisiblePerSec": [r["burst"]["visiblePerSec"] for r in rows],
        "initialLoadQueryMs": [r["initialLoad"]["queryMs"] for r in rows],
        "reconnectQueryMs": [r["reconnect"]["queryMs"] for r in rows],
    }
    return {k: {"trials": v, "median": median(v), "min": min(v), "max": max(v)} for k, v in keys.items()}

pure_rows = load_trials("purego")
cgo_rows = load_trials("cgo")
report = {
    "pureGo": {
        "driver": "modernc.org/sqlite",
        "cgoEnabled": False,
        "cleanBuildMs": pure_clean,
        "incrementalRebuildMs": pure_incr,
        "binaryBytes": pure_size,
        "coldStartMs": {"trials": pure_cold, "median": median(pure_cold)},
        "bench": summarize(pure_rows),
        "hardware": pure_rows[0]["hardware"] if pure_rows else {},
        "go": pure_rows[0]["go"] if pure_rows else "",
    },
    "cgo": {
        "driver": "github.com/mattn/go-sqlite3",
        "cgoEnabled": True,
        "cleanBuildMs": cgo_clean,
        "incrementalRebuildMs": cgo_incr,
        "binaryBytes": cgo_size,
        "coldStartMs": {"trials": cgo_cold, "median": median(cgo_cold)},
        "bench": summarize(cgo_rows),
    },
}
(out / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
PY

echo "wrote $out/summary.json"
