#!/usr/bin/env bash
# Build all five SQLite driver variants, run the test suites, and measure the
# existing bench plus build time, binary size, cold start, and idle RSS.
#
#	./bench/compare_sqlite_drivers.sh
#
# Writes bench/cgo-compare/*.json. Does not overwrite docs/RESULTS.md.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

out="$root/bench/cgo-compare"
work="${TMPDIR:-/tmp}/instant-pb-sqlite-compare"
trials="${TRIALS:-3}"
cold_trials="${COLD_TRIALS:-5}"

# name|cgo|tags
drivers=(
	"modernc|0|"
	"mattn|1|cgo_sqlite,no_default_driver"
	"ncruces|0|ncruces_sqlite,no_default_driver"
	"tailscale|1|tailscale_sqlite,no_default_driver"
	"zombiezen|0|zombiezen_sqlite"
)

# Rewrite the JSON/text results and leave any pprof artifacts in place.
mkdir -p "$out"
rm -f "$out"/*.json "$out"/*.txt
rm -rf "$work"
mkdir -p "$work"

time_cmd() {
	local start end
	start="$(python3 -c 'import time; print(time.time())')"
	"$@"
	end="$(python3 -c 'import time; print(time.time())')"
	python3 -c "print(round(($end - $start) * 1000, 1))"
}

build_driver() {
	local name="$1" cgo="$2" tags="$3" dest="$4"
	local args=(build -ldflags '-s -w' -o "$dest" ./cmd/instant-pb)
	if [[ -n "$tags" ]]; then
		args=(build -tags "$tags" -ldflags '-s -w' -o "$dest" ./cmd/instant-pb)
	fi
	CGO_ENABLED="$cgo" go "${args[@]}"
}

test_driver() {
	local name="$1" cgo="$2" tags="$3"
	echo "== tests: $name =="
	if [[ -n "$tags" ]]; then
		CGO_ENABLED="$cgo" go test -tags "$tags" ./internal/... ./cmd/instant-pb | tee "$out/${name}-test.txt"
	else
		CGO_ENABLED="$cgo" go test ./internal/... ./cmd/instant-pb | tee "$out/${name}-test.txt"
	fi
}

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

for spec in "${drivers[@]}"; do
	IFS='|' read -r name cgo tags <<<"$spec"
	mkdir -p "$work/${name}-cache" "$work/${name}-repo/bench" "$work/${name}-repo/docs"
	test_driver "$name" "$cgo" "$tags"
done

for spec in "${drivers[@]}"; do
	IFS='|' read -r name cgo tags <<<"$spec"
	echo "== clean build: $name =="
	rm -rf "$work/${name}-cache"
	clean_ms="$(GOCACHE="$work/${name}-cache" time_cmd build_driver "$name" "$cgo" "$tags" "$work/instant-pb-${name}")"
	echo "${name} clean build ${clean_ms} ms"
	echo "$clean_ms" >"$out/${name}-clean-ms.txt"

	echo "== incremental rebuild: $name =="
	touch "$root/cmd/instant-pb/main.go"
	incr_ms="$(GOCACHE="$work/${name}-cache" time_cmd build_driver "$name" "$cgo" "$tags" "$work/instant-pb-${name}")"
	echo "${name} incremental rebuild ${incr_ms} ms"
	echo "$incr_ms" >"$out/${name}-incr-ms.txt"

	size="$(stat -c '%s' "$work/instant-pb-${name}")"
	echo "${name} binary ${size} bytes"
	echo "$size" >"$out/${name}-size.txt"
done

echo "== cold start =="
port=19457
for spec in "${drivers[@]}"; do
	IFS='|' read -r name cgo tags <<<"$spec"
	: >"$out/${name}-cold.txt"
	for i in $(seq 1 "$cold_trials"); do
		ms="$(cold_start "$work/instant-pb-${name}" "$port")"
		port=$((port + 1))
		echo "$ms" >>"$out/${name}-cold.txt"
		echo "cold trial $i $name=${ms}ms"
	done
done

for spec in "${drivers[@]}"; do
	IFS='|' read -r name cgo tags <<<"$spec"
	echo "== e2e: $name =="
	build_driver "$name" "$cgo" "$tags" "$root/instant-pb"
	npm run e2e | tee "$out/${name}-e2e.txt"
done
rm -f "$root/instant-pb"

echo "== bench trials =="
for i in $(seq 1 "$trials"); do
	for spec in "${drivers[@]}"; do
		IFS='|' read -r name cgo tags <<<"$spec"
		echo "-- $name trial $i --"
		go run ./bench -bin "$work/instant-pb-${name}" -port $((18457 + i * 10 + ${#name})) -repo "$work/${name}-repo" \
			| tee "$out/${name}-bench-${i}.txt"
		cp "$work/${name}-repo/bench/last-run.json" "$out/${name}-bench-${i}.json"
	done
done

python3 - "$out" <<'PY'
import json, statistics, sys
from pathlib import Path

out = Path(sys.argv[1])
drivers = [
    ("modernc", "modernc.org/sqlite", False),
    ("mattn", "github.com/mattn/go-sqlite3", True),
    ("ncruces", "github.com/ncruces/go-sqlite3", False),
    ("tailscale", "github.com/tailscale/sqlite", True),
    ("zombiezen", "zombiezen.com/go/sqlite", False),
]

def median(vals):
    return statistics.median(vals)

def load_trials(prefix):
    rows = []
    for path in sorted(out.glob(f"{prefix}-bench-*.json")):
        rows.append(json.loads(path.read_text()))
    return rows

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

report = {"drivers": {}}
hardware = {}
go = ""
for name, module, cgo in drivers:
    rows = load_trials(name)
    cold = [float(x) for x in (out / f"{name}-cold.txt").read_text().split()]
    if rows and not hardware:
        hardware = rows[0].get("hardware", {})
        go = rows[0].get("go", "")
    report["drivers"][name] = {
        "driver": module,
        "cgoEnabled": cgo,
        "cleanBuildMs": float((out / f"{name}-clean-ms.txt").read_text()),
        "incrementalRebuildMs": float((out / f"{name}-incr-ms.txt").read_text()),
        "binaryBytes": int((out / f"{name}-size.txt").read_text()),
        "coldStartMs": {"trials": cold, "median": median(cold)},
        "bench": summarize(rows),
    }
report["hardware"] = hardware
report["go"] = go
(out / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
PY

echo "wrote $out/summary.json"
