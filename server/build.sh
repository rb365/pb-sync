#!/usr/bin/env bash
# Builds the server as one self-contained (statically linked) executable.
#
#   ./build.sh go [out]     pure-Go SQLite driver; needs no C toolchain
#   ./build.sh c [out]      C SQLite driver, about 30-40% more write throughput;
#                           needs gcc and a static C library
#   ./build.sh test         tests on the pure-Go driver
#   ./build.sh test-c       tests on the C driver
#
# The C build:
#   - leaves out PocketBase's pure-Go SQLite engine (no_default_driver), so the
#     process holds one copy of SQLite, not two;
#   - compiles SQLite with defensive mode on, which PocketBase turns on for the
#     pure-Go driver and which the C driver cannot switch on at run time;
#   - omits run-time loading of SQLite extensions, which a static binary cannot do.
set -euo pipefail
cd "$(dirname "$0")"

C_TAGS="mattn no_default_driver netgo osusergo sqlite_omit_load_extension"
C_CFLAGS="-g -O2 -DSQLITE_DEFAULT_DEFENSIVE=1"

case "${1:-}" in
go)
	CGO_ENABLED=0 go build -ldflags "-s -w" -o "${2:-pbsync-server}" .
	;;
c)
	CGO_ENABLED=1 CGO_CFLAGS="$C_CFLAGS" go build -tags "$C_TAGS" \
		-ldflags '-s -w -extldflags "-static"' -o "${2:-pbsync-server}" .
	;;
test)
	go test -count=1 ./...
	;;
test-c)
	CGO_ENABLED=1 CGO_CFLAGS="$C_CFLAGS" go test -tags "$C_TAGS" -count=1 ./...
	;;
*)
	echo "usage: $0 go|c [output file]   or   $0 test|test-c" >&2
	exit 2
	;;
esac
