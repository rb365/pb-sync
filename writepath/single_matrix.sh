#!/usr/bin/env bash
cd "$(dirname "$0")"
for v in "base|" "gc32|--group-commit 32" "gc32raw|--group-commit 32 --raw-send"; do
  name=${v%%|*} flags=${v#*|}
  for r in 0 100 500; do
    ./single.sh $name-R$r-w8x1 $r 8 1 "$flags"
    ./single.sh $name-R$r-w32x4 $r 32 4 "$flags"
  done
done
