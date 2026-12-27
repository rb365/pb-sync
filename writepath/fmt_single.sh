#!/usr/bin/env bash
# condensed view of results/single*.txt
for f in "$@"; do grep -v "^setup" $f | while read -r l; do
  echo "$(echo "$l" | awk '{print $1}') $(echo "$l" | grep -o '[0-9]* writes/s') | $(echo "$l" | grep -o 'ack p50 [0-9.]*') | $(echo "$l" | grep -o 'server cpu [0-9.]*s = [0-9]* us/write') | $(echo "$l" | grep -o 'loadgen cpu [0-9.]*s') | $(echo "$l" | grep -o 'run.*')"
done; done
