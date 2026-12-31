#!/bin/sh
# Run this on every laptop of the group, then copy the file into data/.
# Output: data/<hostname>.txt, one full path per line.
mkdir -p data
find / 2>/dev/null > "data/$(hostname).txt"
echo "wrote data/$(hostname).txt ($(wc -l < "data/$(hostname).txt") paths)"
