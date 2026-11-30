#!/usr/bin/env bash
# Download and verify the Lichess April 2017 standard rated archive.
# Dataset page & docs : https://database.lichess.org/
# Direct file link    : https://database.lichess.org/standard/lichess_db_standard_rated_2017-04.pgn.zst
# Checksums           : https://database.lichess.org/standard/sha256sums.txt
# Licence: CC0. Size ~3.48 GB compressed, ~11.3M games.
set -euo pipefail
MONTH="${1:-2017-04}"
FILE="lichess_db_standard_rated_${MONTH}.pgn.zst"
mkdir -p data/raw && cd data/raw

wget -c "https://database.lichess.org/standard/${FILE}"
wget -q -O sha256sums.txt "https://database.lichess.org/standard/sha256sums.txt"
grep " ${FILE}\$" sha256sums.txt | sha256sum -c -
ls -l "${FILE}"

# Build shards (decompression is streamed; the full 25 GB PGN is never stored
# as a single file). Prefix samples for the data-scaling experiment:
cd ../..
for GB in 1 5 10; do
  python src/shard.py "data/raw/${FILE}" "data/shards/${MONTH}_${GB}gb" --shard-mb 128 --max-gb "${GB}"
done
python src/shard.py "data/raw/${FILE}" "data/shards/${MONTH}_full" --shard-mb 128
