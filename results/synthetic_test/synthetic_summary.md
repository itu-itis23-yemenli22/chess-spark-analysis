# Synthetic 65 MB test (2 vCPU cloud VM) — pipeline validation only

Spark wall time = full experiment run (JVM start + ingest + 9 query runs + raw-PGN query); compare baselines with Spark ingest step.

| sample | engine | k | runs | median wall (s) | speed-up vs seq | speed-up vs k=1 | peak RSS (MB) | games/s |
|---|---|---|---|---|---|---|---|---|
| syn65MB | mp | 1 | 3 | 3.10 | 1.05 | 1.00 | 90 | 9677 |
| syn65MB | mp | 2 | 3 | 1.80 | 1.82 | 1.72 | 137 | 16667 |
| syn65MB | seq | 1 | 3 | 3.27 | 1.00 | 1.00 | 76 | 9174 |
| syn65MB | spark | 1 | 3 | 47.66 | 0.07 | 1.00 | 1286 | 629 |
| syn65MB | spark | 2 | 3 | 52.95 | 0.06 | 0.90 | 1462 | 567 |

Spark step breakdown (median, s):
| sample | k | ingest→Parquet | query on Parquet | query on cached DF | query on raw PGN | total shuffle write (MB) |
|---|---|---|---|---|---|---|
| syn65MB | 1 | 11.96 | 0.38 | 0.36 | 3.91 | 0.60 |
| syn65MB | 2 | 13.09 | 0.58 | 0.35 | 2.82 | 1.12 |
