Comparable time = wall time of one parse+aggregate pass for the baselines,
and the ingest->Parquet step for Spark (full Spark run also runs queries).

| sample | engine | k | runs | comparable time (s) | speed-up vs seq | speed-up vs k=1 | full run wall (s) | peak RSS (MB) | games/s |
|---|---|---|---|---|---|---|---|---|---|
| 1gb | mp | 1 | 3 | 56.08 | 1.02 | 1.00 | 56.08 | 360 | 9017 |
| 1gb | mp | 2 | 3 | 28.11 | 2.03 | 2.00 | 28.11 | 682 | 17989 |
| 1gb | mp | 4 | 3 | 14.83 | 3.84 | 3.78 | 14.83 | 1324 | 34098 |
| 1gb | mp | 8 | 3 | 13.32 | 4.28 | 4.21 | 13.32 | 2612 | 37963 |
| 1gb | seq | 1 | 3 | 57.00 | 1.00 | 1.00 | 57.00 | 407 | 8871 |
| 1gb | spark | 1 | 3 | 103.79 | 0.55 | 1.00 | 216.33 | 4139 | 4872 |
| 1gb | spark | 2 | 3 | 55.88 | 1.02 | 1.86 | 129.95 | 4579 | 9049 |
| 1gb | spark | 4 | 3 | 35.72 | 1.60 | 2.91 | 94.51 | 5522 | 14157 |
| 1gb | spark | 8 | 3 | 32.71 | 1.74 | 3.17 | 90.25 | 10017 | 15458 |
| 1gb_p128 | spark | 8 | 3 | 32.85 | - | - | 71.71 | 6418 | 15393 |
| 1gb_p32 | spark | 8 | 3 | 33.26 | - | - | 71.04 | 6406 | 15204 |
| 1gb_p8 | spark | 8 | 3 | 31.63 | - | - | 69.45 | 7516 | 15987 |

Spark step breakdown (median, s):
| sample | k | ingest→Parquet | query on Parquet | query on cached DF | query on raw PGN | total shuffle write (MB) |
|---|---|---|---|---|---|---|
| 1gb | 1 | 103.79 | 0.64 | 0.63 | 59.83 | 5.15 |
| 1gb | 2 | 55.88 | 0.60 | 0.58 | 32.05 | 8.08 |
| 1gb | 4 | 35.72 | 0.63 | 0.59 | 18.12 | 12.36 |
| 1gb | 8 | 32.71 | 0.75 | 0.55 | 16.25 | 18.13 |
| 1gb_p128 | 8 | 32.85 | 0.69 | 0.51 | - | 13.14 |
| 1gb_p32 | 8 | 33.26 | 0.68 | 0.45 | - | 11.99 |
| 1gb_p8 | 8 | 31.63 | 0.68 | 0.51 | - | 11.57 |
