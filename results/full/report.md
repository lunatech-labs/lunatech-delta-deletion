# Delta deletion benchmark: `full` scale

20000000 events, 200000 users, files of about 4096 KB. Each DELETE ran 3 times. Seed 42.
Every design returned 0 erased rows after DELETE.

## Deleting users

| Design | Files in table | Delete 1 user | Faster than plain | Files touched | Delete 1000 users | Faster than plain | Files touched |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Plain table | 176 | 7.7 s (5.9 s to 9.2 s) | 1.0x | 76 | 13.4 s (12.7 s to 13.6 s) | 1.0x | 176 |
| Partitioned by date | 5856 | 1.7 s (1.1 s to 3.8 s) | 4.5x | 99 | 35.3 s (34.7 s to 38.2 s) | 0.4x | 5850 |
| Z-order by userId | 189 | 1.3 s (0.7 s to 1.3 s) | 5.9x | 1 | 12.1 s (11.8 s to 13.4 s) | 1.1x | 189 |
| Deletion vectors | 176 | 1.2 s (0.7 s to 1.3 s) | 6.2x | 76 | 1.5 s (1.4 s to 1.9 s) | 9.2x | 176 |
| Deletion vectors + REORG PURGE | 176 | 1.1 s (0.6 s to 1.2 s) | 6.8x | 76 | 1.4 s (1.4 s to 1.8 s) | 9.4x | 176 |
| Liquid clustering by userId | 192 | 1.1 s (0.7 s to 1.2 s) | 6.9x | 1 | 11.9 s (11.9 s to 13.3 s) | 1.1x | 192 |
| Liquid clustering + deletion vectors | 191 | 1.0 s (0.4 s to 1.1 s) | 7.8x | 1 | 1.5 s (1.0 s to 1.8 s) | 9.1x | 191 |

Delete: median time, then the fastest and slowest run.
"Faster than plain": plain table time divided by this design's time.
"Files touched": files the DELETE rewrote, or marked with a deletion vector.

## Removing the data for good (1000 users)

| Design | Purge | Vacuum | Disk freed | Erased rows recoverable after VACUUM |
| --- | --- | --- | --- | --- |
| Plain table | - | 4.9 s | 7.4 MB | no |
| Partitioned by date | - | 9.1 s | 5.6 MB | no |
| Z-order by userId | - | 5.0 s | 12.0 MB | no |
| Deletion vectors | - | 5.0 s | -0.2 MB | yes (99623 rows) |
| Deletion vectors + REORG PURGE | 12.6 s | 5.2 s | 6.7 MB | no |
| Liquid clustering by userId | - | 5.3 s | 11.6 MB | no |
| Liquid clustering + deletion vectors | - | 5.2 s | -0.2 MB | yes (99623 rows) |

"Recoverable": rows an older table version still returns through time travel.

## What the design costs the rest of the time

| Design | Write | Maintenance (OPTIMIZE) | Point lookup | Faster than plain | Full scan |
| --- | --- | --- | --- | --- | --- |
| Plain table | 12.0 s | - | 259 ms | 1.0x | 304 ms |
| Partitioned by date | 40.4 s | - | 888 ms | 0.3x | 883 ms |
| Z-order by userId | 13.5 s | 22.2 s | 98 ms | 2.6x | 244 ms |
| Deletion vectors | 12.5 s | - | 409 ms | 0.6x | 560 ms |
| Deletion vectors + REORG PURGE | 13.9 s | - | 252 ms | 1.0x | 353 ms |
| Liquid clustering by userId | 11.1 s | 23.2 s | 102 ms | 2.5x | 304 ms |
| Liquid clustering + deletion vectors | 12.4 s | 18.9 s | 282 ms | 0.9x | 562 ms |

"Maintenance" is a job that must run again as new data arrives.
