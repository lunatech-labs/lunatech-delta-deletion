# Delta deletion benchmark: `full` scale

20000000 events, 200000 users, files of about 4096 KB. Each DELETE ran 3 times. Seed 42.
Machine: 6 CPU cores, 8.6 GB Java heap, Linux aarch64 (in a container), Java 21.0.13, Spark 4.3.0.
Every design returned 0 erased rows after DELETE.

## Deleting users

| Design | Files in table | Delete 1 user | Faster than plain | Files touched | Delete 1000 users | Faster than plain | Files touched |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Plain table | 168 | 11.1 s (10.2 s to 11.7 s) | 1.0x | 77 | 22.7 s (22.1 s to 30.4 s) | 1.0x | 168 |
| Partitioned by date | 2920 | 2.5 s (1.8 s to 2.6 s) | 4.5x | 98 | 35.6 s (34.6 s to 48.0 s) | 0.6x | 2920 |
| Z-order by userId | 195 | 1.7 s (0.9 s to 2.4 s) | 6.6x | 1 | 27.8 s (27.2 s to 34.9 s) | 0.8x | 194 |
| Deletion vectors | 168 | 1.4 s (0.9 s to 1.6 s) | 7.8x | 77 | 1.8 s (1.7 s to 2.4 s) | 12.7x | 168 |
| Deletion vectors + REORG PURGE | 168 | 1.3 s (0.6 s to 1.3 s) | 8.7x | 77 | 1.8 s (1.7 s to 2.1 s) | 12.3x | 168 |
| Liquid clustering by userId | 194 | 1.4 s (0.8 s to 1.5 s) | 7.7x | 1 | 23.3 s (21.5 s to 23.8 s) | 1.0x | 194 |
| Liquid clustering + deletion vectors | 190 | 1.1 s (0.5 s to 1.4 s) | 9.9x | 1 | 1.7 s (1.2 s to 1.8 s) | 13.0x | 190 |

Delete: median time, then the fastest and slowest run.
"Faster than plain": plain table time divided by this design's time.
"Files touched": files the DELETE rewrote, or marked with a deletion vector.

## Removing the data for good (1000 users)

| Design | Purge | Vacuum | Disk freed | Erased rows recoverable after VACUUM |
| --- | --- | --- | --- | --- |
| Plain table | - | 5.1 s | 4.7 MB | no |
| Partitioned by date | - | 7.9 s | 1.2 MB | no |
| Z-order by userId | - | 9.4 s | 13.1 MB | no |
| Deletion vectors | - | 6.5 s | -0.2 MB | yes (99623 rows) |
| Deletion vectors + REORG PURGE | 22.0 s | 6.2 s | 3.3 MB | no |
| Liquid clustering by userId | - | 5.9 s | 12.6 MB | no |
| Liquid clustering + deletion vectors | - | 6.0 s | -0.2 MB | yes (99623 rows) |

"Recoverable": rows an older table version still returns through time travel.

## What the design costs the rest of the time

| Design | Write | Maintenance (OPTIMIZE) | Point lookup | Faster than plain | Full scan |
| --- | --- | --- | --- | --- | --- |
| Plain table | 27.2 s | - | 393 ms | 1.0x | 360 ms |
| Partitioned by date | 53.0 s | - | 1446 ms | 0.3x | 1238 ms |
| Z-order by userId | 32.1 s | 46.7 s | 194 ms | 2.0x | 954 ms |
| Deletion vectors | 31.1 s | - | 640 ms | 0.6x | 802 ms |
| Deletion vectors + REORG PURGE | 27.4 s | - | 432 ms | 0.9x | 554 ms |
| Liquid clustering by userId | 26.8 s | 36.1 s | 121 ms | 3.2x | 320 ms |
| Liquid clustering + deletion vectors | 26.3 s | 38.7 s | 341 ms | 1.2x | 766 ms |

"Maintenance" is a job that must run again as new data arrives.
