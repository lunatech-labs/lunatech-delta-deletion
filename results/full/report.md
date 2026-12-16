# Delta deletion benchmark: `full` scale

20000000 events, 200000 users, 1000 users erased in one DELETE (99623 rows). Seed 42.
Every design returned 0 erased rows after DELETE.

## Erasing users

| Design | Delete | Faster than plain | Written by DELETE | Purge | Vacuum | Disk freed | Erased rows recoverable after VACUUM |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Plain table | 11.0 s | 1.0x | 658.7 MB | - | 5.8 s | 4.8 MB | no |
| Partitioned by date | 33.7 s | 0.3x | 947.1 MB | - | 9.0 s | 5.6 MB | no |
| Z-order by userId | 11.4 s | 1.0x | 577.3 MB | - | 5.9 s | 2.8 MB | no |
| Deletion vectors | 1.8 s | 6.2x | 0.2 MB | - | 6.0 s | -0.2 MB | yes (99623 rows) |
| Deletion vectors + REORG PURGE | 1.7 s | 6.4x | 0.2 MB | 10.7 s | 5.6 s | 4.8 MB | no |
| Liquid clustering by userId | 11.3 s | 1.0x | 577.3 MB | - | 5.8 s | 2.8 MB | no |
| Liquid clustering + deletion vectors | 1.4 s | 7.8x | 0.2 MB | - | 5.4 s | -0.2 MB | yes (99623 rows) |

"Faster than plain": plain table time divided by this design's time.
"Written by DELETE": new data files the DELETE wrote. The old files stay on disk until VACUUM.
"Recoverable": rows an older table version still returns through time travel.

## What the design costs the rest of the time

| Design | Write | Maintenance (OPTIMIZE) | Point lookup | Faster than plain | Full scan |
| --- | --- | --- | --- | --- | --- |
| Plain table | 9.8 s | - | 177 ms | 1.0x | 213 ms |
| Partitioned by date | 37.9 s | - | 714 ms | 0.2x | 807 ms |
| Z-order by userId | 10.1 s | 17.6 s | 147 ms | 1.2x | 266 ms |
| Deletion vectors | 10.2 s | - | 415 ms | 0.4x | 483 ms |
| Deletion vectors + REORG PURGE | 11.0 s | - | 261 ms | 0.7x | 305 ms |
| Liquid clustering by userId | 9.8 s | 17.2 s | 131 ms | 1.4x | 261 ms |
| Liquid clustering + deletion vectors | 10.4 s | 17.3 s | 336 ms | 0.5x | 513 ms |

"Maintenance" is a job that must run again as new data arrives.

## Files and disk usage

| Design | Files before | Files after DELETE | Files after VACUUM | Disk before | Disk after DELETE | Disk after VACUUM |
| --- | --- | --- | --- | --- | --- | --- |
| Plain table | 16 | 16 | 16 | 663.6 MB | 1322.3 MB | 658.7 MB |
| Partitioned by date | 5856 | 5578 | 5578 | 952.7 MB | 1899.8 MB | 947.1 MB |
| Z-order by userId | 10 | 10 | 10 | 580.1 MB | 1157.4 MB | 577.3 MB |
| Deletion vectors | 16 | 16 | 16 | 663.6 MB | 663.8 MB | 663.8 MB |
| Deletion vectors + REORG PURGE | 16 | 16 | 16 | 663.6 MB | 663.8 MB | 658.7 MB |
| Liquid clustering by userId | 10 | 10 | 10 | 580.1 MB | 1157.4 MB | 577.3 MB |
| Liquid clustering + deletion vectors | 10 | 10 | 10 | 580.1 MB | 580.3 MB | 580.3 MB |
