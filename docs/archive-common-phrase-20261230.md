# Archive common-phrase check — server-100, 30 December 2026

Compared the reader that includes [#217](https://github.com/megamen32/grepmesh/pull/217)
with the RAM-first phrase search. Both runs used the scope config of the reader on
port 19461 and the same starting snapshot of its verified RAM cache (370 SQLite
files, 4.092 GiB after admission). The active manifests contained **1,083 text
shards** across 72 scopes and 4,061,258 regular documents; this is the total
served at measurement time, not the earlier estimate of 698 parts. The five
oversize catalogs were warm before each run. Each run searched the full archive
view (no path or host restriction), case-insensitively, with a 100-hit limit,
a 55-second search deadline and eight scan processes. Queries ran sequentially
inside an isolated server-100 cgroup (200% CPU, 4/6 GiB memory high/max, 1 GiB
swap max, 384 tasks, IO weight 20). Immutable starting shards were hard-linked
into separate tmpfs caches; cold objects came from the archive store. These are
reader timings through answer fitting, not HTTP end-to-end timings. The live
reader and its limits were not changed.

| Three-word phrase | Before (s) | After (s) | Before: waiting on shard downloads (s) | Before: shard unpack + verification (s) | After: returned hits / phrase visible in snippet | After: candidate shards whose results were not included |
|---|---:|---:|---:|---:|---:|---:|
| one of the | 15.45 | 12.11 | 6.31 | 12.09 | 100 / 93 | 1,012 |
| as well as | 55.10 | 13.17 | 16.70 | 49.50 | 100 / 91 | 942 |
| at the same | 15.82 | 13.13 | 7.61 | 12.41 | 100 / 97 | 1,002 |
| в связи с | 9.02 | 7.33 | 0.00 | 0.00 | 100 / 98 | 528 |
| в том числе | 29.05 | 2.37 | 8.77 | 0.65 | 100 / 100 | 874 |

Stage timings are unions of wall-clock intervals within each stage; stages
overlap and must not be added. Unpack includes packed integrity checks and
writing the verified SQLite shard to tmpfs. For these five phrases the observed
avoidable work was opening cold regular shards before using the warm ones. The
slowest baseline spent time in both download waits and unpacking; the 55 s
deadline left one candidate in a reported scope unread. **Files over 1 MiB took
0 s** in these runs: the regular results reached the hit limit first. This
does not measure the older wide search that reached the oversize stage.

After the change, no shard downloads or unpacking were needed for any of the
five answers. All returned 100 hits within 13.17 s, with verified text before
path-only matches. All five answers are partial: the response reports the
candidate shards whose results were not included and that oversized bodies
were not searched. A phrase that cannot fill its answer from warm candidates
still searches cold candidates, then the eligible oversize catalogs, under the
same deadline. The focused archive phrase and #217 regression tests passed
(9 tests).
