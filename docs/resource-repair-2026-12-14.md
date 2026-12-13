# Index resource repair — 2026-12-14

1. Establish host baseline using process counters, configuration and file metadata only. Distinguish the native database, cloud readers and replication.
2. Reproduce blocked rebuild CPU/IO and unchanged replication reads on synthetic data. Correct proven hot paths while preserving authorization, edits and deletes.
3. Measure isolated restart, idle, search and one edit/delete against ripgrep. Publish source and evidence over HTTPS. No live changes, uploads of index data, migration or fleet runs.

Baseline: native system unit inactive since Dec 10 15:54 MSK, no native PID. The configured database and its WAL are on rotational storage. The former SSD location has a symlink and separate old sidecars. Do not copy, merge or delete these files.

## Inventory and history

- `systemctl show`, process inventory, `stat`, `findmnt` and `lsblk` agree: 47,272,501,248 database bytes plus 717,629,872 WAL bytes on rotational ext4. The SSD WAL allocated 529,563,648 bytes (Dec 8), SHM 32,768 and replication ledger 20,480. Separate compute cache 39,211,008 allocated bytes; UserIO cache at least 345,137,152 (metadata sample capped at 2,000 entries). No SSD hot database configured. The stopped native service has no current rate; historic unit IO counters were unavailable.
- Sixty seconds of user cgroup `cpu.stat` plus stable PID `/proc/PID/io`: project and tail cloud readers used 7,988 and 6,504 CPU microseconds (0.013% and 0.011% of one core), 31,633,408 and 647,168 cgroup memory bytes, zero logical or physical IO. Four existing forwarding units together used 2,188 CPU microseconds and zero storage bytes. No network probes.
- `7398fd6`: [historical storage](../benchmarks/yandex-catalog/2026-10-31/fleet-storage.md) distinguishes a metadata catalog from the 87,034,703,872-byte historical native index. `ca945c8`, `5ad2d1c`, `5626c1a`: [pilot](../benchmarks/cloud-index/2026-10-31-real-yadisk.md), immutable compressed FTS shards, manifests, bounded RAM cache, historical reads and regex. Cold broad queries can fetch every selected shard. The [archive](../benchmarks/cloud-index/2026-11-01-bounded-rolling-and-private-search.md) preserves data beyond the searchable shard limit. This is separate from local SQLite.
- `385d547` retained WAL sidecars; `aa230de` shares a writer per event batch. `4e4dfd2` is an unmerged hot-index colocation proposal; the actual HDD placement is a host path setting. `9b28136` moved cache repair onto the startup worker.

## Read paths

`src/index.rs`: normal literal search visits trigram postings plus a root-scoped path range (potentially all names), then allowed bodies by rowid, with 20,000 candidates and 64 MiB total body admission. These are not limits on physical page reads. Ranked and live ripgrep paths differ; live search can walk whole authorized roots. Ordinary file events use keyed lookups, except legacy missing mappings; new directories can trigger subtree walks. Startup registers directory watches, checks schema and rebuild markers, counts mappings and checks cache gaps. Legacy row-map migration or a due unguarded rebuild can touch the whole corpus. No claim that every request or restart has constant cost.

The configured minimum full pass interval is seven days; the guard defers below 20% free or at 20% IO pressure. An expired deadline plus a blocking guard gave a zero receive timeout. On a synthetic single document in 500 ms: +9,071,283 logical read bytes, +5,800 logical write bytes, zero storage reads, +20,893,696 bytes charged for writes. `/proc` write accounting includes dirtied pages, not necessarily completed device writes.

## Reproduction (Linux)

Run each command separately from the checkout with a private temporary directory and the project's transient build budget. The tests use local files and a loopback fixture only.

```sh
systemd-run --user --wait --pipe --collect -p CPUQuota=200% -p MemoryHigh=4G -p MemoryMax=6G -p MemorySwapMax=1G -p TasksMax=512 -p IOWeight=20 --working-directory="$PWD" env TMPDIR="$TMPDIR" CARGO_TARGET_DIR="$TMPDIR/target" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --offline --locked --no-default-features -j2 --test index_resources -- --nocapture
systemd-run --user --wait --pipe --collect -p CPUQuota=200% -p MemoryHigh=4G -p MemoryMax=6G -p MemorySwapMax=1G -p TasksMax=512 -p IOWeight=20 --working-directory="$PWD" env TMPDIR="$TMPDIR" CARGO_TARGET_DIR="$TMPDIR/target" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --offline --locked --no-default-features -j2 --lib source_authorization_sync -- --nocapture
```

RED sequence: the public `IndexManager` idle contract failed before the wait change. Extending it with eight unrelated bodies, actual watcher edit/delete and a second process exposed 1,259,399 logical startup read bytes against a 1 MiB fixture ceiling. The first restart probe opened the second process while the first was alive; final test requires the editing process to exit before reopening. Separately, a real loopback replication cycle read 1,061,223 bytes on a second unchanged poll for a 500,000-byte body. The configured replication scope is just the documentation directory, every five seconds after successful peer status, not the whole index.

GREEN replication: 24,819 logical bytes on the same thread and scenario (97.7% fewer); all ten `remote_index::tests` passed, including extraction replacement with unchanged size/mtime, revocation with no SQLite change and restored access. The reader checks authorization and ledger membership on every poll. Only a matching Unix file identity and unchanged SQLite `data_version` on the same connection permit skipping a previously accepted body. Any source commit, changed inode, remote epoch reset, error, restart or missing receipt forces revalidation. There is no cross-poll transaction. The cost still scales with selected paths, and an unrelated source commit can force a selected-root body pass. Other platforms keep the conservative path.

Both active readers run `multi_cloud.py` with explicit 512 MiB and 64 MiB cache budgets, respectively. Neither had an open database file at observation. The latter was running an unlinked Python executable. These are observations only.

GREEN native: the worker waits at most the ordinary 30-second maintenance tick when overdue, interruptible by edits. An idle SQLite handle avoids repeated last-close WAL recovery between operations, without holding a transaction. SQLite auto-checkpoint remains enabled. A true cold start can still recover outstanding WAL frames. No cache eviction was forced.

| Isolated stage | Logical read bytes | Logical write bytes | Storage read bytes | Write bytes charged |
|---|---:|---:|---:|---:|
| Open seeded database | 107473 | 93 | 0 | 36864 |
| Idle 500 ms (169 µs CPU) | 108 | 0 | 0 | 0 |
| Edit with detection query | 312242 | 53940 | 0 | 69632 |
| Delete with detection query | 254713 | 58027 | 0 | 86016 |
| Restart after process exit | 190387 | 363 | 0 | 32768 |
| Individual literal query | 45268–127188 | 0 | 0 | 0 |

Seven path-set comparisons with `rg -Fl --no-config` matched. The unchanged eight files total 1,966,080 source bytes; generation stayed zero. The test ceiling applies to this corpus, not an arbitrary production WAL or broad search. No production service was started. The idle RED measured IO only, not CPU; before/after CPU savings on the stopped native service are unknown.
