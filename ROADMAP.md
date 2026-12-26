# GrepMesh index roadmap — 2026-12-25

## Deferred optimizations

- Measure queue latency separately for notification, durable commit, extraction, FTS commit and search. Compare cold disk and steady state before tuning SQLite or host limits again.
- Reduce contention between missing-path cleanup, FTS segment merges, WAL checkpoints and interactive writes. Preserve the single writer and crash guarantees. Track WAL peak, reader age, disk pressure and write amplification.
- Measure fairness under mixed worktree, database, temporary-file and ordinary edit bursts. Tune page sizes and recovery pacing only against a repeatable regression.
- Measure scan throughput and resource pressure over a seven-day generation, including inaccessible roots and remounts. Keep existing search available throughout.
- Benchmark batch OCR placement, latency and byte limits against individual execution. Preserve per-item retries and attribution.

## Deferred measurements and open evidence

- Compare a sustained 24-hour run with the baseline: hit rate, p50/p95/p99, throughput, CPU, peak memory, disk I/O, WAL, queue age and recovery after controlled restarts. Earlier interrupted runs do not establish acceptance.
- Historical OCR failures: 13 matching readable images lacked a correlated error in retained logs. Capture future failure reasons by version without resetting the ledger or resubmitting old jobs.
- Track changes during the interval between a filesystem notification and its first durable commit separately from replay of already committed events. Restart reconciliation covers this gap; a bounded recovery time under load remains unmeasured.

Loss of a committed event, missing searchable text after processing, stale replacements, access failures and destructive cleanup are correctness issues. Fix reproducible cases separately from performance tuning.

## Deferred transport work

- Repeat a lost search start on plain HTTP routes too. `mesh-core` turns a 502, 503, 504 or timeout of `PeerTransport::call_remote_direct` into text, so `peer_poll::lost_on_the_way` recognises such losses only on meshd routes. It needs a typed error from `mesh-core` that keeps the redaction.
