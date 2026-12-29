# Port of the unfinished console branch (2026-12-29)

The branch `leftover/1798538601-grepmesh-console-speed-20261110-d7f53015`
(November 2026) held an unfinished web-console change. It was written for a
console that asks the GPT Admin Hub about every browser user while a search
runs. GrepMesh no longer works that way: it stays standalone, with its own
owner login, roots and MCP grants (ADR 0001). So most of the branch was either
already redone in main or must not come back.

| Part of the branch | Where it is now |
|---|---|
| Browser identity check | main: `OwnerLogin` in `src/console.rs`, a local login verifier and one owner. The Hub session/profile broker (`src/gptadmin.rs` `BrowserTaskClient`, `GREPMESH_BROWSER_HUB_URL`) is **not needed**: it would make GrepMesh depend on GPT Admin at query time. |
| Search jobs owned by their user, with expiry | main: with the owner login on, the console uses its own job store (`.grepmesh-jobs-personal`, `src/server.rs`), separate from the store shared with peers and MCP grants. Jobs expire (`search_job_ttl_ms`) and are capped at 256. Per-user ownership records keyed by a Hub fingerprint are **not needed**: there is one console user, the owner. |
| Opaque preview handles | main: random `preview_id`, five-minute TTL, bounded count, host and source host kept per handle. |
| Exact read for the indexed-match preview | main: the preview always runs `read_text` again, a snippet does not grant a read. |
| Refusal of forged browser metadata | main: `reject_browser_metadata` on search, status, events, browse and preview; a key present with `null` is refused too. |
| Recheck of the login while results stream | main rechecks before every event and while waiting. **Missing, ported in this PR:** a briefly unreachable verifier ended the search with "authorization failed". Now it holds the stream (no result is sent) and ends it only after 5 unavailable answers in a row; a refused login still ends it at once (`src/console_stream.rs`). |
| Delegated read roots, symlink checks against Hub roots | **Not needed**: no Hub-delegated roots. The owner roots in main are local configuration (`GREPMESH_OWNER_ROOTS`). |
| Hidden settings/backup and search-only locations in the UI for Hub profiles | **Not needed**: there are no restricted browser profiles; the owner sees everything. |
| Every host stops at the job's result limit | **Missing, ported in the per-host limit PR** (`fix/search-host-limit`). |
| Separate cloud bridge timeout (75 s) | main: `cloud_timeout_ms`. |
| Clearer cloud bridge errors | **Not needed**: they named the signed GPT Admin bridge. |
| SSE and response bounds raised to 16 MiB for Hub tasks | **Not needed**: Hub task transport only. |
| Accept owner-scoped GPT Admin task handles | **Not needed**: GPT Admin task handles only. |
| A cancelled search stops reading | main: PR #203. |
| `tests/browser_authority.rs` against a mock Hub | main has its own `tests/browser_authority.rs` for the owner login; the Hub mock is not needed. |
