# Incremental search

Search returns available indexed hits and, while work remains, a `job_id`,
`cursor`, `partial: true` and `next_poll_after_ms`. Poll `search_status` with
that job ID and cursor until the job finishes, retaining results from each
page. A host publishes its index before its fresh ripgrep hits; a later host
can contribute after those hits, and its results are appended so a cursor
never moves backwards. Host failures remain visible in `host_status`.

The foreground index budget is `limits.search_budget_ms`; the independent
background ripgrep deadline is `limits.search_live_lane_timeout_ms`. A client
that sends an MCP `progressToken` may also receive best-effort
[progress notifications](https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/progress).
Polling works without notifications.

[MCP Tasks](https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/tasks)
are a possible future transport. They are experimental and client/hub
forwarding has not been established, so GrepMesh does not depend on them.

## Avoid reading already answered files

On Linux, an ordinary unscoped-by-glob ASCII literal search (including the
exact-text lane of ranked search) first asks FTS for its body matches. The
database walks the FTS postings once for the legacy and shared-body maps.
A completed body pass can rule out live byte matches even if the separate
filename pass is truncated. Ranked conjunctions omit literal substrings
already implied by a longer phrase (for example, `write` in `paced_write`);
the terms used for scoring do not change.

Each interactive local SQLite page can stop at its time budget or about
64 MiB in SQLite page-cache misses. Limits are cooperative: one SQLite
operation can finish before the next check. A planned stop preserves hits
and marks them `truncated`; database failures are still reported as partial.
On Linux, local ripgrep children share a roughly 1 GiB read allowance per
search, including short batches and the server's reads for match context.
Before opening file contents for context, the server reserves the exact
opened file's size plus one bounded growth-probe byte. A failed reservation
retains the known matching line and reports partial coverage. The allowance
charges the children by sampling (`rchar`, with mmap disabled), so in-flight
child reads can overshoot; it is not a block-device quota. If a counter cannot
be sampled, local ripgrep scans stop and report partial coverage rather than
treat those reads as zero. Other platforms bound context reads by the same
allowance and retain the existing ripgrep time and output limits.
Neither allowance limits remote index or peer reads.

The live lane searches recently changed files independently. Ripgrep starts
listing eligible paths without waiting for the index or reading file contents.
Once a local root's exact index query completes, a matching fingerprint for
an extracted plain-text body **in the same read snapshot** plus no FTS
candidate proves that a body need not be opened again. Metadata-only and
older rows without extraction provenance cannot prove a negative. New,
changed, non-plain-text and possible matching files go to ripgrep in
bounded batches of file descriptors opened beneath the authorized root. Hits
are available through the existing job cursor. Secret files
are not treated as indexed text, and keep their live-only redaction rules.

An unavailable or incomplete index cannot prove a negative; that root
still gets a live tree scan. Short literals, regular expressions,
case-insensitive literals, and searches with path globs keep their existing
live path. If Linux cannot use `openat2` to pin an otherwise eligible root,
the search falls back to its ordinary live tree scan for that root on
capability errors. Both paths use the same live deadline. If the live work cannot finish, the host reports incomplete coverage or
marks a budget-limited result `truncated`.

## Legacy body provenance

The existing paced index maintenance worker checks a small keyset window
of legacy version rows every five seconds. It only promotes a small, raw
text file when its stable source bytes match the existing FTS body and the
version is still current. No FTS rebuild, corpus-wide sampling query, or
metadata-only trust is used. It saves progress with the stamp updates and
leaves larger, changed, excluded or unverifiable files to normal indexing.

## One live index and the archive

\`limits.live_or_cloud\` replaces the second index settings. Set \`archive\`
to the name of an existing signed archive route on a Unix source host
with an owner connection. Leave it null (the default) to keep all
eligible files live. No new archive is created by enabling handover.

Recent files (7 days by default) and files in \`live_folders\` stay live.
The default \`cloud_folders\` recognize backups, copies, releases, tools
and build output; other files become candidates after 180 days. Main
checkouts and Git worktrees, notes, settings, and program state stay live
unless a cloud folder or an old-copy name identifies a copy. Both ages
and both glob lists are machine settings. Lists replace their defaults
when supplied. Existing index/search exclusions still apply.

Age or a folder name alone never removes a file from FTS. A bounded
background probe verifies the searchable archive's original host, path
and content hash, and compares that hash with the current raw file bytes.
The live row is removed atomically with recording the confirmed filesystem
version. Missing, inaccessible, extracted-only or mismatched copies stay
live. After an edit, the ordinary file event indexes the new version;
ripgrep also checks the version before excluding it. The handover ledger
is capped at 4,096 paths per host; at capacity, further files stay live.
Removing or changing the route or rule clears incompatible entries and
requests normal index recovery.

An ordinary authenticated search asks both sources, returns live hits
first, and labels historical hits with \`archive: true\` and
\`archive_age_ms\` (time since the snapshot, omitted when unknown). An
explicit foreground-only \`wait_ms: 0\` keeps its short live-only default.
The archive's existing ACL still applies, so enable handover only where
the intended readers can search the archive. The configured archive
should retain handed-off versions; transport failures are reported in
search coverage.
