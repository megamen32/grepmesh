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
