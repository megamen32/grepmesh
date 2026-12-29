# Search sources

GrepMesh searches many sources through one interface: the MCP tools
`federated_sources` and `federated_search`, and «Где искать» in the web console.
Files are a source like any other. The core and the console know a source only
by what it declares; neither branches on a source id.

## Add a source

Write one file, `src/federation/adapters/<name>.rs`. `build.rs` registers every
file in that directory. It exports:

- `SOURCE`: id, label, description, `default_on` (searched when the caller names
  no sources), `budget_ms` (its own deadline), `setup` (how to switch it on) and
  `connect`;
- an implementation of `SourceAdapter`: `capabilities`, `configured`, `search`.

Keep request building and response mapping pure and unit-tested; do I/O only in
`search`. For a source that is itself an MCP server, `mcp_client::call_tool` does
the transport.

## Capabilities

The list with meanings lives in `src/federation/capabilities.rs`; adding one is
one line there. Three change what the core or the console does:

- `private`: searched only with the owner's own access, otherwise the state is
  `owner_only`;
- `preview`: the console uses its streaming file search and file preview;
- `search`: without it the source is listed but never asked.

`external` marks sources that send the query outside the owner's servers; keep
them `default_on: false` when the query may be sensitive. Callers filter with
`require`, for example `{"query":"…","require":["semantic"]}`. When a declared
capability does not work for a query, the adapter names it in `degraded`.

## Settings

| Source | Environment |
| --- | --- |
| `files` | none |
| `github` | `GREPMESH_GITHUB_TOKEN`, `GREPMESH_GITHUB_SCOPE` (optional) |
| `hindsight` | `GREPMESH_HINDSIGHT_API_URL`, `GREPMESH_HINDSIGHT_TOKEN` |
| `herder` | `GREPMESH_HERDER_MCP_URL`, `GREPMESH_HERDER_TOKEN` |
| `keenable` | `GREPMESH_KEENABLE_API_KEY` (optional, works without) |
| `transcripts` | `GREPMESH_TRANSCRIPT_ROOTS` (optional) |
| `userio` | `GREPMESH_USERIO_MCP_URL`, `GREPMESH_USERIO_TOKEN` |

The `cloud` source is configured in `cloud_index.remotes` with rclone paths.
It uses the same incremental content cache for `federated_search`, the console
API, and the `--cloud-search` command-line adapter. `cloud_roots` narrows a
federated query to one configured remote folder.
