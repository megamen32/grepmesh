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
`search`. For an HTTP MCP source, `mcp_client::call_tool` does the transport.
An adapter can override `default_on` to make its default depend on availability.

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
| `spacedrive` | `GREPMESH_SPACEDRIVE_BIN` (absolute path to the nightly/beta `sd` CLI) |

## Spacedrive

Spacedrive is private: GrepMesh needs `GREPMESH_OWNER_KEY` (32 characters or
more), and the caller sends it as `Authorization: Bearer`. Without it the source
answers `owner_only`. Setting `GREPMESH_SPACEDRIVE_BIN` to an absolute path
adds it to the owner's default federated searches. When unset, it is not
searched by default. Start the daemon and select the library as the same
user that runs GrepMesh:

```sh
/path/to/sd start
/path/to/sd library switch --name "My Library"
export GREPMESH_SPACEDRIVE_BIN=/path/to/sd
```

For a new test library, `sd start --no-default-sources` leaves broad roots
unindexed. Track just the test directory with `sd sources track /path/to/test`.

The adapter uses the documented local `sd mcp` child over stdio. It performs
the MCP initialize handshake and calls `search.files`. For example, an owner
can call `federated_search` with:

```json
{"query":"invoice","sources":["spacedrive"]}
```

The Linux nightly (`2.0.0-beta.1`, `628114d17c17`) requires more than the
query-only example in the Spacedrive MCP docs. GrepMesh sends the query plus
library scope, normal search mode, empty filters, relevance sorting, and
first-page pagination bounded by the requested GrepMesh limit.

The HTTP agent-access endpoint was not selected: it is for a scoped, expiring
grant and exposes the grant tools (`search`, `grep`, `read`, and so on), not
the library operation `search.files`. The local `sd mcp` route is the
appropriate route for the selected Spacedrive library. GrepMesh runs it as
the service user and does not start the daemon or modify Spacedrive data.

Only `search.files` results are imported. Each hit keeps the Spacedrive file
ID and `sd_path` in its locator. The source has its own four-second budget;
the deadline covers the handshake and the search. Each response line is limited
to 4 MiB; the child is killed after its answer or at the deadline.
