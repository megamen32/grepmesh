# Federated search sources

`federated_search` skips optional sources that are not configured. A source is
not enabled merely because a similarly named service happens to be running.

| Source | Capability | Default | Configuration | Transport |
| --- | --- | --- | --- | --- |
| `files` | Search and read | on | GrepMesh's local/mesh index | GrepMesh MCP |
| `transcripts` | Search and read | on when its transcript store is configured | transcript store environment | local |
| `hindsight` | Search | on when `GREPMESH_HINDSIGHT_API_URL` or `GREPMESH_HINDSIGHT_BANK_URL` is configured | Hindsight environment | HTTP |
| `github` | Search and read | on when its GitHub configuration is present | GitHub environment | HTTP |
| `spacedrive` | Search | **off unless `GREPMESH_SPACEDRIVE_BIN` is set** | absolute path to the installed Spacedrive `sd` CLI (nightly or beta) | child process, MCP over stdio |

## Spacedrive

Start the selected Spacedrive daemon before GrepMesh:

```sh
sd start
export GREPMESH_SPACEDRIVE_BIN=/path/to/sd
```

GrepMesh starts a bounded `sd mcp` child for each selected query, performs the
MCP initialize handshake, and calls `search.files` with:

```json
{"input":{"query":"words to find"}}
```

The adapter uses stdio rather than Spacedrive's HTTP agent-access endpoint.
The HTTP endpoint is for a scoped, expiring grant and exposes the grant tools
(`search`, `grep`, `read`, and so on), not the library operation
`search.files`. The local `sd mcp` route is therefore the documented route for
searching the selected Spacedrive library. It runs as the GrepMesh service user,
so configure the same Spacedrive data directory/library that the user can
access; GrepMesh does not start the daemon or change Spacedrive data.

Only `search.files` results are imported. Each hit keeps its Spacedrive file ID
and `sd_path` in the locator so a consumer can distinguish the federated result
from a GrepMesh-owned path. The adapter's source deadline is capped at four
seconds and a timed-out child is killed and reaped.
