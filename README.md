# GrepMesh

[Philosophy](docs/PHILOSOPHY.md) · [Docs](docs/CLIENTS.md) · [Multi-machine setup](docs/MESH.md) · [Verification](docs/VERIFICATION.md)

![GrepMesh remote search](docs/screenshots/hero.png)

GrepMesh gives an MCP client one local endpoint for searching configured files and reachable peers, then reading the exact matching file.

## What it does

- Uses one `search` tool for file names and indexed content across configured local roots and mesh peers (`search_text` remains a compatibility alias).
- Builds a local persistent FTS index on every node by default; `hosts: "*"` is the logical cross-machine index.
- Uses Firecrawl AnyDoc locally to index Word, PowerPoint, Excel, OpenDocument, RTF, EPUB, CSV, and text-based PDF files as Markdown.
- Uses native Rust OAR-OCR locally for images and scanned-PDF fallback. JPEG/JPG, PNG, WebP, TIFF/TIF and every image format supported by the Rust `image` decoder are eligible; the default bilingual pipeline uses a PP-OCRv6 tiny detector with a PP-OCRv5 Eastern-Slavic recognizer for Russian + English.
- Finds files by path with `find_paths`.
- Reads a selected file with `read_text`.
- Returns ready matches immediately and lets clients poll a longer search with `search_status`.
- Uses practical local roots and lightweight defaults; additional exclusions and transport controls are opt-in.

## Install

**Linux or macOS** (Linux x86_64; macOS arm64 or x86_64):

```bash
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

**Windows x86_64** (PowerShell):

```powershell
irm https://raw.githubusercontent.com/megamen32/grepmesh/main/install.ps1 | iex
```

The installers download the matching GitHub release asset, install and start
`grepmesh-mcp`, and create a local configuration if one does not already exist.
They require a matching release asset; see the [verification notes](docs/VERIFICATION.md)
for the checked-in installer and release checks.

## Get started in under a minute

1. Run the installer for your platform. It starts the local MCP endpoint at `http://127.0.0.1:9419/mcp`.
   Loopback is the default; peer bearer authentication is opt-in via `peer_auth_token_env`. GPTAdmin tunnels do not require a second GrepMesh auth layer.
2. Add that URL to your MCP client using the exact [OpenCode, Codex, or Hermes configuration](docs/CLIENTS.md).
3. Ask the client to search; GrepMesh indexes the configured roots locally and searches them immediately. To search more machines, install it on each node; `hosts: "*"` fans the same query across every reachable node without centralizing the documents.

## Browse in the local console

Open `http://127.0.0.1:9419/ui/` in a browser on the machine running GrepMesh.
The console is available only on its loopback listener. Its Finder-style list
shows configured hosts and roots, with bookmarks stored in your browser.
The visible path segments navigate between folders; column headings sort by
name, size, modification date, or creation date. Unsupported creation dates
remain empty rather than being substituted with modification dates. Directory
sizes are not recursively calculated.

Host information includes indexing state, configured roots, the current scan
directory when available, and the combined SQLite database/WAL/SHM size. Older
peers may not provide all of these fields. Refreshing status does not rescan
roots or write telemetry.

Search history records the query, completion state, overall duration and each
host's duration and result count. It is stored privately in
`.grepmesh-jobs/telemetry.json` under the configured primary root, including
failed searches, and survives restarts. History is bounded to 500 completed
searches, 30 days, and 2 MiB; query text is capped at 512 characters. Only search
completion writes history. The loopback APIs are `GET /api/host-status` and
`GET /api/telemetry`; browsing continues to use `POST /api/browse`.

## Discover peers through GPTAdmin

Set `gptadmin_topology_url` to your Hub's `/mcp-relay/grepmesh` URL and
`gptadmin_token_env` to the environment variable containing its bearer token
(default `GPTADMIN_GREPMESH_TOKEN`). You may also configure `/mcp-relay/agents`
directly. The topology projection is augmented with that existing agent registry,
including when an older projection is empty; no second registration service is
required. A valid projection remains usable if the registry is unavailable.

Online GrepMesh child MCPs are probed through their existing `/server/.../mcp`
paths using a local-only request (`hosts: "local"`, `hop_count: 1`). The returned
host ID deduplicates aliases and excludes this node. Offline and failed children
are not promoted to healthy. Each online child probe has a six-second deadline;
the total discovery budget scales with the number of candidates, capped at eight
probes and fifty seconds. Partial discovery retains configured peers.

Known direct peer routes stay preferred. Discovered `gptadmin_relay_url` routes
provide a fallback on connection failure, or the primary route when no direct
address is known. Hub calls use `gptadmin_token_env`, independently of
`peer_auth_token_env`; cached topology contains URLs, never tokens. Relay paths
are resolved against the configured Hub origin, and Hub requests do not follow
redirects. Registry discovery reuses `topology_ttl_ms` and `topology_cache_path`.

Use a dedicated managed Hub credential for this path. The production fleet
profile permits only GrepMesh's `search`, legacy `search_text`, `find_paths`,
`read_text`, `list_locations`, `list_directory`, and `search_status` tools. Do
not copy a Hub owner/control token into node configuration. On systemd hosts,
keep the credential in root-owned `/etc/grepmesh-mcp/gptadmin.env`; the unit
manager reads it through `EnvironmentFile`. The effective service user must
own `/var/lib/grepmesh-mcp`, otherwise cache writes fail and the node falls
back to its static peers.

Roaming laptops should bind only to loopback, register that local endpoint as
a GPTAdmin child MCP, and leave `peers` empty. Fixed Linux nodes may retain
direct LAN peers for the other fixed nodes; roaming and remote nodes arrive
from the registry and use their authenticated `/server/.../mcp` relay routes.

Codex clients that run with `approval_policy = "never"` must explicitly trust
this read-only MCP or every call is rejected before it reaches GrepMesh:

```toml
[mcp_servers.grepmesh]
url = "http://127.0.0.1:9419/mcp"
default_tools_approval_mode = "approve"
enabled_tools = ["search", "search_text", "find_paths", "read_text", "list_locations", "list_directory", "search_status"]
```

Keep that allow-list read-only. A fresh Codex process is required after adding
or changing an MCP registration because an already-open chat retains its tool
snapshot.

## Defaults and optional security controls

See [project philosophy](docs/PHILOSOPHY.md).

GrepMesh is optimized for a comfortable local-first default. It does not silently hide files such as SSH configuration, key files, credential files, or other user data from search. If a path is inside a configured root and the GrepMesh process can read it, it is searchable.

The built-in exclusions are operational rather than security policy: dependency/build/cache trees and dynamic pseudo-filesystems such as `/proc`, `/sys`, `/dev`, and `/run` are skipped because indexing them is noisy, expensive, or unstable. Add any organization-specific exclusions explicitly with `exclude_globs`. Peer bearer authentication is also opt-in through `peer_auth_token_env`.

## Image OCR

Image OCR is enabled by default because the bilingual model set is small. GrepMesh uses OAR-OCR with automatic model download and caches models under OAR-OCR's normal cache (`~/.oar` unless `OAR_HOME` is set). The default pipeline is `pp-ocrv6_tiny_det.onnx` + `eslav_pp-ocrv5_mobile_rec.onnx` + `ppocrv5_eslav_dict.txt`; the Eastern-Slavic dictionary contains both Latin and Cyrillic characters.

For PDFs, AnyDoc remains the fast first path. If the extracted text layer contains fewer than 64 alphanumeric characters, GrepMesh renders pages with `pdftoppm` and runs OCR instead. The default cap is 200 pages at 180 DPI and can be changed under `ocr` settings.

Extracted document, OCR, and STT bodies are cached persistently by file size and modification time. Watcher reconciliations reuse unchanged content instead of rerunning AnyDoc, OCR, or remote transcription. Incremental watcher updates remain immediate; full reconciliations are only a safety sweep and run at most once per `limits.full_rebuild_min_interval_ms` (seven days by default). The last successful pass is stored in the host's SQLite index, so restarts do not bypass the limit. Set a different value in each host's own config only when its storage or reconciliation requirements justify the extra work.

Persistent indexing is enabled by default. A relay-only node that should search
locally with ripgrep must set top-level `"index_enabled": false`; omitting
`index_path` or setting it to `null` selects the default SQLite path and does
not disable indexing.

OCR is an optional compile-time feature. Normal Linux and Apple-silicon release builds keep it enabled. The Intel macOS release uses `--no-default-features --features ocr` and bundles a compatible CPU ONNX Runtime; local speech transcription is disabled in that build.

Each host also controls hot-directory protection under `limits.index_activity`. GrepMesh counts watcher events and changed bytes per top-level directory during `window_ms`. Crossing either threshold marks that directory hot for `hot_cooldown_ms`, switches updates to filename/size/time metadata only, and suppresses repeated writes for `hot_debounce_ms`. `metadata_only_globs` and `exclude_globs` provide manual per-host policy. Cache, log, build, target, and temporary directories are excluded by default. Current counters and hot state are returned in `index_directory_activity` with host status.

## Optional media transcription

Audio/video indexing is opt-in and supports two backends. `backend: "remote"` sends the media file to an OpenAI-compatible `/v1/audio/transcriptions` endpoint using a bearer token read from `api_key_env`; `backend: "auto"` or `"parakeet"` keeps transcription fully local with Parakeet-TDT-0.6B-v3 int8 via sherpa-onnx.

For local STT, GrepMesh downloads the model into `~/.cache/grepmesh/models/` on first media transcription when `auto_download` is enabled. For remote STT, the URL belongs in `remote_base_url` and the secret stays outside JSON/config in the environment variable named by `api_key_env` (default `GREPMESH_STT_API_KEY`). In either mode the resulting transcript is indexed into the local FTS.

### OCR and transcription size settings

Set byte counts in `config.json` or on the local Console Settings page.
Restart GrepMesh to apply changes. Existing explicit values are preserved.

| Setting | Default | Applies to |
| --- | ---: | --- |
| `ocr.max_input_bytes` | 512 MiB | Outgoing OCR peer input and decoded mesh-core task input for OCR and STT |
| `ocr.max_response_bytes` | 64 MiB | HTTP OCR/Whisper responses and decoded mesh task results |
| `compute.max_payload_bytes` | 512 MiB | Input accepted by the OCR compute worker |
| `ocr.max_image_bytes` | 512 MiB | OCR image/PDF source files. Set to 0 for no source-file limit |
| `stt.max_media_bytes` | 8 GiB | STT source media. Set to 0 for no source-file limit |

Mesh STT embeds Base64 audio in the task JSON, so the raw audio budget is
roughly three quarters of `ocr.max_input_bytes`. The mesh-core service
also applies its own `task_max_input_bytes` and may have a smaller reply
limit, depending on the installed version. If a mesh attempt exceeds its
budget, GrepMesh reports the limit and continues through the available
OCR or STT fallback. The selected fallback still has its own source-file
policy and may be limited by its provider.

## Documentation

- [Agent connections](docs/CLIENTS.md) — OpenCode, Codex, and Hermes configuration.
- [Multi-machine setup](docs/MESH.md) — roots, peers, routing, and optional tunnel fallback.
- [Verification notes](docs/VERIFICATION.md) — checked-in test and release evidence, plus limits.

GrepMesh searches only configured roots and reachable peers. It is licensed under [MIT](LICENSE).

### Federated source search

Use the existing authenticated owner MCP endpoint (`/mcp/full`). Call
`federated_sources` to discover capabilities and `federated_search` to opt in.
The ordinary `search` tool keeps its file-search behavior.

```json
{
  "query": "consumer readback",
  "sources": ["transcripts", "files"],
  "file_hosts": "local",
  "budget_ms": 1500,
  "source_budget_ms": {"transcripts": 1000},
  "limit": 20
}
```

Omitting `sources` selects every adapter. Choose `transcripts` and `files`
with `file_hosts: "local"` for offline search. Results carry a source, stable
identity, bounded snippet, RRF score and native locator. Source timestamps
are optional and retain their original representation. Per-source status
reports partial coverage, truncation, timeout, errors and unknown IDs.
Read capability means the locator can be opened using the source's native
reader. The federated tools expose search and discovery.

| Source | Backend and configuration |
| --- | --- |
| `transcripts` | Uses local ripgrep to search literal phrases in Codex and Claude user/assistant messages, newest paths first. Defaults to `~/.codex/sessions`, `~/.claude/projects` and `~/.agent-herder/transcripts` for the process user. Set `GREPMESH_TRANSCRIPT_ROOTS` to a platform-separated path list (colon on Unix), including project-local Herder export directories as needed. A large archive can return partial results at the deadline. |
| `files` | Uses the existing owner search, including live ripgrep and shared indexes. Accepts `file_hosts` and `file_roots`. Open returned locators with `read_text`. |
| `hindsight` | Filters memory text and context in an existing Hindsight bank through its read-only list API, without model inference. Set `GREPMESH_HINDSIGHT_BANK_URL` to the full bank URL ending in `/v1/default/banks/<bank>` and provide `GREPMESH_HINDSIGHT_TOKEN` when required. |
| `github` | Searches repositories, issues and pull requests through GitHub REST. Set `GREPMESH_GITHUB_TOKEN` for the owner's private results and authenticated quota. Without a token, GitHub returns public results. Successful searches are cached in memory for one minute per query and endpoint. Rate-limit responses suspend cache misses until the reset or retry time. |
