# GrepMesh: console, peers and indexing

## Questions available from each client

This table is derived from the current MCP registry (`src/server.rs`) and the
console request code (`web/console.js`). The CLI keeps its original
`grepmesh <query>` form and also exposes every MCP question through
`grepmesh tool <name> --args '<JSON object>'`; it sends the same JSON-RPC
`tools/call` request and prints the server response.

| Question | Console | CLI | MCP |
| --- | --- | --- | --- |
| Ranked or literal content search, with hosts, roots, globs, limits and partial results | `/api/search` and source search | `grepmesh <query>` or `grepmesh tool search --args …` | `search` |
| Continue or cancel a partial search | `/api/search/events` | `grepmesh tool search_status --args …` | `search_status` |
| Find matching file paths | browse/search APIs | `grepmesh tool find_paths --args …` | `find_paths` |
| Read a bounded text range | file preview | `grepmesh tool read_text --args …` | `read_text` |
| List configured locations | catalog/sidebar | `grepmesh tool list_locations --args …` | `list_locations` |
| List a directory | `/api/browse` | `grepmesh tool list_directory --args …` | `list_directory` |
| Find duplicate files | gap: no console control | `grepmesh tool find_duplicates --args …` | `find_duplicates` |
| Explain disk usage and cloud-disk snapshots | gap: no console control | `grepmesh tool disk_usage --args …` | `disk_usage` |
| Host/search status | `/api/catalog`, `/api/host-status` | `grepmesh tool search_status --args …` or the console APIs | `search_status` |
| Choose external sources and search them | `/api/sources`, `/api/federated/search` | `grepmesh tool federated_sources --args …` / `federated_search` | `federated_sources` / `federated_search` |
| OCR extraction and compute status | gap: no console control | `grepmesh tool ocr_extract --args …` / `compute_status` | `ocr_extract` / `compute_status` |

The two console gaps are deliberate: duplicate scanning, disk-usage reports,
OCR, and compute inspection are operational questions without a small existing
console interaction. They remain available through the CLI and MCP.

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

See [project philosophy](PHILOSOPHY.md).

GrepMesh is optimized for a comfortable local-first default. It does not silently hide files such as SSH configuration, key files, credential files, or other user data from search. If a path is inside a configured root and the GrepMesh process can read it, it is searchable.

The built-in exclusions are operational rather than security policy: dependency/build/cache trees and dynamic pseudo-filesystems such as `/proc`, `/sys`, `/dev`, and `/run` are skipped because indexing them is noisy, expensive, or unstable. Add any organization-specific exclusions explicitly with `exclude_globs`. Peer bearer authentication is also opt-in through `peer_auth_token_env`.

### Finding where a password is written

Type the password (or any other string) into the ordinary search. Credential files (`.env`, keys, `*secret*` and the like) stay out of the index, but the live scan reads them. There a hit gives only the place and the setting's name, for example `DB_PASS=[REDACTED]`, without neighbouring lines, and only when the whole value was typed: parts of a value and regular expressions find nothing in such files, so a value cannot be guessed piece by piece (a run of 8 or more letters and digits between punctuation counts as a value of its own). `limits.search_live_exclude_globs` still keeps a path out of the live scan too. The live scan first checks recently changed files. For an ordinary literal query on Linux, a completed index query can also rule out unchanged plain-text files, so only the remaining files need to be opened. Without that index coverage, the live scan still searches the tree. Live-only searches prioritize settings files and the first three levels before going deeper. Poll a running search to collect later hits. `limits.search_live_threads` (2) is the number of threads of one ripgrep process; up to four live lanes run at once per search. A Linux inventory lane can run \`rg --files\` alongside one batch reader, so at most eight ripgrep processes run per search. More threads help only when the service may use more processor time: under a limit of two processors, 16 threads found the same files as 2 on a home of 1.8 million files.

Every hit names its machine when several machines answered. `old_copy: true` marks a path that looks like a kept copy (`*.bak*`, `*.before-*`, dated folders); such rows come last on a page. `limit` may go up to 1000 when every place matters.

Files that only root may read need the separate root service, because GrepMesh itself runs as an ordinary user. It answers only whole values of at least 8 characters, and only with places. `deploy/places/` has the unit and example settings; point `limits.search_places_socket` at its socket. With `kubernetes` set it also searches Secrets, ConfigMaps and workload settings (`k8s://namespace/kind/name/...`). Only callers with verified read roots get its places. Without the service, or while it is down, the search works and says that root-only files were not searched. It needs `rg` on its `PATH` or beside its own program (a copy that only root can change); without it the host answers `live rg unavailable: ripgrep missing`.

The typed text is not written to telemetry or search history (only its length is) and is not passed to `rg` in its arguments.

Optionally, `redaction.known_secrets_file` names a file with fingerprints of known secrets, as written by `leakwatch fingerprint` (it holds no values). A known secret in any output is then shown by name: `[REDACTED:name]`. Copy the file over whenever it suits; it is read again within half a minute of a change. Without the file, or with a broken one, search works as usual.

### Partial answers while a search runs

A client that accepts `text/event-stream` and sends `_meta.progressToken` with a `search` call gets one stream: a `notifications/progress` for each batch of new places (readable in `message`, complete in `_meta["grepmesh/partial"]`), then the normal response with everything found. It stays open until all machines are done, at most 45 seconds or a longer `wait_ms`. `wait_ms: 0` turns it off. Other clients keep the `job_id` and `search_status` polling, and clients with the MCP tasks extension get a task.

Without `wait_ms` a search answers with the first indexed hit, or after 20 seconds if nothing is found yet. `state: running` means it is not finished, even when `results` is empty: call `search_status` with the `job_id` and `cursor` until the state changes. A page ends early when it would get too big, and the rest comes with the next `cursor`, also when the search is already finished: go on until no `cursor` is returned. `search_status` with the `job_id` and `cancel: true` (or `tasks/cancel`) ends a search and its scans on every machine; what it has found stays readable. Of a very long line only the part near the match is shown, with secrets masked; `read_text` has the rest.

The beginning that all keys of one kind share (`gptk_`, `ghp_`, `sk-ant-`, `AKIA` and so on, listed in `src/secret_search.rs`) may be typed alone, also for credential files: the answer shows where such keys stand, not the keys.

## Finding what fills a disk

The search index skips `node_modules`, build output and caches, and those are often the biggest folders. So disk usage has its own small snapshot: `grepmesh-mcp --config … --disk-usage-scan` measures each filesystem in `disk_usage.roots` and saves every folder and file from 1 MiB up. The `disk_usage` tool only reads that file.

- `disk_usage {host}`: rubbish candidates grouped by kind (build output, installed packages, caches, old copies, archives, logs, git worktrees), unchanged for `idle_days` (7).
- `disk_usage {host, path}`: the biggest children of a folder, like GDU. A fresh snapshot returns at most `limit` children and a `next_cursor` when more remain; send that cursor with the same host and path. If the snapshot changes, start again.
- `disk_usage {host, name}`: files and folders with this text in their name, biggest first; add `path` to look inside one folder.

Fresh local folder pages include filesystem-reported allocated bytes (`st_blocks` in 512-byte units), the number of regular-file directory entries in the subtree, newest modification time and filesystem kind. The count includes small files and counts hard-linked names as separate entries; the existing allocated-space accounting counts hard-linked blocks only once. Shared copy-on-write extents can still be counted more than once. An answer also reports the scan time, age and known coverage gaps. Cloud storage and older snapshots cannot report physical allocated bytes; missing details are `null`, not zero. Old snapshots remain readable but mark folder pagination `legacy_unavailable` until a new scan is saved. Existing first-page access is unchanged, but only owner or trusted-peer credentials can use the new cursor until caller-scoped path authorization is in place.

The scanner writes a separate immutable folder index before atomically switching the snapshot to it. Its maximum size is 1 GiB; if it cannot be built, the previous snapshot stays. This improves folder lookup but does **not** make an interrupted walk resumable. `name` and rubbish-candidate queries are not paged by this cursor.

A worktree is offered only when its branch is merged (squash merges count) or fully pushed, and nothing is uncommitted. Worktrees with unsaved work are listed apart and never enter the total; the same goes for a `trash` folder that contains one. Folders used by a running program, a mount or a unit file are left out. Nothing is ever deleted.

```json
"disk_usage": {"roots": ["/"], "exclude_globs": ["/var/lib/docker"], "pause_io_pressure": 25, "stop_io_pressure": 50}
```

### Equal files and folders

Use \`disk_usage {"host":"local","copies":true}\` for this machine or
\`disk_usage {"host":"*","copies":true}\` to compare connected machines.
Set \`disk_usage.copy_roots\` on each participating machine to the specific
directories whose names disk-usage callers are allowed to see. These must be
under \`disk_usage.roots\`; \`exclude_globs\` still apply. Copy scans are off by
default. They do not change source files or return file contents.

Files and whole folders over 10 MB by default (\`disk_usage.copy_min_bytes\`)
are compared by size, end samples, then full contents. Folder comparison
also checks relative names, small files, and empty subfolders. Hashes are
cached against size and modification time. Check \`partial\` and \`host_status\`
before treating an empty result as proof that no copies exist.

Each group's \`reclaimable_bytes\` is a lower bound for keeping its first
member. Hard links and shared extents do not add reclaimable space; where
private extents cannot be verified, they are not credited. File and folder
groups can overlap, so don't add their byte counts together.

### Cloud disks

Any cloud that [rclone](https://rclone.org/overview/) can reach is added by its rclone name:

```json
"disk_usage": {"roots": ["/"], "remotes": ["yadisk:", "gdrive:photos"], "rclone": "/usr/local/bin/rclone"}
```

The scan lists names, sizes and dates and downloads no content. A big cloud takes hours, so the clouds are listed beside the disks, not before them. Every file is kept, so `name` finds small ones too. Paths look like `yadisk:/photos/2026`. If a listing fails, the previous snapshot stays and the other disks are still measured. rclone runs as the scan's user and needs its config (`rclone config`). Some clouds renew their token during a run, so the unit must be able to write there: add a drop-in with `ReadWritePaths=/home/<user>/.config/rclone`.

Run the scan from `deploy/disk-usage/` (idle IO priority, one disk after another). It pauses while the host is busy, gives up when it is overloaded, and then the previous snapshot stays.

## Search inside the files of a cloud disk

Any [rclone](https://rclone.org/overview/) remote can be searched by content like a machine. Name what to search and a folder for the index; the folder may lie on the same remote or on another one:

```json
"cloud_contents": {
  "disks": [{"remote": "yadisk:", "index": "yadisk:grepmesh-contents", "exclude_globs": ["backups/**"]}],
  "rclone": "/usr/local/bin/rclone"
}
```

Then run `grepmesh-mcp --config … --cloud-contents-update` (`deploy/cloud-contents/` has a nightly unit, idle priority) and restart the server once, so that it reads the setting.

The disk appears as a host named like its remote (`yadisk`) with paths like `yadisk:/documents/a.txt`. In MCP a root of that form is enough: `{"query": "…", "roots": ["yadisk:/documents"]}`. On the command line: `grepmesh --in yadisk:/documents "text"`. In the console, choose the device or one of its folders. A search over all hosts includes it, and its hits arrive after those of the machines. With an owner key only the owner's connections see it. In the default (ranked) mode a line must hold every word of the query.

What the settings mean:

| Setting | Default | Meaning |
| --- | --- | --- |
| `cache_dir` | `/var/lib/grepmesh-mcp/cloud-contents` | downloads during an update, cached index parts between searches |
| `cache_mib` | 512 | bound of that cache; 0 keeps nothing |
| `parallel` | 8 | files moved at once |
| `max_file_mib` | 256 | larger text files and documents are not searched |
| `ocr` | false | read scanned PDFs with this host's `ocr` settings |
| `pause_io_pressure` | 25 | an update waits while the host is this busy with its disks, in percent (`full avg60` in `pressure_file`) |
| `pressure_file` | `/proc/pressure/io` | what counts as busy. On a host that is always busy name the service that must not suffer, for example `/sys/fs/cgroup/system.slice/postgresql.service/io.pressure` |

Both the downloads of an update and the cache lie in `cache_dir`. On a host whose disk is busy point it to a folder in RAM such as `/dev/shm/grepmesh-cloud-contents`: an update needs about 1 GiB there, and after a restart the cache just fills again.

- An update lists the disk and downloads only contents it has not seen. With checksums (Yandex, Google Drive and most others) a renamed, copied or touched file is not downloaded again; without them the date and size decide.
- Read are text and code in UTF-8, PDF and Office documents, and files of an unknown kind up to 1 MiB if they turn out to be text. Not read are archives, media, databases and disk images, files that look like passwords or keys, and the package, build and cache folders that the index of a machine leaves out too. Logs and `tmp` folders are read. A question about a place that is left out gets a `partial` answer that says so.
- Every answer carries a `note` in `host_status`: how old the index is, how many files could not be read (one or two are named, so ask for one folder to see them) and how many are never searched. It is `partial` when something that should have been searched was not: a folder that the cloud did not list, a file not downloaded yet, an index part that did not arrive within 55 seconds.
- The update only adds files to the index folder. Old parts are not deleted. To start anew choose another folder; to switch the search off remove the entry from `disks`.
- One disk needs one updater: do not run updates of the same index on two machines.

## Image OCR

Image OCR is enabled by default because the bilingual model set is small. GrepMesh uses OAR-OCR with automatic model download and caches models under OAR-OCR's normal cache (`~/.oar` unless `OAR_HOME` is set). The default pipeline is `pp-ocrv6_tiny_det.onnx` + `eslav_pp-ocrv5_mobile_rec.onnx` + `ppocrv5_eslav_dict.txt`; the Eastern-Slavic dictionary contains both Latin and Cyrillic characters.

For PDFs, AnyDoc remains the fast first path. If the extracted text layer contains fewer than 64 alphanumeric characters, GrepMesh renders pages with `pdftoppm` and runs OCR instead. The default cap is 200 pages at 180 DPI and can be changed under `ocr` settings.

GrepMesh serves a healthy persistent index immediately after restart. A clean
restart reuses the previous scan marker and any interrupted scan's journal.
During watch setup, GrepMesh reuses cached directory listings, only enumerating
new or changed directories. A paced metadata check detects changes that might
have occurred before watch attachment and requests a recovery pass when needed.
The first build starts after watch setup so edits during that build reach the
watcher. A missing or unreadable cache is rebuilt at the background pace.
The regular scan (seven days by default, `limits.full_rebuild_min_interval_ms`)
still catches older offline changes. Live search can find them before that scan.

Background index workers share `limits.index_activity.background_read_bytes_per_second`
(default **1,000,000**, decimal bytes/s; a positive 32-bit integer). Regular file
content is read in chunks; directory/metadata operations and native decoder
inputs are charged to the same budget. The budget limits application reads,
not kernel read-ahead or physical device bandwidth. On Linux, workers pause at
`full avg60 > 15%` and continue at or below 15%. They observe
`limits.index_activity.background_io_pressure_path` (absolute path, defaults to
`/proc/pressure/io`); if the PSI input is missing, the byte budget still applies.
This replaces the old start-of-rebuild I/O pressure setting. The separate disk
reserve is unchanged. Interactive searches use neither the background byte
budget nor the PSI gate. Cached extracted bodies still avoid rerunning document,
OCR and STT extraction.

Persistent indexing is enabled by default. A relay-only node that should search
locally with ripgrep must set top-level `"index_enabled": false`; omitting
`index_path` or setting it to `null` selects the default SQLite path and does
not disable indexing.

OCR is an optional compile-time feature. Normal Linux and Apple-silicon release builds keep it enabled. The Intel macOS release uses `--no-default-features --features ocr` and bundles a compatible CPU ONNX Runtime; local speech transcription is disabled in that build.

Each host also controls hot-directory protection under `limits.index_activity`. GrepMesh counts watcher events and changed bytes per top-level directory during `window_ms`. Crossing either threshold marks that directory hot for `hot_cooldown_ms`, switches updates to filename/size/time metadata only, and suppresses repeated writes for `hot_debounce_ms`. `metadata_only_globs` and `exclude_globs` provide manual per-host policy. Cache, log, build, target, and temporary directories are excluded by default. Current counters and hot state are returned in `index_directory_activity` with host status.

## Optional media transcription

Audio/video indexing is opt-in and supports two backends. `backend: "remote"` sends the media file to an OpenAI-compatible `/v1/audio/transcriptions` endpoint using a bearer token read from `api_key_env`; `backend: "auto"` or `"parakeet"` keeps transcription fully local with Parakeet-TDT-0.6B-v3 int8 via sherpa-onnx.

For local STT, GrepMesh downloads the model into `~/.cache/grepmesh/models/` on first media transcription when `auto_download` is enabled. For remote STT, the URL belongs in `remote_base_url` and the secret stays outside JSON/config in the environment variable named by `api_key_env` (default `GREPMESH_STT_API_KEY`). In either mode the resulting transcript is indexed into the local FTS.

## The full archive as a host

An archive reader (`scripts/cloud_index`) can be searched like any other host
by the console, the CLI and MCP. Connect it on the server that runs the reader:

```sh
GREPMESH_CLOUD_SIGNED_ROUTES='{"archive":{"url":"http://127.0.0.1:19461/mcp",
  "secret_env":"GREPMESH_CLOUD_ACL_SECRET","read_roots":["/home/me","/opt","/etc"]}}'
```

- The key is the host name. It must equal the reader's `GREPMESH_CLOUD_HOST_ID`.
- `read_roots` are the archived folders that may be searched. GrepMesh signs
  them itself; a policy sent by a caller is ignored. `/` and `/dev` are refused.
- Only connections that may search other hosts see the archive.
- A search answers from live hosts first; archive hits follow within about a
  minute. They carry `host_id` of the archive and `source_host` of the original.
- Identical text is stored once per source host with the list of its paths. A
  search gives one hit per text; `copies` says how many other permitted paths
  hold it and `copy_paths` names up to five. Path searches still list every path.
- An archive that is down or late affects only its own `host_status`.
- A single short call over all hosts (`wait_ms=0`, federated search,
  `find_paths`, `find_duplicates`) skips the archive unless `hosts` names it.
