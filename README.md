# GrepMesh

[Русский](README.ru.md) · [简体中文](README.zh.md)

Search once across your machines and connected sources to find files, code, and the information around them—without guessing where it lives.

![One search finds a phrase on three machines and opens the matching line (invented data)](docs/assets/readme-hero.png)

## Install

Linux (x86_64) and macOS (Apple silicon and Intel):

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

Windows (x86_64), in PowerShell:

```powershell
Invoke-Expression ((Invoke-WebRequest -UseBasicParsing https://raw.githubusercontent.com/megamen32/grepmesh/main/install.ps1).Content)
```

1. Open `http://127.0.0.1:9419/ui/` and check the folders being searched.
2. Connect an [MCP client](docs/CLIENTS.md) to `http://127.0.0.1:9419/mcp` and search across local or reachable sources.

## Advanced

On Linux, `limits.index_activity.linux_watch_budget_percent` (default `50`)
caps GrepMesh's inotify watches at that percentage of the per-user allowance
remaining after other processes' visible watches. Set it to `0` for scan-only
indexing. GrepMesh does not change the kernel limit. It watches roots and
recently modified directories first, preferring normal project directories
over archive and dependency trees. Folders without a watch are covered by the
existing periodic reconciliation (`limits.full_rebuild_min_interval_ms`);
disk and resource guards can defer that pass. Index maintenance status reports
`watch_budget`, `watched_folders`, and `scanned_folders` from the directory
inventory. The Linux quota census is best-effort: permissions and concurrent
allocations can affect what is visible.


- [Multiple machines](docs/MESH.md)
- [Search sources](docs/search-sources.md) (files, GitHub, Hindsight, Herder, KeenAble, Spacedrive, transcripts, and UserIO)
- [Usage and console](docs/USAGE.md)
- [Client setup](docs/CLIENTS.md)
- [Verification and limits](docs/VERIFICATION.md)
- [Design](docs/PHILOSOPHY.md)
