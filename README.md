# GrepMesh

[Русский](README.ru.md) · [简体中文](README.zh.md)

Search once across your machines and connected sources to find files, code, and the information around them—without guessing where it lives.

![One search finds a phrase on three machines and opens the matching line (invented data)](docs/assets/readme-hero.png)

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

```powershell
iwr https://raw.githubusercontent.com/megamen32/grepmesh/main/install.ps1 | iex
```

Linux (x86_64) and macOS (Apple silicon and Intel).

1. Open `http://127.0.0.1:9419/ui/` and check the folders being searched.
2. Connect an [MCP client](docs/CLIENTS.md) to `http://127.0.0.1:9419/mcp` and search across local or reachable sources.

## Advanced

- [Multiple machines](docs/MESH.md)
- [Search sources](docs/search-sources.md) (files, GitHub, Hindsight, Herder, KeenAble, Spacedrive, transcripts, and UserIO)
- [Usage and console](docs/USAGE.md)
- [Client setup](docs/CLIENTS.md)
- [Verification and limits](docs/VERIFICATION.md)
- [Design](docs/PHILOSOPHY.md)
