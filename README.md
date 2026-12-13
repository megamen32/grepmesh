# GrepMesh

[Русский](README.ru.md) · [简体中文](README.zh.md)

Search file names and indexed content across folders you select. Start with one computer, then include reachable peers. Each machine maintains its own index.

```mermaid
flowchart LR
  A["MCP search"] --> B["Local index"] --> C["Matching files"]
```

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

## First use

On Linux x86-64 or macOS the installer starts a local service. Review the indexed folders in `http://127.0.0.1:9419/ui/` and save a text file containing `needle` in one of them.

Connect [your MCP client](docs/CLIENTS.md) to `http://127.0.0.1:9419/mcp`. Call `search` with `{"query":"needle","hosts":"local"}`. Look for your file and check host status: partial results can omit matches.

[Multiple machines](docs/MESH.md) · [Verification](docs/VERIFICATION.md) · [Design](docs/PHILOSOPHY.md) · [Reference](docs/USAGE.md)
