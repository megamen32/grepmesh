# GrepMesh

[English](README.md) · [Русский](README.ru.md)

在选定的文件夹中搜索文件名和已索引的内容。先搜索本机，再加入其他可达节点。每台机器维护自己的索引。

```mermaid
flowchart LR
  A["MCP 搜索"] --> B["本地索引"] --> C["匹配文件"]
```

## 安装

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

## 首次使用

安装程序在 Linux x86-64 或 macOS 上启动本地服务。在 `http://127.0.0.1:9419/ui/` 查看索引目录，在其中一个目录保存含有 `needle` 的文本文件。

将 [MCP 客户端](docs/CLIENTS.md)连接到 `http://127.0.0.1:9419/mcp`。用 `{"query":"needle","hosts":"local"}` 调用 `search`。查找刚才的文件并检查主机状态，部分结果可能遗漏匹配项。

[多机设置](docs/MESH.md) · [验证](docs/VERIFICATION.md) · [设计](docs/PHILOSOPHY.md) · [参考手册](docs/USAGE.md)
