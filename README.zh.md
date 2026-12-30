# GrepMesh

[English](README.md) · [Русский](README.ru.md)

一次搜索你的所有机器和已连接的数据源，找到文件、代码及相关信息，不必先猜它们在哪里。

![一次搜索即可在三台机器上找到短语并打开匹配的行（虚构数据）](docs/assets/readme-hero.png)

## 安装

Linux (x86_64) 和 macOS (Apple silicon 与 Intel)：

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

Windows (x86_64)，在 PowerShell 中运行：

```powershell
Invoke-Expression ((Invoke-WebRequest -UseBasicParsing https://raw.githubusercontent.com/megamen32/grepmesh/main/install.ps1).Content)
```

1. 打开 `http://127.0.0.1:9419/ui/`，检查正在搜索的文件夹。
2. 将 [MCP 客户端](docs/CLIENTS.md)连接到 `http://127.0.0.1:9419/mcp`，搜索本机或可访问的数据源。

## 进阶

- [多机设置](docs/MESH.md)
- [搜索数据源](docs/search-sources.md)：文件、GitHub、Hindsight、Herder、KeenAble、Spacedrive、转录文本和 UserIO
- [使用与控制台](docs/USAGE.md)
- [客户端配置](docs/CLIENTS.md)
- [验证与限制](docs/VERIFICATION.md)
- [设计原则](docs/PHILOSOPHY.md)
