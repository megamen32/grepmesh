# GrepMesh

[English](README.md) · [简体中文](README.zh.md)

Ищите один раз по своим машинам и подключённым источникам: находите файлы, код и связанную информацию, не угадывая, где она хранится.

![Один поиск находит фразу на трёх машинах и открывает нужную строку (данные вымышлены)](docs/assets/readme-hero.png)

## Установка

Linux (x86_64) и macOS (Apple silicon и Intel):

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

Windows (x86_64), в PowerShell:

```powershell
Invoke-Expression ((Invoke-WebRequest -UseBasicParsing https://raw.githubusercontent.com/megamen32/grepmesh/main/install.ps1).Content)
```

1. Откройте `http://127.0.0.1:9419/ui/` и проверьте индексируемые папки.
2. Подключите [MCP-клиент](docs/CLIENTS.md) к `http://127.0.0.1:9419/mcp` и ищите по локальным и доступным источникам.

## Дополнительно

- [Несколько машин](docs/MESH.md)
- [Источники поиска](docs/search-sources.md): файлы, GitHub, Hindsight, Herder, KeenAble, Spacedrive, расшифровки и UserIO
- [Использование и консоль](docs/USAGE.md)
- [Настройка клиентов](docs/CLIENTS.md)
- [Проверки и ограничения](docs/VERIFICATION.md)
- [Принципы работы](docs/PHILOSOPHY.md)
