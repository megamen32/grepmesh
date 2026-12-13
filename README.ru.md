# GrepMesh

[English](README.md) · [简体中文](README.zh.md)

Ищите имена файлов и текст в выбранных папках. Начните с одного компьютера, затем подключите другие. Каждый узел хранит свой индекс.

```mermaid
flowchart LR
  A["Запрос MCP"] --> B["Локальный индекс"] --> C["Найденные файлы"]
```

## Установка

```sh
curl -fsSL https://raw.githubusercontent.com/megamen32/grepmesh/main/install.sh | bash
```

## Первый запуск

На Linux x86-64 или macOS установщик запускает локальную службу. Посмотрите папки в `http://127.0.0.1:9419/ui/` и сохраните в одной из них текстовый файл со словом `needle`.

Подключите [MCP-клиент](docs/CLIENTS.md) к `http://127.0.0.1:9419/mcp`. Вызовите `search` с `{"query":"needle","hosts":"local"}`. Найдите свой файл и проверьте статус узла: при частичном ответе видны не все совпадения.

[Несколько машин](docs/MESH.md) · [Проверка](docs/VERIFICATION.md) · [Принципы](docs/PHILOSOPHY.md) · [Справочник](docs/USAGE.md)
