# nexus-mq

[English](README.md) · [Українська](README.uk.md)

[![CI](https://github.com/txltedxgod/nexus-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/txltedxgod/nexus-mq/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-3DA639.svg)

Брокер повідомлень із сегментованим журналом запису на диску (commit-log) на **Go** без зовнішніх залежностей, із перевіркою CRC32, HTTP JSON API, Prometheus `/metrics` та вбудованою вебпанеллю (`/`).

## Ключові особливості

- **Чітка структура на Go** — основні компоненти зосереджені в `CONTRIBUTING.md`.
- **Автоматична перевірка** — локальні тести та GitHub Actions CI.

---

## Архітектура

```mermaid
flowchart LR
    IN[Клієнт / Цілі] --> CORE[Основні пакети Go]
    CORE --> OUT[Метрики / Вивід]
```

## Структура проєкту

```text
CONTRIBUTING.md
Dockerfile
Makefile
SECURITY.md
assets/ (demo.gif)
cmd/ (consumer, producer, server)
deploy/ (prometheus.yml)
docker-compose.yml
examples/ (producer_example.go)
go.mod
pkg/ (broker, consumer, health, log...)
```

## Швидкий старт

```bash
go build ./...
```

### Docker Compose

```bash
docker compose up --build
```

## Тестування

```bash
go vet ./...
go test -v -race ./...
```

## Ліцензія

[MIT](LICENSE)
