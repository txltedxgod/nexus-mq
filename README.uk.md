# nexus-mq

[English](README.md) · [Українська](README.uk.md)

Брокер повідомлень із сегментованим журналом запису на диску (commit-log) на **Go** без зовнішніх залежностей, із перевіркою CRC32, HTTP JSON API, Prometheus `/metrics` та вбудованою вебпанеллю (`/`).

---

## Архітектура

- **Сегментований журнал (`pkg/log`)**: Append-only сегменти на диску з перевіркою цілісності CRC32 під час читання й запису.
- **Брокер (`pkg/broker`)**: Керування топіками та партиціями, відстеження зсувів (offsets), публікація та читання повідомлень.
- **HTTP-сервер і панель (`pkg/server`)**: REST API (`/api/v1/topics`, `/api/v1/produce`, `/api/v1/consume`), `/metrics`, `/healthz` та вбудований HTML-інтерфейс на `/`.
- **CLI-інструменти**: `cmd/server` (брокер), `cmd/producer` (генератор навантаження), `cmd/consumer` (читач).

> **Примітка**: Механізм груп споживачів (`pkg/consumer/group.go`) перебуває на стадії прототипу, а `/api/v1/groups` працює лише на читання.

## Швидкий старт

```bash
go run ./cmd/server -http-addr=:8080 -data-dir=./nexus-data
```

В окремих терміналах:

```bash
go run ./cmd/producer -topic=orders -messages=50000 -concurrency=8
go run ./cmd/consumer -topic=orders -partition=0
```

### Docker Compose

```bash
docker compose up -d
```

## Тестування

```bash
go vet ./...
go test -v -race ./...
```

## Ліцензія

[MIT](LICENSE)
