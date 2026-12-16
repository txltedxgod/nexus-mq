# nexus-mq

[English](README.md) · [Українська](README.uk.md)

Disk-backed segmented commit-log message broker in **Go** (zero external dependencies) with CRC32 record verification, HTTP JSON API, Prometheus `/metrics`, and an embedded web dashboard (`/`).

---

## Architecture

- **Segmented Commit Log (`pkg/log`)**: Append-only disk segments with CRC32 integrity verification on read/write.
- **Broker (`pkg/broker`)**: Topic & partition management, offset tracking, and message publishing/consumption.
- **HTTP Server & Dashboard (`pkg/server`)**: REST API (`/api/v1/topics`, `/api/v1/produce`, `/api/v1/consume`), `/metrics`, `/healthz`, and embedded HTML dashboard at `/`.
- **CLI Tools**: `cmd/server` (broker), `cmd/producer` (benchmark producer), `cmd/consumer` (tail consumer).

> **Note**: Consumer group state (`pkg/consumer/group.go`) is currently a partial prototype and `/api/v1/groups` is read-only.

## Quick Start

```bash
go run ./cmd/server -http-addr=:8080 -data-dir=./nexus-data
```

In separate terminals:

```bash
go run ./cmd/producer -topic=orders -messages=50000 -concurrency=8
go run ./cmd/consumer -topic=orders -partition=0
```

### Docker Compose

```bash
docker compose up -d
```

## Testing

```bash
go vet ./...
go test -v -race ./...
```

## License

[MIT](LICENSE)
