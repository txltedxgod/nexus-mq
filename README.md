# nexus-mq

[English](README.md) · [Українська](README.uk.md)

[![CI](https://github.com/txltedxgod/nexus-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/txltedxgod/nexus-mq/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-3DA639.svg)

Disk-backed segmented commit-log message broker in **Go** (zero external dependencies) with CRC32 record verification, HTTP JSON API, Prometheus `/metrics`, and an embedded web dashboard (`/`).

## Highlights

- **Focused Go codebase** — structured around `CONTRIBUTING.md`.
- **Automated verification** — includes local checks and GitHub Actions CI.

---

## Architecture

```mermaid
flowchart LR
    IN[Client / Targets] --> CORE[Core Go Packages]
    CORE --> OUT[Metrics / Output]
```

## Project layout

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

## Quick start

```bash
go build ./...
```

### Docker Compose

```bash
docker compose up --build
```

## Testing

```bash
go vet ./...
go test -v -race ./...
```

## License

[MIT](LICENSE)
