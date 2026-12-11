## Setup dependencies for development and tests

1. `cp .env.example .env` and set `POSTGRES_PASSWORD` in it (the database
   password is intentionally not committed; docker compose and the Go
   samples/tests all read this file)
2. `docker-compose up`

> If you have a Postgres data volume created before credentials moved to
> `.env`, either set `POSTGRES_PASSWORD=root` in `.env` to match it or run
> `docker compose down -v` to recreate it (destroys local dev data).

## Build

```bash
make build
```

## Test

```bash
make test
```

## Lint

Install [golangci-lint](https://golangci-lint.run/usage/install/) and run

```bash
make lint
```

### Use custom linter

1. Build analyzer `go build -tags analyzerplugin -buildmode=plugin analyzer/plugin/plugin.go`
