# GridX Order Service

The Order Service is the GridX Go microservice responsible for managing orders and tracking updates from the Matching Engine.

## Repository Structure

```text
order-service/
├── cmd/
│   ├── order/          # Service entry point
│   └── migrate/        # Goose migration CLI
├── internal/           # Service implementation
├── migrations/         # Embedded SQL migrations
├── .env.example
├── Dockerfile
├── docker-compose.yml
└── Taskfile.yaml
```

## Get the Project and Install Dependencies

From `gridx-workspace`, run `task setup` (or `go-task setup`) if the `order-service/` checkout is missing. Use the Go version specified in [go.mod](go.mod) and run these commands from the workspace root.

```bash
cd order-service
go mod download
```

## Local Infrastructure

Install Docker with Compose and the Task runner. Set up the local `gridx-infra/.env` using its example file if needed. Start the shared infrastructure from `gridx-workspace`.

```bash
task infra-up
```

The shared stack provides PostgreSQL, Kafka, and Redis.

## Configuration

From `order-service/`, run `cp .env.example .env` if you do not already have a local `.env`. Set `POSTGRES_URL` to the database and order-service credentials configured in `gridx-infra/.env`. For Docker, set `DOCKER_POSTGRES_URL` to the same database and credentials using the internal address `postgres:5432`.

See [.env.example](.env.example) for Kafka broker, topic, consumer group, and security settings. For production, configure Kafka TLS or SASL authentication.

## Database Migrations

Run these commands from `order-service/` with PostgreSQL running and `POSTGRES_URL` configured.

| Action | Go command | Task shortcut |
| --- | --- | --- |
| Apply pending migrations | `go run ./cmd/migrate up` | `task db:up` |
| Check migration status | `go run ./cmd/migrate status` | `task db:status` |
| Show the current version | `go run ./cmd/migrate version` | |
| Roll back the latest migration | `go run ./cmd/migrate down` | `task db:down` |

## Run the Application Locally

### Infrastructure in Docker, Service on the Host

With the shared infrastructure running, run these commands from `order-service/`.

```bash
go run ./cmd/migrate up
go run ./cmd/order
```

In another terminal, check that the health endpoint returns `OK`.

```bash
curl --fail http://localhost:8080/healthz
```

### Full GridX Container Suite

Use the workspace Compose project. It supplies the dependencies and network referenced by the service Compose file. With the database migrations applied to the database used by the stack, run this from `gridx-workspace/`.

```bash
task build -- order-service
task up
```

## Tests and Static Checks

From `order-service/`:

```bash
go test ./...
go vet ./...
```

## Build the Go Binaries

```bash
go build -o bin/order ./cmd/order
go build -o bin/migrate ./cmd/migrate
```
