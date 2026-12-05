# Doctor Service (`doctor-s`)

Manages doctor profiles over gRPC backed by PostgreSQL, Redis cache-aside & sliding-window rate limiting, and NATS event publishing.

## Responsibilities

- Owns the `Doctor` domain model (`id`, `full_name`, `specialization`, `email`) and applies SQL migrations (`migrations/`) on startup.
- Enforces input validation (`full_name`, `email` format) and unique email constraints.
- Wraps the core use case with Redis caching (`doctor:doctor:<id>`, `doctor:list:all`) and publishes `doctors.created` events to NATS.
- Protects all RPCs with a Redis ZSET sliding-window rate-limiting gRPC interceptor.

## gRPC Contract (`proto/doctor.proto`)

| RPC | Request | Response | Description |
|---|---|---|---|
| `CreateDoctor` | `CreateDoctorRequest` | `DoctorResponse` | Validates inputs and email uniqueness, persists to PostgreSQL, invalidates list cache, publishes `doctors.created`. |
| `GetDoctor` | `GetDoctorRequest` | `DoctorResponse` | Cache-aside lookup by ID (`codes.NotFound` if missing). |
| `ListDoctors` | `ListDoctorsRequest` | `ListDoctorsResponse` | Cache-aside list of all doctors ordered by creation time. |

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | *(required)* | PostgreSQL connection string (`postgres://...`) |
| `NATS_URL` | `nats://localhost:4222` | NATS broker URL (degrades to noop publisher if unreachable) |
| `GRPC_ADDR` | `:8081` | gRPC listen address |
| `REDIS_ADDR` | `localhost:6379` | Redis address for cache and rate limiter |
| `CACHE_TTL_SECONDS` | `60` | Cache entry TTL in seconds |
| `RATE_LIMIT_RPM` | `100` | Sliding-window request limit per IP per minute |

## Running Standalone

```bash
# Requires PostgreSQL (plus optional Redis and NATS)
export DATABASE_URL="postgres://postgres:postgres@localhost:5433/doctors_db?sslmode=disable"
go run ./cmd/doctor-s
```

Run unit tests (no external services required):

```bash
go test -race ./...
```

To regenerate gRPC stubs after editing `proto/doctor.proto`:

```bash
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/doctor.proto
```
