# Medical Scheduling Platform

Event-driven Go microservices for managing doctors, patient appointments, and reliable downstream notifications over gRPC, PostgreSQL, Redis, and NATS.

[![Go 1.24](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244c5a?logo=google&logoColor=white)](https://grpc.io/)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![NATS 2.10](https://img.shields.io/badge/NATS-2.10-27AAE1?logo=natsdotio&logoColor=white)](https://nats.io/)
[![CI](https://github.com/alikhan-s/medical-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/alikhan-s/medical-platform/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Overview

Medical Scheduling Platform splits doctor management, appointment scheduling, and async notification delivery into focused Go services following Clean Architecture. `doctor-s` and `appointment-s` expose Protocol Buffer gRPC APIs backed by isolated PostgreSQL databases, Redis caching and rate limiting, and NATS domain events. `notification-service` subscribes to completed appointment events and delivers webhooks to `mock-gateway` through a concurrent worker pool with exponential backoff, SHA-256 idempotency, and dead-letter logging.

## Architecture

```text
                     ┌─────────────────────────┐
                     │        gRPC clients     │
                     │       (grpcurl, etc.)   │
                     └────────────┬────────────┘
                                  │
            ┌─────────────────────┴─────────────────────┐
            │                                           │
       gRPC :8081                                   gRPC :8082
            │                                           │
   ┌────────▼────────┐                       ┌──────────▼──────────┐
   │   doctor-s      │   internal gRPC       │    appointment-s    │
   │  ─────────────  │  ◄────CheckDoctor──── │  ─────────────────  │
   │ ratelimit (mw)  │                       │  ratelimit (mw)     │
   │ event wrapper   │                       │  event wrapper      │
   │ cache wrapper   │                       │  cache wrapper      │
   │ core usecase    │                       │  core usecase       │
   └──┬───────┬─────┬┘                       └──┬───────┬─────┬────┘
      │       │     │                           │       │     │
      │       │     │ pub: doctors.created      │       │     │ pub: appointments.{created,status_updated}
      ▼       ▼     ▼                           ▼       ▼     ▼
 ┌────────┐ ┌─────┐ ┌──────┐                ┌─────────┐ ┌─────┐ ┌──────┐
 │pg-     │ │redis│ │ nats │ <- shared ->   │pg-      │ │redis│ │ nats │
 │doctors │ │:6379│ │:4222 │                │appointm.│ │:6379│ │:4222 │
 └────────┘ └─────┘ └──┬───┘                └─────────┘ └─────┘ └──┬───┘
                       │                                           │
                       │  subscribe: doctors.created,              │
                       │             appointments.created,         │
                       │             appointments.status_updated   │
                       └──────────────────────┬────────────────────┘
                                              ▼
                              ┌──────────────────────────────┐
                              │   notification-service       │
                              │  ────────────────────────    │
                              │  NATS subscriber             │
                              │  ↓ (status_updated=done)     │
                              │  jobqueue.Enqueue            │
                              │  ↓ (Redis idempotency check) │
                              │  worker pool (3 goroutines)  │
                              │  ↓ POST /notify              │
                              └────────────┬─────────────────┘
                                           │
                                           ▼
                                   ┌───────────────┐
                                   │ mock-gateway  │
                                   │   :8080       │
                                   │  (20 % 503,   │
                                   │   in-mem idem)│
                                   └───────────────┘
```

## Highlights

- **Cache-aside via use-case decorators**: `doctor-s` and `appointment-s` wrap core domain logic with Redis caching (60 s default TTL), write-through refresh on appointment status updates, list invalidation on writes, and transparent fallback to PostgreSQL if Redis is unavailable.
- **Sliding-window rate limiting on Redis ZSET**: gRPC `UnaryServerInterceptor` tracks per-IP trailing 60 s timestamps in Redis sorted sets, returning `codes.ResourceExhausted` beyond `RATE_LIMIT_RPM` and failing open on Redis outages.
- **Worker pool with exponential backoff & DLQ**: `notification-service` processes `appointments.status_updated` (`new_status == "done"`) events via a buffered channel and configurable goroutine pool, retrying `503`/network errors (`1s -> 2s -> 4s`) and emitting terminal failures to `stderr` as structured `dead_letter` JSON.
- **Idempotency with SHA-256 keys**: `notification-service` derives deterministic `sha256(event_type + id + occurred_at)` keys cached in Redis for 24 hours, paired with duplicate detection inside `mock-gateway`.
- **Graceful shutdown**: gRPC servers call `GracefulStop()`, NATS connections `Drain()`, and the worker pool closes its queue and waits for active jobs before exit.

## Quick Start

Start the entire stack (multi-stage distroless Go services, PostgreSQL 16, Redis 7, NATS 2.10, and `mock-gateway`):

```bash
docker compose up --build
```

Optional: copy `.env.example` to `.env` to customize credentials, host ports, rate limits, or pool size:

```bash
cp .env.example .env
```

### Exposed Ports

| Service | Host Port | Container Port | Protocol |
|---|---|---|---|
| `doctor-s` | `8081` | `8081` | gRPC (reflection enabled) |
| `appointment-s` | `8082` | `8082` | gRPC (reflection enabled) |
| `mock-gateway` | `8090` | `8080` | HTTP |
| `pg-doctors` | `5433` | `5432` | PostgreSQL |
| `pg-appointments` | `5434` | `5432` | PostgreSQL |
| `redis` | `6379` | `6379` | Redis |
| `nats` | `4222` / `8222` | `4222` / `8222` | NATS / HTTP monitor |

Stop containers (keep database volumes) or wipe all state:

```bash
docker compose down      # keep volumes
docker compose down -v   # remove volumes
```

## Try It

All gRPC services enable server reflection, so `grpcurl` works without specifying `.proto` files:

### 1. Create and fetch a doctor (cache miss → hit)

```bash
# Create doctor
grpcurl -plaintext -d '{
  "full_name": "Dr. House",
  "specialization": "Diagnostics",
  "email": "house@hospital.com"
}' localhost:8081 doctor.DoctorService/CreateDoctor

# First Get -> cache miss -> PostgreSQL -> Redis SET
grpcurl -plaintext -d '{"id":"<doctor-id>"}' localhost:8081 doctor.DoctorService/GetDoctor

# Second Get within 60s -> cache hit
grpcurl -plaintext -d '{"id":"<doctor-id>"}' localhost:8081 doctor.DoctorService/GetDoctor
```

### 2. Create an appointment and trigger async notification

```bash
# Create appointment (verifies doctor existence over internal gRPC)
grpcurl -plaintext -d '{
  "title": "Annual checkup",
  "doctor_id": "<doctor-id>"
}' localhost:8082 appointment.AppointmentService/CreateAppointment

# Transition to done -> publishes appointments.status_updated -> worker pool -> mock-gateway
grpcurl -plaintext -d '{
  "id": "<appointment-id>",
  "status": "done"
}' localhost:8082 appointment.AppointmentService/UpdateAppointmentStatus
```

### 3. Exercise the sliding-window rate limiter

```bash
# Expect codes.ResourceExhausted after 100 requests in 60s
for i in $(seq 1 150); do
  grpcurl -plaintext -d '{}' localhost:8081 doctor.DoctorService/ListDoctors 2>&1 |
    grep -E "(ResourceExhausted|error)" || echo "ok $i"
done
```

### Notification Worker Logs (Retry → Success)

Because `mock-gateway` injects a 20% `503` failure rate, `notification-service` automatically retries failed deliveries with exponential backoff before marking the idempotency key complete in Redis:

![Notification retry and recovery logs](docs/screenshots/notification-retry-success.png)

## Configuration

| Variable | Default | Used By | Description |
|---|---|---|---|
| `DOCTORS_DB_USER` | `postgres` | `docker-compose.yml` | `pg-doctors` PostgreSQL user |
| `DOCTORS_DB_PASSWORD` | `postgres` | `docker-compose.yml` | `pg-doctors` PostgreSQL password |
| `DOCTORS_DB_NAME` | `doctors_db` | `docker-compose.yml` | `pg-doctors` database name |
| `DOCTORS_DB_PORT` | `5433` | `docker-compose.yml` | Host port mapped to `pg-doctors` |
| `APPOINTMENTS_DB_USER` | `postgres` | `docker-compose.yml` | `pg-appointments` PostgreSQL user |
| `APPOINTMENTS_DB_PASSWORD` | `postgres` | `docker-compose.yml` | `pg-appointments` PostgreSQL password |
| `APPOINTMENTS_DB_NAME` | `appointments_db` | `docker-compose.yml` | `pg-appointments` database name |
| `APPOINTMENTS_DB_PORT` | `5434` | `docker-compose.yml` | Host port mapped to `pg-appointments` |
| `DATABASE_URL` | *(required)* | `doctor-s`, `appointment-s` | PostgreSQL DSN |
| `NATS_URL` | `nats://localhost:4222` | `doctor-s`, `appointment-s`, `notification-service` | NATS broker URL |
| `REDIS_ADDR` | `localhost:6379` | `doctor-s`, `appointment-s`, `notification-service` | Redis `host:port` |
| `GRPC_ADDR` | `:8081` / `:8082` | `doctor-s` / `appointment-s` | gRPC listen address |
| `DOCTOR_SERVICE_ADDR` | `localhost:8081` | `appointment-s` | `doctor-s` gRPC target |
| `CACHE_TTL_SECONDS` | `60` | `doctor-s`, `appointment-s` | Redis cache TTL in seconds |
| `RATE_LIMIT_RPM` | `100` | `doctor-s`, `appointment-s` | Max requests per minute per IP |
| `GATEWAY_URL` | `http://mock-gateway:8080/notify` | `notification-service` | Downstream webhook endpoint |
| `WORKER_POOL_SIZE` | `3` | `notification-service` | Concurrent worker goroutines |
| `GATEWAY_PORT` | `8080` | `mock-gateway` | HTTP listen port |

## Running Tests

All unit tests run without external infrastructure (using `miniredis`, `httptest`, `bufconn`, and in-memory fakes).

From the repository root using `go.work`:

```bash
go test -race ./doctor-s/... ./appointment-s/... ./notification-service/... ./mock-gateway/...
```

Or inside any individual module:

```bash
cd doctor-s && go test -race -cover ./...
```

## Project Layout

```text
medical-platform/
├── .env.example
├── .github/workflows/ci.yml
├── docker-compose.yml
├── go.work
├── LICENSE
├── docs/
│   ├── design.md                           # cache, rate limit, worker pool, DLQ & trade-offs
│   └── screenshots/
│       └── notification-retry-success.png
├── doctor-s/
│   ├── Dockerfile
│   ├── README.md
│   ├── cmd/doctor-s/main.go                # wiring: repo -> uc -> cache -> events
│   ├── internal/
│   │   ├── cache/                          # CacheRepository iface + Redis impl + UC decorator
│   │   ├── event/                          # NATS publisher + UC decorator
│   │   ├── middleware/ratelimit.go         # gRPC sliding-window interceptor
│   │   ├── model/doctor.go
│   │   ├── repository/postgres_doctor_repo.go
│   │   ├── transport/grpc/doctor_handler.go
│   │   └── usecase/doctor_usecase.go
│   ├── migrations/
│   └── proto/
├── appointment-s/
│   ├── Dockerfile
│   ├── README.md
│   ├── cmd/appointment-s/main.go
│   ├── internal/
│   │   ├── cache/
│   │   ├── client/doctor_client.go         # synchronous gRPC client to doctor-s
│   │   ├── event/
│   │   ├── middleware/ratelimit.go
│   │   ├── model/appointment.go
│   │   ├── repository/postgres_appointment_repo.go
│   │   ├── transport/grpc/appointment_handler.go
│   │   └── usecase/appointment_usecase.go
│   ├── migrations/
│   └── proto/
├── notification-service/
│   ├── Dockerfile
│   ├── cmd/notification-service/main.go    # wiring: redis -> pool -> subscriber
│   └── internal/
│       ├── jobqueue/worker_pool.go         # buffered channel + workers + retry/DLQ
│       └── subscriber/nats_subscriber.go   # filters status_updated=done -> pool.Enqueue
└── mock-gateway/
    ├── Dockerfile
    └── main.go                             # stdlib HTTP gateway (20% 503, in-mem idempotency)
```

## Design Deep Dive

See [docs/design.md](docs/design.md) for detailed documentation on cache invalidation semantics, sliding-window ZSET mechanics, idempotency key derivation, dead-letter handling, and architectural trade-offs.

## License

This project is licensed under the MIT License — see [LICENSE](LICENSE).
