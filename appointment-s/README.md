# Appointment Service (`appointment-s`)

Manages patient appointments over gRPC backed by PostgreSQL, synchronous doctor verification via `doctor-s`, Redis caching & rate limiting, and NATS event publishing.

## Responsibilities

- Owns the `Appointment` domain model (`id`, `title`, `description`, `doctor_id`, `status`, `created_at`, `updated_at`) and applies SQL migrations (`migrations/`) on startup.
- Calls `doctor-s` synchronously via gRPC (`GetDoctor` / `CheckDoctorExists`) before persisting new appointments (`codes.FailedPrecondition` if missing, `codes.Unavailable` if unreachable).
- Enforces status lifecycle rules (`new`, `in_progress`, `done`; transitioning from `done` back to `new` is rejected).
- Applies Redis caching (write-around on create, write-through refresh on status updates) and sliding-window rate limiting, and publishes `appointments.created` and `appointments.status_updated` to NATS.

## gRPC Contract (`proto/appointment.proto`)

| RPC | Request | Response | Description |
|---|---|---|---|
| `CreateAppointment` | `CreateAppointmentRequest` | `AppointmentResponse` | Validates title/doctor ID, verifies doctor via `doctor-s`, persists with status `new`, invalidates list cache, publishes `appointments.created`. |
| `GetAppointment` | `GetAppointmentRequest` | `AppointmentResponse` | Cache-aside lookup by ID (`codes.NotFound` if missing). |
| `ListAppointments` | `ListAppointmentsRequest` | `ListAppointmentsResponse` | Cache-aside list of all appointments ordered by creation time. |
| `UpdateAppointmentStatus` | `UpdateStatusRequest` | `AppointmentResponse` | Validates status and transitions, updates PostgreSQL, refreshes per-ID cache, invalidates list cache, publishes `appointments.status_updated`. |

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | *(required)* | PostgreSQL connection string (`postgres://...`) |
| `NATS_URL` | `nats://localhost:4222` | NATS broker URL (degrades to noop publisher if unreachable) |
| `GRPC_ADDR` | `:8082` | gRPC listen address |
| `DOCTOR_SERVICE_ADDR` | `localhost:8081` | Target address for `doctor-s` gRPC client |
| `REDIS_ADDR` | `localhost:6379` | Redis address for cache and rate limiter |
| `CACHE_TTL_SECONDS` | `60` | Cache entry TTL in seconds |
| `RATE_LIMIT_RPM` | `100` | Sliding-window request limit per IP per minute |

## Running Standalone

```bash
# Requires PostgreSQL and running doctor-s (plus optional Redis and NATS)
export DATABASE_URL="postgres://postgres:postgres@localhost:5434/appointments_db?sslmode=disable"
export DOCTOR_SERVICE_ADDR="localhost:8081"
go run ./cmd/appointment-s
```

Run unit tests (no external services required):

```bash
go test -race ./...
```

To regenerate gRPC stubs after editing `proto/appointment.proto`:

```bash
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/appointment.proto
```
