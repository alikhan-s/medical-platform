# Architecture & Design Notes

This document describes the internal design of the caching layer, rate limiter, asynchronous job pipeline, idempotency guarantees, dead-letter handling, and key architectural trade-offs across the platform.

---

## 1. Cache Strategy

The cache layer is implemented as a **decorator** sitting between the core use case and the event-publishing decorator (`repository -> core usecase -> cache decorator -> event decorator`). This ordering is intentional: cache writes only happen after PostgreSQL commits successfully, and NATS events only publish after both the database **and** the cache reflect the updated state.

| Endpoint | Strategy | Rationale |
|---|---|---|
| `Doctor.GetDoctor` | **Cache-Aside** | Doctor profiles are read far more often than they change; a TTL-bounded cache absorbs read bursts cheaply. |
| `Doctor.ListDoctors` | **Cache-Aside** (`doctor:list:all`) | Listing all doctors is comparatively expensive while writes are rare; one well-known key makes invalidation simple. |
| `Doctor.CreateDoctor` | **List Invalidation** | A newly created doctor must never be omitted from subsequent `ListDoctors` calls. Individual IDs are populated lazily on read. |
| `Appointment.GetAppointment` | **Cache-Aside** | Frequent single-record reads relative to mutations. |
| `Appointment.ListAppointments` | **Cache-Aside** (`appointment:list:all`) | Same rationale as doctor listing. |
| `Appointment.CreateAppointment` | **Write-Around (list invalidation only)** | Appointments are typically fetched by ID after creation rather than bulk-listed, avoiding unnecessary per-ID cache churn for entries that may never be read before TTL expiry. |
| `Appointment.UpdateAppointmentStatus` | **Write-Through (per-ID refresh + list invalidation)** | Status is the most volatile field and most likely to be read immediately after an update. The decorator refetches and `SET`s the fresh entity so the next `GetAppointment` is a cache hit, while invalidating the list key. |

All cache misses fall through to PostgreSQL transparently. Redis errors or JSON decode failures are logged at `WARN` and treated as cache misses—client requests are **always** served from the source of truth.

### Key Format

Defined by `cache.RedisRepository.key`:

```text
<service>:<entity>:<id>
```

Examples:

- `doctor:doctor:8d3e...` — single doctor record
- `doctor:list:all` — cached `ListDoctors` result
- `appointment:appointment:7c14...` — single appointment record
- `appointment:list:all` — cached `ListAppointments` result

---

## 2. Cache Invalidation & Consistency Window

Invalidation is driven synchronously inside the cache decorator. Any mutating call follows this sequence:

1. The core use case persists the change to PostgreSQL.
2. **Only on success**, the decorator executes the corresponding cache operation (`Delete` for invalidation, `Set` for write-through refresh).
3. **Only after** the cache operation completes, the event decorator publishes to NATS.

Failure modes and consistency impact:

- **Cache `Delete` fails (transient Redis error):** PostgreSQL is up to date, while stale reads may persist until the TTL expires (60 s by default) or a subsequent write overwrites the key. Errors are logged at `WARN` and never fail the RPC.
- **Cache `Set` fails after a write-through status update:** The next read misses, queries PostgreSQL, and repopulates Redis.
- **Redis unavailable:** Every read becomes a cache miss and every invalidation is a no-op. Services remain operational at baseline PostgreSQL latency.

For invalidation-only paths, the worst-case staleness window is bounded by `min(TTL, time until next mutation touching the key)`. With the default 60 s TTL, inconsistencies self-heal within one minute.

---

## 3. Rate-Limiting Algorithm — Sliding Window via Redis ZSET

Implemented in `doctor-s/internal/middleware/ratelimit.go` and `appointment-s/internal/middleware/ratelimit.go` as a `grpc.UnaryServerInterceptor`. Each service maintains its own key namespace (`<service>:ratelimit:<ip>`) so budgets are enforced independently per service and client IP.

### Algorithm

For each incoming request from client IP `X`:

1. Compute `now := time.Now().UnixNano()` and `windowStart := now - 60s`.
2. Execute a Redis pipeline:
   - `ZREMRANGEBYSCORE <key> 0 <windowStart>` — prune timestamps older than the trailing 60 s window.
   - `ZCARD <key>` — count remaining requests in the active window.
3. If `count >= RATE_LIMIT_RPM`, immediately reject with `codes.ResourceExhausted` (without adding the rejected attempt to the ZSET).
4. Otherwise, record the request with `ZADD <key> <now> <now>:<seq>` (unique member per request) and refresh `EXPIRE <key> 2m` so idle keys expire automatically.

### Why Sliding Window Over Fixed Window

A fixed-window counter (for example, 100 requests per calendar minute) allows up to **2× the configured limit** across a minute boundary (100 requests at `12:00:59` plus 100 at `12:01:00`). Storing request timestamps in a Redis sorted set evaluates the trailing 60 seconds on every call (`O(log N)` pruning, `O(1)` counting) with zero in-process state, making limits accurate across restarts and multiple service replicas.

### Failure Mode

If the Redis pipeline returns an error, the interceptor **fails open** (logs `WARN` and forwards to the gRPC handler) so a Redis outage does not take core RPC endpoints offline.

---

## 4. Job Queue Design

Implemented in `notification-service/internal/jobqueue/worker_pool.go`. The pool consists of:

- **`jobs chan Job`**: buffered channel (capacity `256`) acting as the work queue.
- **`N` worker goroutines**: controlled by `WORKER_POOL_SIZE` (default `3`).
- **`sync.WaitGroup`**: ensures in-flight HTTP calls and retries finish during graceful shutdown.
- **`sync.Mutex`**: serializes structured JSON log writes across `stdout` and `stderr`.

### Lifecycle

```text
main.go
 ├── pool := jobqueue.New(redisClient, gatewayURL)
 ├── pool.Start(ctx)             // spawns N workers
 ├── sub := subscriber.New(natsURL, pool)
 ├── sub.Subscribe()             // NATS callback invokes pool.Enqueue(...)
 ├── <-sigterm
 ├── sub.Drain()                 // stop accepting new NATS deliveries
 └── pool.Stop()                 // close jobs channel, WaitGroup.Wait()
```

### Backpressure

When `jobs` reaches capacity, `Enqueue` uses a non-blocking `select`:

```go
select {
case p.jobs <- job:
    p.logStdout("enqueued", job, 0, "", nil)
default:
    p.logStderr("dead_letter", job, 0, "queue full — dropping job", nil)
}
```

Blocking inside the NATS callback would stall the subscriber connection and disrupt unrelated subjects. Dropping overflow jobs loudly to `stderr` keeps the subscriber healthy while emitting structured metadata (`idempotency_key`, `appointment_id`, `occurred_at`) so operators can inspect or replay dropped events.

---

## 5. Idempotency

Downstream notifications must not be delivered twice for the same business event—even under NATS redelivery, service restarts, or duplicate event publishing.

### Key Derivation

For every `appointments.status_updated` event where `new_status == "done"`:

```go
key := sha256(event_type + id + occurred_at)
```

See `jobqueue.IdempotencyKey`. Because all three inputs come from the upstream producer (`appointment-s`), replays of the same business event yield the exact same 64-character hex digest.

### Enforcement Layers

1. **Pre-enqueue Redis check (`notification-service`)**: `pool.Enqueue` reads `notification:idempotency:<sha>`. If the value is `"done"`, the event is immediately skipped with a `dropped_duplicate` log line—avoiding worker wakeup and HTTP traffic.
2. **Downstream `mock-gateway` deduplication**: maintains an in-memory `seenStore` keyed by `idempotency_key` (with `X-Idempotency-Key` header fallback). First `200 OK` returns `{"status":"accepted"}`; duplicates return `{"status":"duplicate"}`. Failed `503` responses are intentionally **not** recorded so subsequent retries can succeed cleanly.

After receiving `200 OK` from the gateway, the worker sets `notification:idempotency:<sha> = "done"` with a 24-hour TTL.

---

## 6. Dead-Letter Strategy

Each job receives up to **4 HTTP attempts** total (1 initial attempt + up to 3 retries):

| Outcome | Action |
|---|---|
| HTTP `200 OK` | Mark `notification:idempotency:<sha>` as `"done"` in Redis (24 h TTL), emit `success` JSON log to `stdout`. |
| HTTP `503` or network/timeout error | Sleep with exponential backoff (`1s` -> `2s` -> `4s`), emit `retry` JSON log to `stdout` with attempt number and `backoff_ms`, and retry. |
| Any other non-2xx (e.g., `400`, `404`, `500`) | Treat as terminal failure—skip remaining retries and dead-letter immediately to `stderr`. |
| Retries exhausted | Emit a structured JSON `dead_letter` record to `stderr`. |

### Inspecting the Dead-Letter Stream

Separating `dead_letter` output onto `stderr` lets container log collectors isolate terminal failures without a separate Redis queue:

```bash
# Inspect dead-letter events locally
docker logs notification-service 2>/tmp/dlq.log
jq -c 'select(.state=="dead_letter")' /tmp/dlq.log

# Stream only stderr dead letters
docker logs -f notification-service 2>&1 1>/dev/null | jq -c 'select(.state=="dead_letter")'
```

---

## 7. Service Startup Order

`docker-compose.yml` coordinates startup via `depends_on` and healthchecks (`pg_isready`, `redis-cli ping`):

1. **Infrastructure layer**: `pg-doctors`, `pg-appointments`, `redis`, `nats`.
2. **`mock-gateway`**: stateless HTTP target with no external dependencies.
3. **`doctor-s`**: waits for healthy `pg-doctors` and `redis` (and `nats`), runs SQL migrations on startup.
4. **`appointment-s`**: waits for healthy `pg-appointments` and `redis`, `nats`, and `doctor-s` (required for synchronous `CheckDoctorExists` gRPC calls).
5. **`notification-service`**: waits for healthy `redis`, `nats`, and `mock-gateway`.

---

## 8. Consistency & Trade-Offs

- **Cache consistency vs. distributed transactions:** Writing to PostgreSQL and Redis without two-phase commit keeps the write path fast and simple. PostgreSQL remains the source of truth, and Redis staleness is strictly bounded by TTL (60 s default).
- **Centralized Redis rate limiting vs. in-process counters:** Storing sliding windows in Redis adds ~0.5 ms per gRPC call locally, in exchange for shared enforcement across replicas, restart persistence, and live operational visibility (`ZCARD <service>:ratelimit:<ip>`).
- **In-memory worker channel vs. durable broker consumer:** The buffered `chan Job` is non-durable across `SIGKILL`, which is an intentional trade-off for simplicity. Because upstream events flow through NATS and idempotency keys make replays safe, migrating to NATS JetStream requires swapping only the queue/subscriber boundary without changing worker retry or idempotency logic.
