package jobqueue

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestPool(t *testing.T, rdb *redis.Client, gatewayURL string) (*WorkerPool, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	t.Setenv("WORKER_POOL_SIZE", "2")

	var stdoutBuf, stderrBuf bytes.Buffer
	pool := New(rdb, gatewayURL)
	pool.backoffs = []time.Duration{
		5 * time.Millisecond,
		10 * time.Millisecond,
		20 * time.Millisecond,
	}
	pool.stdout = json.NewEncoder(&stdoutBuf)
	pool.stderr = json.NewEncoder(&stderrBuf)
	return pool, &stdoutBuf, &stderrBuf
}

func decodeLogs(t *testing.T, raw string) []stateLog {
	t.Helper()
	var entries []stateLog
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry stateLog
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("unmarshal log line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

func TestWorkerPool_RetriesWithBackoffOn503ThenSuccess(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Idempotency-Key") == "" {
			t.Error("missing X-Idempotency-Key header")
		}
		n := calls.Add(1)
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	}))
	t.Cleanup(srv.Close)

	pool, stdoutBuf, stderrBuf := newTestPool(t, rdb, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	key := IdempotencyKey("appointments.status_updated", "appt-retry", "2026-06-01T12:00:00Z")
	pool.Enqueue(ctx, Job{
		IdempotencyKey: key,
		AppointmentID:  "appt-retry",
		OccurredAt:     "2026-06-01T12:00:00Z",
		Payload:        json.RawMessage(`{"new_status":"done"}`),
	})

	waitUntil(t, 2*time.Second, func() bool {
		val, err := rdb.Get(ctx, idempKey(key)).Result()
		return err == nil && val == "done"
	})
	pool.Stop()

	if calls.Load() != 3 {
		t.Fatalf("HTTP calls = %d, want 3 (2x 503 + 1x 200)", calls.Load())
	}
	if strings.TrimSpace(stderrBuf.String()) != "" {
		t.Fatalf("unexpected stderr logs: %s", stderrBuf.String())
	}

	logs := decodeLogs(t, stdoutBuf.String())
	var states []string
	for _, l := range logs {
		states = append(states, l.State)
	}
	wantStates := []string{"enqueued", "processing", "retry", "retry", "success"}
	if strings.Join(states, ",") != strings.Join(wantStates, ",") {
		t.Fatalf("states = %v, want %v", states, wantStates)
	}
}

func TestWorkerPool_DeadLettersAfterFourAttempts(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	pool, _, stderrBuf := newTestPool(t, rdb, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	key := IdempotencyKey("appointments.status_updated", "appt-dlq", "2026-06-01T12:01:00Z")
	pool.Enqueue(ctx, Job{
		IdempotencyKey: key,
		AppointmentID:  "appt-dlq",
		OccurredAt:     "2026-06-01T12:01:00Z",
		Payload:        json.RawMessage(`{"new_status":"done"}`),
	})

	waitUntil(t, 2*time.Second, func() bool {
		return calls.Load() == 4
	})
	pool.Stop()

	if mr.Exists(idempKey(key)) {
		t.Fatal("did not expect idempotency key to be marked done after dead-letter")
	}

	errLogs := decodeLogs(t, stderrBuf.String())
	if len(errLogs) != 1 {
		t.Fatalf("stderr log count = %d, want 1 (%s)", len(errLogs), stderrBuf.String())
	}
	if errLogs[0].State != "dead_letter" || errLogs[0].Message != "gateway returned 503" {
		t.Fatalf("unexpected dead_letter log: %+v", errLogs[0])
	}
	if got := errLogs[0].Extra["attempts"]; got != float64(4) {
		t.Fatalf("dead_letter attempts = %v, want 4", got)
	}
}

func TestWorkerPool_TerminalFailureOn400(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)

	pool, stdoutBuf, stderrBuf := newTestPool(t, rdb, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	key := IdempotencyKey("appointments.status_updated", "appt-400", "2026-06-01T12:02:00Z")
	pool.Enqueue(ctx, Job{
		IdempotencyKey: key,
		AppointmentID:  "appt-400",
		OccurredAt:     "2026-06-01T12:02:00Z",
		Payload:        json.RawMessage(`{"new_status":"done"}`),
	})

	waitUntil(t, 2*time.Second, func() bool {
		return calls.Load() == 1
	})
	pool.Stop()

	if calls.Load() != 1 {
		t.Fatalf("HTTP calls on 400 = %d, want 1 (no retries)", calls.Load())
	}
	if mr.Exists(idempKey(key)) {
		t.Fatal("did not expect idempotency key to be marked done on 400")
	}
	for _, l := range decodeLogs(t, stdoutBuf.String()) {
		if l.State == "retry" {
			t.Fatalf("did not expect retry log on 400: %+v", l)
		}
	}

	errLogs := decodeLogs(t, stderrBuf.String())
	if len(errLogs) != 1 || errLogs[0].State != "dead_letter" || errLogs[0].Message != "gateway returned 400" {
		t.Fatalf("unexpected stderr logs: %+v", errLogs)
	}
	if got := errLogs[0].Extra["attempts"]; got != float64(1) {
		t.Fatalf("dead_letter attempts = %v, want 1", got)
	}
}

func TestWorkerPool_IdempotencySkipsDuplicates(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	pool, stdoutBuf, _ := newTestPool(t, rdb, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	key := IdempotencyKey("appointments.status_updated", "appt-dup", "2026-06-01T12:03:00Z")
	job := Job{
		IdempotencyKey: key,
		AppointmentID:  "appt-dup",
		OccurredAt:     "2026-06-01T12:03:00Z",
		Payload:        json.RawMessage(`{"new_status":"done"}`),
	}
	pool.Enqueue(ctx, job)

	waitUntil(t, 2*time.Second, func() bool {
		val, err := rdb.Get(ctx, idempKey(key)).Result()
		return err == nil && val == "done"
	})

	// Second enqueue with same IdempotencyKey must be dropped without hitting gateway.
	pool.Enqueue(ctx, job)
	pool.Stop()

	if calls.Load() != 1 {
		t.Fatalf("HTTP calls = %d, want 1", calls.Load())
	}

	sawDroppedDup := false
	for _, l := range decodeLogs(t, stdoutBuf.String()) {
		if l.State == "dropped_duplicate" {
			sawDroppedDup = true
		}
	}
	if !sawDroppedDup {
		t.Fatalf("expected dropped_duplicate log line in stdout: %s", stdoutBuf.String())
	}
}

func TestIdempotencyKey_Deterministic(t *testing.T) {
	k1 := IdempotencyKey("appointments.status_updated", "id-1", "2026-06-01T00:00:00Z")
	k2 := IdempotencyKey("appointments.status_updated", "id-1", "2026-06-01T00:00:00Z")
	k3 := IdempotencyKey("appointments.status_updated", "id-2", "2026-06-01T00:00:00Z")
	if k1 != k2 {
		t.Fatalf("keys differ for identical inputs: %s != %s", k1, k2)
	}
	if k1 == k3 {
		t.Fatal("expected distinct keys for different IDs")
	}
	if len(k1) != 64 {
		t.Fatalf("SHA-256 hex len = %d, want 64", len(k1))
	}
}
