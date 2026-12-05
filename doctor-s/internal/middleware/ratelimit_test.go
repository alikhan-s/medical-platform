package middleware

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func peerCtx(ip string) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{
		Addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 50000},
	})
}

func TestRateLimiter_AllowsNThenExhausted(t *testing.T) {
	mr := miniredis.RunT(t)
	t.Setenv("RATE_LIMIT_RPM", "5")

	rl := NewRateLimiter(mr.Addr(), "doctor")
	t.Cleanup(func() { _ = rl.Close() })

	interceptor := rl.UnaryServerInterceptor()
	calls := 0
	handler := func(ctx context.Context, req any) (any, error) {
		calls++
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/doctor.DoctorService/ListDoctors"}

	for i := 0; i < 5; i++ {
		resp, err := interceptor(peerCtx("192.0.2.10"), struct{}{}, info, handler)
		if err != nil {
			t.Fatalf("request %d unexpected error: %v", i+1, err)
		}
		if resp != "ok" {
			t.Fatalf("request %d resp = %v, want ok", i+1, resp)
		}
	}
	if calls != 5 {
		t.Fatalf("handler calls = %d, want 5", calls)
	}

	// 6th request from same IP must fail with ResourceExhausted without calling handler.
	_, err := interceptor(peerCtx("192.0.2.10"), struct{}{}, info, handler)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("6th request code = %v, want %v (err=%v)", status.Code(err), codes.ResourceExhausted, err)
	}
	if calls != 5 {
		t.Fatalf("handler calls = %d after blocked request, want 5", calls)
	}

	// Different IP has an independent budget.
	if _, err := interceptor(peerCtx("192.0.2.20"), struct{}{}, info, handler); err != nil {
		t.Fatalf("different IP unexpected error: %v", err)
	}
	if calls != 6 {
		t.Fatalf("handler calls = %d, want 6", calls)
	}
}

func TestRateLimiter_SlidingWindowResets(t *testing.T) {
	mr := miniredis.RunT(t)
	t.Setenv("RATE_LIMIT_RPM", "3")

	rl := NewRateLimiter(mr.Addr(), "doctor")
	t.Cleanup(func() { _ = rl.Close() })

	var mu sync.Mutex
	cur := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	rl.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}

	interceptor := rl.UnaryServerInterceptor()
	handler := func(ctx context.Context, req any) (any, error) { return "ok", nil }
	info := &grpc.UnaryServerInfo{FullMethod: "/doctor.DoctorService/GetDoctor"}
	ctx := peerCtx("198.51.100.7")

	for i := 0; i < 3; i++ {
		if _, err := interceptor(ctx, struct{}{}, info, handler); err != nil {
			t.Fatalf("request %d error = %v", i+1, err)
		}
	}
	if _, err := interceptor(ctx, struct{}{}, info, handler); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("4th request code = %v, want ResourceExhausted", status.Code(err))
	}

	mu.Lock()
	cur = cur.Add(61 * time.Second)
	mu.Unlock()

	if _, err := interceptor(ctx, struct{}{}, info, handler); err != nil {
		t.Fatalf("post-window request error = %v", err)
	}
}

func TestRateLimiter_FailsOpenWhenRedisDown(t *testing.T) {
	mr := miniredis.RunT(t)
	t.Setenv("RATE_LIMIT_RPM", "1")

	rl := NewRateLimiter(mr.Addr(), "doctor")
	t.Cleanup(func() { _ = rl.Close() })
	mr.Close()

	interceptor := rl.UnaryServerInterceptor()
	calls := 0
	handler := func(ctx context.Context, req any) (any, error) {
		calls++
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/doctor.DoctorService/ListDoctors"}

	for i := 0; i < 3; i++ {
		if _, err := interceptor(peerCtx("203.0.113.5"), struct{}{}, info, handler); err != nil {
			t.Fatalf("request %d with Redis down returned error: %v", i+1, err)
		}
	}
	if calls != 3 {
		t.Fatalf("handler calls = %d, want 3 (fail-open)", calls)
	}
}
