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
		Addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 50001},
	})
}

func TestRateLimiter_AllowsNThenExhausted(t *testing.T) {
	mr := miniredis.RunT(t)
	t.Setenv("RATE_LIMIT_RPM", "4")

	rl := NewRateLimiter(mr.Addr(), "appointment")
	t.Cleanup(func() { _ = rl.Close() })

	interceptor := rl.UnaryServerInterceptor()
	calls := 0
	handler := func(ctx context.Context, req any) (any, error) {
		calls++
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/appointment.AppointmentService/ListAppointments"}

	for i := 0; i < 4; i++ {
		if _, err := interceptor(peerCtx("192.0.2.30"), struct{}{}, info, handler); err != nil {
			t.Fatalf("request %d unexpected error: %v", i+1, err)
		}
	}
	if calls != 4 {
		t.Fatalf("handler calls = %d, want 4", calls)
	}

	_, err := interceptor(peerCtx("192.0.2.30"), struct{}{}, info, handler)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("5th request code = %v, want ResourceExhausted", status.Code(err))
	}
	if calls != 4 {
		t.Fatalf("handler calls = %d after blocked request, want 4", calls)
	}
}

func TestRateLimiter_SlidingWindowResets(t *testing.T) {
	mr := miniredis.RunT(t)
	t.Setenv("RATE_LIMIT_RPM", "2")

	rl := NewRateLimiter(mr.Addr(), "appointment")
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
	info := &grpc.UnaryServerInfo{FullMethod: "/appointment.AppointmentService/GetAppointment"}
	ctx := peerCtx("198.51.100.8")

	for i := 0; i < 2; i++ {
		if _, err := interceptor(ctx, struct{}{}, info, handler); err != nil {
			t.Fatalf("request %d error = %v", i+1, err)
		}
	}
	if _, err := interceptor(ctx, struct{}{}, info, handler); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("3rd request code = %v, want ResourceExhausted", status.Code(err))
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

	rl := NewRateLimiter(mr.Addr(), "appointment")
	t.Cleanup(func() { _ = rl.Close() })
	mr.Close()

	interceptor := rl.UnaryServerInterceptor()
	calls := 0
	handler := func(ctx context.Context, req any) (any, error) {
		calls++
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/appointment.AppointmentService/ListAppointments"}

	for i := 0; i < 2; i++ {
		if _, err := interceptor(peerCtx("203.0.113.6"), struct{}{}, info, handler); err != nil {
			t.Fatalf("request %d with Redis down error = %v", i+1, err)
		}
	}
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
}
