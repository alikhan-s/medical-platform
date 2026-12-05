package main

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestSeenStore_RecordOrSeen(t *testing.T) {
	store := newSeenStore()

	if store.recordOrSeen("key-1") {
		t.Fatal("expected first call for key-1 to return false")
	}
	if !store.recordOrSeen("key-1") {
		t.Fatal("expected second call for key-1 to return true")
	}
	if store.recordOrSeen("key-2") {
		t.Fatal("expected first call for key-2 to return false")
	}
}

func TestSeenStore_ConcurrentAccess(t *testing.T) {
	store := newSeenStore()
	var firstCount atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !store.recordOrSeen("shared-key") {
				firstCount.Add(1)
			}
		}()
	}
	wg.Wait()

	if firstCount.Load() != 1 {
		t.Fatalf("firstCount = %d, want 1", firstCount.Load())
	}
}

func TestPortFromEnv(t *testing.T) {
	tests := []struct {
		name string
		val  string
		want int
	}{
		{name: "empty uses default", val: "", want: defaultPort},
		{name: "valid port", val: "9090", want: 9090},
		{name: "non-numeric uses default", val: "abc", want: defaultPort},
		{name: "out of range uses default", val: "70000", want: defaultPort},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GATEWAY_PORT", tc.val)
			if got := portFromEnv(); got != tc.want {
				t.Fatalf("portFromEnv() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestRawIfValid(t *testing.T) {
	if rawIfValid([]byte(`{"ok":true}`)) == nil {
		t.Fatal("expected valid JSON to be preserved")
	}
	if rawIfValid([]byte(`{bad json`)) != nil {
		t.Fatal("expected invalid JSON to return nil")
	}
}
