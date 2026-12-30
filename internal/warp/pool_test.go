package warp

import (
	"context"
	"errors"
	"net/netip"
	"testing"
)

func testPoolExit(address string) *exit {
	return &exit{egress: netip.MustParseAddr(address)}
}

func TestAcquireAvoidingSkipsCooledEgress(t *testing.T) {
	first := testPoolExit("2a09:bac5:33e5:14f0::1")
	second := testPoolExit("2a09:bac5:33e7:246e::1")
	pool := &Pool{ctx: context.Background(), size: 2, active: []*exit{first, second}}

	lease, err := pool.AcquireAvoiding(context.Background(), map[string]bool{first.egressKey(): true})
	if err != nil {
		t.Fatalf("AcquireAvoiding: %v", err)
	}
	if got := lease.EgressKey(); got != second.egressKey() {
		t.Fatalf("egress = %q, want %q", got, second.egressKey())
	}
	lease.Release()
}

func TestAcquireAvoidingAllAvoided(t *testing.T) {
	first := testPoolExit("2a09:bac5:33e5:14f0::1")
	second := testPoolExit("2a09:bac5:33e7:246e::1")
	pool := &Pool{ctx: context.Background(), size: 2, active: []*exit{first, second}}

	avoid := map[string]bool{first.egressKey(): true, second.egressKey(): true}
	if _, err := pool.AcquireAvoiding(context.Background(), avoid); !errors.Is(err, ErrEgressUnavailable) {
		t.Fatalf("err = %v, want ErrEgressUnavailable", err)
	}
	first.Release()
	second.Release()
}

func TestAcquireWithoutExitsWaitsForContext(t *testing.T) {
	pool := &Pool{ctx: context.Background(), size: 2, changed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pool.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func (e *exit) Release() {
	if e != nil {
		e.release()
	}
}
