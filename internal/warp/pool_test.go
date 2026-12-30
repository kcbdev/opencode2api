package warp

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"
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
	// refilling suppresses the background refill that has no newExit factory
	// in this unit test; the test only exercises the context-canceled wait.
	pool := &Pool{ctx: context.Background(), size: 2, changed: make(chan struct{}), refilling: true}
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

func TestRetireEgressPenalizesOnlyMatchingScope(t *testing.T) {
	target := testPoolExit("2a09:bac5:33e5:14f0::1")
	other := testPoolExit("2a09:bac5:33e7:246e::1")
	pool := &Pool{
		ctx:       context.Background(),
		size:      2,
		preload:   1,
		active:    []*exit{target, other},
		cooling:   map[string]time.Time{},
		changed:   make(chan struct{}),
		refilling: true,
		newExit: func(context.Context) (*exit, error) {
			return nil, errors.New("test stop")
		},
	}
	if got := pool.RetireEgress(target.egressKey(), "HTTP 429 (all keys cooling)"); got != 1 {
		t.Fatalf("RetireEgress = %d, want 1", got)
	}
	pool.wait.Wait()
	if len(pool.active) != 1 || pool.active[0] != other {
		t.Fatalf("active = %v, want only the unrelated exit", pool.active)
	}
	if !target.isPenalized() {
		t.Fatalf("target exit was not penalized")
	}
	if _, ok := pool.cooling[target.egressKey()]; !ok {
		t.Fatalf("target scope was not put in cooling")
	}
	if pool.RetireEgress("", "empty") != 0 {
		t.Fatalf("empty scope should retire nothing")
	}
}
