package gateway

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestWarpReportsExit(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		retireOn429 bool
		want        bool
	}{
		{"key lane 429 leaves exit in pool", http.StatusTooManyRequests, false, false},
		{"key lane 403 retires exit", http.StatusForbidden, false, true},
		{"anonymous lane 429 retires exit", http.StatusTooManyRequests, true, true},
		{"anonymous lane 403 retires exit", http.StatusForbidden, true, true},
		{"success is not reported", http.StatusOK, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := warpReportsExit(tc.status, tc.retireOn429); got != tc.want {
				t.Fatalf("warpReportsExit(%d, %v) = %v, want %v", tc.status, tc.retireOn429, got, tc.want)
			}
		})
	}
}

func TestObserveKeyResultWARPKey429CoolsOnlyPair(t *testing.T) {
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	node := nodes.nodes[0]
	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, "warp:2a09:bac5:33e5:14f0::/64", resp, nil)
	if got := node.failures.Load(); got != 0 {
		t.Fatalf("global failures = %d, want 0", got)
	}
	if until := node.cooldownUntil.Load(); until != 0 {
		t.Fatalf("key was globally cooled: cooldownUntil=%v", time.Unix(0, until))
	}
	cooling := node.cooledEgresses(time.Now().UnixNano())
	if !cooling["2a09:bac5:33e5:14f0::/64"] {
		t.Fatalf("pair was not cooled: cooling=%v", cooling)
	}
	if cooling["2a09:bac5:33e7:246e::/64"] {
		t.Fatalf("unrelated egress was cooled: cooling=%v", cooling)
	}
	egresses := []string{"2a09:bac5:33e5:14f0::/64", "2a09:bac5:33e7:246e::/64"}
	if got := node.effectiveUntil(time.Now().UnixNano(), egresses); got != 0 {
		t.Fatalf("key should stay ready on another exit: effectiveUntil=%d", got)
	}
	egresses = []string{"2a09:bac5:33e5:14f0::/64"}
	if got := node.effectiveUntil(time.Now().UnixNano(), egresses); got <= time.Now().UnixNano() {
		t.Fatalf("key should be cooling on the only active exit: effectiveUntil=%d", got)
	}
}

func TestObserveKeyResultWARPKey429HonorsRetryAfter(t *testing.T) {
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	node := nodes.nodes[0]
	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	resp.Header.Set("Retry-After", "120")
	const scope = "2a09:bac5:33e5:14f0::/64"
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, "warp:"+scope, resp, nil)
	node.pairMu.Lock()
	until := node.pairUntil[scope]
	node.pairMu.Unlock()
	remaining := time.Until(time.Unix(0, until))
	if remaining < 110*time.Second {
		t.Fatalf("Retry-After not honored: remaining=%v, want ~120s", remaining)
	}
	if got := node.cooldownUntil.Load(); got != 0 {
		t.Fatalf("global cooldown = %d, want 0", got)
	}
}

func TestObserveKeyResultWARPSuccessClearsKeyCooldown(t *testing.T) {
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	node := nodes.nodes[0]
	const scope = "2a09:bac5:33e5:14f0::/64"
	failed := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, "warp:"+scope, failed, nil)
	node.failures.Store(2)
	node.cooldownUntil.Store(time.Now().Add(time.Minute).UnixNano())
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}}
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, "warp:"+scope, resp, nil)
	if got := node.failures.Load(); got != 0 {
		t.Fatalf("failures = %d, want 0", got)
	}
	if got := node.cooldownUntil.Load(); got != 0 {
		t.Fatalf("cooldownUntil = %d, want 0", got)
	}
	if cooling := node.cooledEgresses(time.Now().UnixNano()); len(cooling) != 0 {
		t.Fatalf("pair cooldown was not cleared: %v", cooling)
	}
}

func TestUpstreamNodesInheritPairCooldowns(t *testing.T) {
	previous := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	const scope = "2a09:bac5:33e5:14f0::/64"
	failed := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	previous.MarkPairFailure(previous.nodes[0], scope, failed)
	previous.nodes[0].failures.Store(3)
	previous.nodes[0].cooldownUntil.Store(time.Now().Add(time.Minute).UnixNano())

	next := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	next.inheritFrom(previous)
	if got := next.nodes[0].failures.Load(); got != 3 {
		t.Fatalf("failures = %d, want 3", got)
	}
	if got := next.nodes[0].cooldownUntil.Load(); got == 0 {
		t.Fatalf("global cooldown was not inherited")
	}
	if cooling := next.nodes[0].cooledEgresses(time.Now().UnixNano()); !cooling[scope] {
		t.Fatalf("pair cooldown was not inherited: %v", cooling)
	}
}
