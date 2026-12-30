package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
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

func TestAllWarpNodesCoolingOn(t *testing.T) {
	const scope = "2a09:bac5:33e5:14f0::/64"
	now := time.Now().UnixNano()
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "a"}, {key: "b"}}, cooldown: time.Minute}
	failed := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	nodes.MarkPairFailure(nodes.nodes[0], scope, failed)
	if nodes.allWarpNodesCoolingOn(scope, now) {
		t.Fatalf("allWarpNodesCoolingOn = true with one key outside the cooldown")
	}
	nodes.MarkPairFailure(nodes.nodes[1], scope, failed)
	if !nodes.allWarpNodesCoolingOn(scope, now) {
		t.Fatalf("allWarpNodesCoolingOn = false with every key cooling on scope")
	}
	// A bound key never traverses WARP and must not block retirement.
	nodes.nodes = append(nodes.nodes, &upstreamNode{key: "bound", bound: true})
	if !nodes.allWarpNodesCoolingOn(scope, now) {
		t.Fatalf("bound key blocked allWarpNodesCoolingOn")
	}
	if nodes.allWarpNodesCoolingOn("", now) {
		t.Fatalf("empty scope reported cooling")
	}
}

func TestRateLimitedResponse(t *testing.T) {
	resp := rateLimitedResponse(90 * time.Second)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got != strconv.Itoa(90) {
		t.Fatalf("Retry-After = %q, want 90", got)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if seconds := rateLimitedResponse(time.Nanosecond).Header.Get("Retry-After"); seconds != "1" {
		t.Fatalf("sub-second Retry-After = %q, want 1", seconds)
	}
}

func TestNodeCursorNextReadySkipsCoolingKeys(t *testing.T) {
	now := time.Now().UnixNano()
	ready := &upstreamNode{key: "ready"}
	cooling := &upstreamNode{key: "cooling"}
	cooling.cooldownUntil.Store(now + int64(time.Hour))
	pool := &upstreamNodes{nodes: []*upstreamNode{cooling, ready}, cooldown: time.Minute}
	transports := &proxyTransports{items: []*proxyTransport{{name: "direct"}}}
	transports.items[0].healthy.Store(true)
	pool.transports = transports
	cursor := nodeCursor{pool: pool}
	node, earliest := cursor.nextReady(now)
	if node != ready {
		t.Fatalf("nextReady returned %v, want ready key", node)
	}
	if earliest == 0 || earliest <= now {
		t.Fatalf("earliest = %d, want cooling deadline", earliest)
	}

	ready.cooldownUntil.Store(now + 30*int64(time.Second))
	// Consume the cooling key so the scan starts with it and finds only cooling.
	cursor = nodeCursor{pool: pool, next: 0}
	node, earliest = cursor.nextReady(now)
	if node != nil {
		t.Fatalf("nextReady returned %v with every key cooling", node)
	}
	if earliest != now+int64(30*time.Second) {
		t.Fatalf("earliest = %d, want %d", earliest, now+int64(30*time.Second))
	}
}

func TestNodeCursorNextReadyHonorsPairCooldowns(t *testing.T) {
	now := time.Now().UnixNano()
	const scopeA = "2a09:bac5:33e5:14f0::/64"
	const scopeB = "2a09:bac5:33e7:246e::/64"
	failed := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	a := &upstreamNode{key: "a"}
	b := &upstreamNode{key: "b"}
	pool := &upstreamNodes{nodes: []*upstreamNode{a, b}, cooldown: time.Minute}
	transports := &proxyTransports{items: []*proxyTransport{{name: "direct"}}}
	transports.items[0].healthy.Store(true)
	pool.transports = transports

	// Key a is cooling on every active exit; key b is cooling on only one.
	pool.MarkPairFailure(a, scopeA, failed)
	pool.MarkPairFailure(a, scopeB, failed)
	pool.MarkPairFailure(b, scopeA, failed)
	cursor := nodeCursor{pool: pool}
	node, _ := cursor.nextReadyWithEgresses(now, []string{scopeA, scopeB})
	if node != b {
		t.Fatalf("nextReadyWithEgresses returned %v, want key b with an available exit", node)
	}

	// Once every key is cooling on every exit, selection must report nil with
	// the earliest cooldown deadline instead of handing back an unusable key.
	pool.MarkPairFailure(b, scopeB, failed)
	cursor = nodeCursor{pool: pool}
	node, earliest := cursor.nextReadyWithEgresses(now, []string{scopeA, scopeB})
	if node != nil {
		t.Fatalf("nextReadyWithEgresses returned %v with every pair cooling", node)
	}
	if earliest <= now {
		t.Fatalf("earliest = %d, want a future pair cooldown deadline", earliest)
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
