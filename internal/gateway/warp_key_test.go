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

func TestObserveKeyResultWARPKey429CoolsKey(t *testing.T) {
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	node := nodes.nodes[0]
	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, resp, nil)
	if got := node.failures.Load(); got != 1 {
		t.Fatalf("failures = %d, want 1", got)
	}
	if until := time.Unix(0, node.cooldownUntil.Load()); !until.After(time.Now()) {
		t.Fatalf("key was not cooled: cooldownUntil=%v", until)
	}
}

func TestObserveKeyResultWARPKey429HonorsRetryAfter(t *testing.T) {
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	node := nodes.nodes[0]
	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}}
	resp.Header.Set("Retry-After", "120")
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, resp, nil)
	remaining := time.Until(time.Unix(0, node.cooldownUntil.Load()))
	if remaining < 110*time.Second {
		t.Fatalf("Retry-After not honored: remaining=%v, want ~120s", remaining)
	}
}

func TestObserveKeyResultWARPSuccessClearsKeyCooldown(t *testing.T) {
	nodes := &upstreamNodes{nodes: []*upstreamNode{{key: "k"}}, cooldown: time.Minute}
	node := nodes.nodes[0]
	node.failures.Store(2)
	node.cooldownUntil.Store(time.Now().Add(time.Minute).UnixNano())
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}}
	(&Gateway{}).observeKeyResultWARP(context.Background(), nodes, node, resp, nil)
	if got := node.failures.Load(); got != 0 {
		t.Fatalf("failures = %d, want 0", got)
	}
	if got := node.cooldownUntil.Load(); got != 0 {
		t.Fatalf("cooldownUntil = %d, want 0", got)
	}
}
