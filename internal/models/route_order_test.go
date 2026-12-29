package models

import (
	"testing"

	"opencode2api/internal/config"
	wire "opencode2api/internal/protocol"
)

func TestRouteKeysFirstWithAnonymousFallback(t *testing.T) {
	model := "deepseek-v4.1-flash-free"
	catalog := Catalog(config.TierGo, nil)
	native := map[config.Tier]map[string]wire.Protocol{
		config.TierZen: {model: wire.Chat},
		config.TierGo:  {model: wire.Chat},
	}
	catalog.ReplaceWithCapabilities([]string{model}, []string{model}, native, nil, nil)

	t.Run("keys first then anonymous fallback", func(t *testing.T) {
		route, err := catalog.Route(model, true, true, true)
		if err != nil {
			t.Fatalf("Route returned error: %v", err)
		}
		if route.Anonymous {
			t.Fatalf("route should not start anonymous when keys exist: %+v", route)
		}
		if !route.AnonymousFallback {
			t.Fatalf("route should carry anonymous fallback: %+v", route)
		}
		if route.Tier != config.TierGo {
			t.Fatalf("preferred tier = %q, want %q", route.Tier, config.TierGo)
		}
		if len(route.KeyTiers) != 2 || route.KeyTiers[0] != config.TierGo || route.KeyTiers[1] != config.TierZen {
			t.Fatalf("key tiers = %v, want [go zen]", route.KeyTiers)
		}
		if route.Protocols[config.TierZen] == "" {
			t.Fatalf("anonymous fallback needs a Zen protocol: %v", route.Protocols)
		}
	})

	t.Run("anonymous disabled removes fallback", func(t *testing.T) {
		route, err := catalog.Route(model, true, false, false)
		if err != nil {
			t.Fatalf("Route returned error: %v", err)
		}
		if route.Anonymous || route.AnonymousFallback {
			t.Fatalf("route should be key-only when anonymous is disabled: %+v", route)
		}
	})

	t.Run("no keys keeps anonymous first", func(t *testing.T) {
		route, err := catalog.Route(model, false, false, true)
		if err != nil {
			t.Fatalf("Route returned error: %v", err)
		}
		if !route.Anonymous {
			t.Fatalf("route should start anonymous without keys: %+v", route)
		}
		if route.AnonymousFallback {
			t.Fatalf("anonymous-first route should not set AnonymousFallback: %+v", route)
		}
	})
}
