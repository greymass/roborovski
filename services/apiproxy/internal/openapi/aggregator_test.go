package openapi

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/greymass/roborovski/services/apiproxy/internal/proxy"
)

func TestPublishedProxyRoutes(t *testing.T) {
	p := proxy.NewProxy(false)
	a := NewAggregator("", "", "test", time.Minute, p.BackendForPath)
	const activity = "/account/{account}/activity"
	const log = "/account/{account}/log"
	const primary = "http://actions"
	const fallback = "http://fallback"
	add := func(path, suffix, backend string) {
		t.Helper()
		if err := p.AddBackend(path, suffix, backend, 5, 0, nil, proxy.CircuitSettings{}); err != nil {
			t.Fatal(err)
		}
		a.AddRoute(path, backend)
	}
	add("/account/", "/activity", primary)
	add("/", "", fallback)
	got, err := a.mergeSpecs(map[string]map[string]any{
		primary:  {"paths": map[string]any{activity: primary, log: primary}},
		fallback: {"paths": map[string]any{activity: fallback, "/health": fallback, "/transaction/{id}": fallback}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var doc struct{ Paths map[string]string }
	if err := json.Unmarshal(got, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Paths) != 2 || doc.Paths[activity] != primary || doc.Paths["/transaction/{id}"] != fallback {
		t.Fatal(doc.Paths)
	}
}
