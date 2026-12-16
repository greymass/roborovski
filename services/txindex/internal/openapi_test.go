package internal

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPublishedOpenAPI(t *testing.T) {
	if err := InitOpenAPI("test"); err != nil {
		t.Fatal(err)
	}
	if err := ValidateOpenAPIRoutes(); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/openapi.json", nil)
	handleOpenAPI(rec, req)
	var doc struct {
		Paths      map[string]map[string]json.RawMessage
		Components struct{ Schemas map[string]json.RawMessage }
		Servers    []struct{ URL string }
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Servers) == 0 || doc.Servers[0].URL != "http://localhost:9430" {
		t.Fatalf("servers %+v", doc.Servers)
	}
	for path, methods := range registeredRoutes {
		for _, method := range methods {
			if doc.Paths[path][strings.ToLower(method)] == nil {
				t.Errorf("missing %s %s", method, path)
			}
		}
	}
	if strings.Contains(rec.Body.String(), "unique prefix") {
		t.Error("transaction lookups require full IDs")
	}
}
