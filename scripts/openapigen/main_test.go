package main

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	ktarget "github.com/ruipengliu/yanshi/internal/kernel/target"
)

func TestOpenAPICoversAllHTTPAPIRoutes(t *testing.T) {
	reg, _ := ktarget.NewRegistry()
	srv := &httpapi.Server{
		ExecutionNegotiation: http.NotFoundHandler(),
		Targets:              reg,
	}
	docRoutes := map[string]bool{}
	for _, op := range v1.ControlRoutes() {
		docRoutes[op.Pattern()] = true
	}
	knownServerRoutes := map[string]bool{
		"POST /v1/internal/effects/check-execution": true,
		"POST /v1/snapshots":                        true,
		"GET /v1/snapshots/{id}":                    true,
		"GET /.well-known/yanshi-jwks.json":         true,
		"GET /healthz":                              true,
		"GET /livez":                                true,
		"GET /readyz":                               true,
	}
	for _, route := range srv.Routes() {
		knownServerRoutes[route] = true
		if !docRoutes[route] {
			t.Errorf("httpapi route %q missing from scripts/openapigen", route)
		}
	}
	for route := range docRoutes {
		if !knownServerRoutes[route] {
			t.Errorf("openapigen route %q not served by httpapi/gateway", route)
		}
	}
}

func TestOpenAPIGenerationIsDeterministicAndUpToDate(t *testing.T) {
	first := generate()
	second := generate()
	if !bytes.Equal(first, second) {
		t.Fatal("openapigen output is non-deterministic")
	}
	if !strings.Contains(string(first), "openapi: 3.1.0\n") {
		t.Fatal("missing openapi 3.1.0 header")
	}
	var parsed struct {
		OpenAPI    string         `yaml:"openapi"`
		Paths      map[string]any `yaml:"paths"`
		Components struct {
			Schemas map[string]any `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(first, &parsed); err != nil {
		t.Fatalf("generated OpenAPI is not valid YAML: %v", err)
	}
	if parsed.OpenAPI != "3.1.0" || len(parsed.Paths) < 25 || len(parsed.Components.Schemas) < 30 {
		t.Fatalf("unexpected OpenAPI structure: version=%q paths=%d schemas=%d", parsed.OpenAPI, len(parsed.Paths), len(parsed.Components.Schemas))
	}
	onDisk, err := os.ReadFile(filepath.Join("..", "..", target))
	if err != nil {
		t.Fatalf("read %s: %v (run `make gen`)", target, err)
	}
	if !bytes.Equal(first, onDisk) {
		t.Fatalf("%s is out of date; run `make gen`", target)
	}
}
