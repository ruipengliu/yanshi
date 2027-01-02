package main

import (
	"bytes"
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
		Targets: reg,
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

type openAPISchemaNode struct {
	Type                 string                       `yaml:"type"`
	Ref                  string                       `yaml:"$ref"`
	Title                string                       `yaml:"title"`
	Properties           map[string]openAPISchemaNode `yaml:"properties"`
	OneOf                []openAPISchemaNode          `yaml:"oneOf"`
	AnyOf                []openAPISchemaNode          `yaml:"anyOf"`
	AllOf                []openAPISchemaNode          `yaml:"allOf"`
	AdditionalProperties any                          `yaml:"additionalProperties"`
}

func TestOpenAPIHasNoUntypedObjectBlackholes(t *testing.T) {
	var doc struct {
		Paths map[string]map[string]struct {
			Parameters []struct {
				Name   string             `yaml:"name"`
				In     string             `yaml:"in"`
				Schema *openAPISchemaNode `yaml:"schema"`
			} `yaml:"parameters"`
			RequestBody *struct {
				Content map[string]struct {
					Schema *openAPISchemaNode `yaml:"schema"`
				} `yaml:"content"`
			} `yaml:"requestBody"`
			Responses map[string]struct {
				Content map[string]struct {
					Schema *openAPISchemaNode `yaml:"schema"`
				} `yaml:"content"`
			} `yaml:"responses"`
		} `yaml:"paths"`
		Components struct {
			Schemas map[string]openAPISchemaNode `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(generate(), &doc); err != nil {
		t.Fatalf("unmarshal generated OpenAPI: %v", err)
	}

	isUntypedBareObject := func(s *openAPISchemaNode) bool {
		return s.Type == "object" && s.Ref == "" && len(s.Properties) == 0 && len(s.OneOf) == 0 && len(s.AnyOf) == 0 && len(s.AllOf) == 0 && s.AdditionalProperties == nil
	}

	for _, name := range []string{
		"Event",
		"LiveDelta",
		"StreamCancelled",
		"UploadSnapshotResponse",
		"JWKSResponse",
		"JWKKey",
		"ErrorResponse",
	} {
		if _, ok := doc.Components.Schemas[name]; !ok {
			t.Errorf("components.schemas missing required schema %q", name)
		}
	}
	jwk := doc.Components.Schemas["JWKKey"]
	for _, field := range []string{"kty", "crv", "alg", "use", "kid", "x", "yanshi_purpose", "yanshi_domain"} {
		if _, ok := jwk.Properties[field]; !ok {
			t.Errorf("components.schemas.JWKKey missing JSON property %q", field)
		}
	}

	for path, methods := range doc.Paths {
		for method, op := range methods {
			verb := strings.ToUpper(method)
			for i, param := range op.Parameters {
				if param.Name == "" || param.In == "" {
					t.Errorf("%s %s parameter[%d] missing name or in (name=%q in=%q)", verb, path, i, param.Name, param.In)
				}
				if param.Schema == nil {
					t.Errorf("%s %s parameter %q has nil schema", verb, path, param.Name)
					continue
				}
				s := param.Schema
				if s.Type == "" && s.Ref == "" && len(s.OneOf) == 0 {
					t.Errorf("%s %s parameter %q has untyped schema", verb, path, param.Name)
				}
				if isUntypedBareObject(s) {
					t.Errorf("%s %s parameter %q has untyped bare object schema blackhole", verb, path, param.Name)
				}
			}
			if op.RequestBody != nil {
				for mime, media := range op.RequestBody.Content {
					if media.Schema == nil {
						t.Errorf("%s %s requestBody %s has nil schema", verb, path, mime)
						continue
					}
					s := media.Schema
					if s.Type == "" && s.Ref == "" && len(s.OneOf) == 0 && len(s.AnyOf) == 0 && len(s.AllOf) == 0 {
						t.Errorf("%s %s requestBody %s has untyped schema", verb, path, mime)
					}
					if isUntypedBareObject(s) {
						t.Errorf("%s %s requestBody %s has untyped bare object schema blackhole", verb, path, mime)
					}
				}
			}
			for code, resp := range op.Responses {
				for mime, media := range resp.Content {
					if media.Schema == nil {
						t.Errorf("%s %s response %s %s has nil schema", verb, path, code, mime)
						continue
					}
					if isUntypedBareObject(media.Schema) {
						t.Errorf("%s %s response %s %s has untyped bare object schema blackhole", verb, path, code, mime)
					}
				}
			}
		}
	}

	foundArtifactSessionHeader := false
	for _, param := range doc.Paths["/v1/artifacts/{id}"]["get"].Parameters {
		if param.Name == "X-Yanshi-Session" && param.In == "header" && param.Schema != nil && param.Schema.Type == "string" {
			foundArtifactSessionHeader = true
			break
		}
	}
	if !foundArtifactSessionHeader {
		t.Error("GET /v1/artifacts/{id} missing header parameter X-Yanshi-Session (type: string)")
	}

	assertResponseRef := func(path, method, code, mime, wantRef string) {
		t.Helper()
		media, ok := doc.Paths[path][method].Responses[code].Content[mime]
		if !ok || media.Schema == nil {
			t.Fatalf("%s %s response %s %s missing", strings.ToUpper(method), path, code, mime)
		}
		if media.Schema.Ref != wantRef {
			t.Errorf("%s %s response %s %s $ref = %q, want %q", strings.ToUpper(method), path, code, mime, media.Schema.Ref, wantRef)
		}
	}
	assertResponseRef("/readyz", "get", "503", "application/json", "#/components/schemas/ErrorResponse")
	assertResponseRef("/.well-known/yanshi-jwks.json", "get", "200", "application/jwk-set+json", "#/components/schemas/JWKSResponse")
	assertResponseRef("/.well-known/yanshi-jwks.json", "get", "503", "application/json", "#/components/schemas/ErrorResponse")
	assertResponseRef("/v1/snapshots", "post", "201", "application/json", "#/components/schemas/UploadSnapshotResponse")

	sseMedia, ok := doc.Paths["/v1/sessions/{id}/stream"]["get"].Responses["200"].Content["text/event-stream"]
	if !ok || sseMedia.Schema == nil {
		t.Fatal("GET /v1/sessions/{id}/stream 200 text/event-stream schema missing")
	}
	wantRefs := map[string]string{
		"event":            "#/components/schemas/Event",
		"delta":            "#/components/schemas/LiveDelta",
		"stream_cancelled": "#/components/schemas/StreamCancelled",
	}
	foundControl := false
	for _, branch := range sseMedia.Schema.OneOf {
		if wantRef, ok := wantRefs[branch.Title]; ok {
			if branch.Properties["data"].Ref != wantRef {
				t.Errorf("SSE frame %q data.$ref = %q, want %q", branch.Title, branch.Properties["data"].Ref, wantRef)
			}
			delete(wantRefs, branch.Title)
		}
		if branch.Title == "control" {
			foundControl = true
		}
	}
	if len(wantRefs) > 0 {
		t.Errorf("SSE oneOf missing typed frame branches: %v", wantRefs)
	}
	if !foundControl {
		t.Error("SSE oneOf missing control frame branch")
	}
}
