package httpapi

import (
	"math"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"gopkg.in/yaml.v3"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

type wireSchema struct {
	Type                 string
	Format               string
	Description          string
	Pattern              string
	Maximum              uint64
	Ref                  string       `yaml:"$ref"`
	OneOf                []wireSchema `yaml:"oneOf"`
	Required             []string
	Properties           map[string]wireSchema
	AdditionalProperties any `yaml:"additionalProperties"`
	Then                 struct{ Required []string }
	Else                 struct {
		MaxProperties int `yaml:"maxProperties"`
	}
}

// openapigen 的确定性测试把磁盘产物与生成器逐字节比较。这里独立于元规则，
// 把该产物与真实 protojson 编码器的字段名、必填字段、临界整数和最大整数逐字段比较。
func TestOpenAPIControlWire(t *testing.T) {
	data, err := os.ReadFile("../../../api/openapi/yanshi.v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct{ Schemas map[string]wireSchema }
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	messages := v1.File_yanshi_v1_control_proto.Messages()
	for i := range messages.Len() {
		md := messages.Get(i)
		name := string(md.Name())
		t.Run(name, func(t *testing.T) {
			spec := doc.Components.Schemas[name]
			fields := md.Fields()
			if spec.Type != "object" || len(spec.Properties) != fields.Len() {
				t.Fatal("missing or stale schema")
			}
			mt, err := protoregistry.GlobalTypes.FindMessageByName(md.FullName())
			if err != nil {
				t.Fatal(err)
			}
			msg := mt.New()
			for j := range fields.Len() {
				f := fields.Get(j)
				if _, ok := spec.Properties[f.JSONName()]; !ok {
					t.Fatalf("missing %s", f.JSONName())
				}
			}
			if strings.HasSuffix(name, "Request") {
				if spec.AdditionalProperties != false || decodeObject([]byte(`{"unknown":true}`), msg.Interface()) == nil {
					t.Fatal("request must reject unknown fields")
				}
				if req, ok := msg.Interface().(*v1.RespondInteractionRequest); ok {
					inline := spec.Properties["response"]
					if inline.Type != "string" || inline.Format != "byte" || spec.Properties["version"].Type != "string" || spec.Properties["version"].Format != "uint64" {
						t.Fatalf("unexpected RespondInteractionRequest schema: response=%+v version=%+v", inline, spec.Properties["version"])
					}
					if err := decodeObject([]byte(`{"response":"eyJrIjoxfQ==","version":"9007199254740993"}`), req); err != nil || string(req.Response) != `{"k":1}` || req.Version != 9007199254740993 {
						t.Fatal("interaction request")
					}
				}
				return
			}
			if name == "InputStatusResponse" {
				found := false
				asOf := uint64(42)
				status := msg.Interface().(*v1.InputStatusResponse)
				status.Found = &found
				status.AsOfSeq = &asOf
				w := marshalWire(t, status)
				if len(w) != 2 || spec.Else.MaxProperties != 2 || len(spec.Required) != 2 ||
					!slices.Contains(spec.Required, "found") || !slices.Contains(spec.Required, "asOfSeq") {
					t.Fatalf("miss shape: %v", w)
				}
			}
			for j := range fields.Len() {
				f := fields.Get(j)
				key := f.JSONName()
				prop := spec.Properties[key]
				if key == "nextDue" && !strings.Contains(prop.Description, "one-shot") {
					t.Errorf("missing compatibility note for %s", key)
				}
				if f.Kind() != protoreflect.Uint64Kind {
					continue
				}
				if prop.Type != "string" || prop.Format != "uint64" {
					t.Fatalf("%s must be canonical ProtoJSON uint64 string, got %+v", key, prop)
				}
				re := regexp.MustCompile(prop.Pattern)
				for _, n := range []uint64{1, 9007199254740991, 9007199254740992, math.MaxUint64} {
					msg.Set(f, protoreflect.ValueOfUint64(n))
					value := marshalWire(t, msg.Interface())[key]
					decimal := strconv.FormatUint(n, 10)
					if value != decimal || !re.MatchString(decimal) {
						t.Errorf("%s=%d emitted %#v, want %q matching %q", key, n, value, decimal, prop.Pattern)
					}
				}
			}
		})
	}
}

func marshalWire(t *testing.T, msg interface{ ProtoReflect() protoreflect.Message }) map[string]any {
	t.Helper()
	raw, err := pj.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return jsonValue(t, raw).(map[string]any)
}

func TestControlRouteTableParity(t *testing.T) {
	reg, err := target.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{ExecutionNegotiation: http.NotFoundHandler(), Targets: reg}
	mounted := map[string]bool{executionCheckRoute: true}
	for _, r := range srv.Routes() {
		mounted[r] = true
	}
	jwtRoutes := map[string]bool{}
	specOps := map[string]bool{}
	for _, r := range v1.ControlRoutes() {
		pat := r.Pattern()
		specOps[pat] = true
		if r.Auth == v1.ControlAuthBusinessJWT {
			jwtRoutes[pat] = true
			if !mounted[pat] {
				t.Errorf("ControlRoutes JWT route %q not mounted on httpapi.Server", pat)
			}
			group, svcOnly, known := ClassifyClientRoute(pat)
			if !known || group != r.ClientRouteGroup || svcOnly != r.ServiceOnly {
				t.Errorf("ClassifyClientRoute(%q) = (%q, %v, %v), want (%q, %v, true)",
					pat, group, svcOnly, known, r.ClientRouteGroup, r.ServiceOnly)
			}
		}
	}
	for pat := range mounted {
		if !jwtRoutes[pat] {
			t.Errorf("mounted httpapi route %q missing from v1.ControlRoutes JWT entries", pat)
		}
	}

	data, err := os.ReadFile("../../../api/openapi/yanshi.v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	yamlOps := map[string]bool{}
	for p, methods := range doc.Paths {
		for m := range methods {
			yamlOps[strings.ToUpper(m)+" "+p] = true
		}
	}
	for pat := range specOps {
		if !yamlOps[pat] {
			t.Errorf("v1.ControlRoutes entry %q missing from OpenAPI YAML", pat)
		}
	}
	for pat := range yamlOps {
		if !specOps[pat] {
			t.Errorf("OpenAPI YAML operation %q missing from v1.ControlRoutes", pat)
		}
	}
}
