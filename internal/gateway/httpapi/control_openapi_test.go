package httpapi

import (
	"encoding/json"
	"math"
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
// 把该产物与真实编码器的零值、命中、临界整数和最大整数逐字段比较。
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
				if _, ok := spec.Properties[string(fields.Get(j).Name())]; !ok {
					t.Fatalf("missing %s", fields.Get(j).Name())
				}
			}
			if strings.HasSuffix(name, "Request") {
				if spec.AdditionalProperties != false || decodeObject([]byte(`{"unknown":true}`), msg.Interface()) == nil {
					t.Fatal("request must reject unknown fields")
				}
				if req, ok := msg.Interface().(*v1.RespondInteractionRequest); ok {
					inline := spec.Properties["response"]
					if inline.Type != "" || inline.Format != "" || inline.Description == "" || len(spec.Properties["version"].OneOf) != 2 {
						t.Fatal("inline JSON or version schema")
					}
					if err := decodeObject([]byte(`{"response":{"k":1},"version":"9007199254740993"}`), req); err != nil || string(req.Response) != `{"k":1}` || req.Version != 9007199254740993 {
						t.Fatal("interaction request")
					}
				}
				return
			}
			required := spec.Required
			wire := func() map[string]any {
				raw, err := marshalControlJSON(msg.Interface())
				if err != nil {
					t.Fatal(err)
				}
				return jsonValue(t, raw).(map[string]any)
			}
			zero := wire()
			if status, ok := msg.Interface().(*v1.InputStatusResponse); ok {
				if len(zero) != 2 || spec.Else.MaxProperties != 2 || len(required) != 2 || !slices.Contains(required, "found") || !slices.Contains(required, "as_of_seq") {
					t.Fatal("miss shape")
				}
				status.Found = true
				required = slices.Concat(required, spec.Then.Required)
				zero = wire()
			}
			if len(zero) != len(required) {
				t.Fatalf("required %v, emitted %v", required, zero)
			}
			for _, key := range required {
				value, present := zero[key]
				prop := spec.Properties[key]
				nullable := slices.ContainsFunc(prop.OneOf, func(s wireSchema) bool { return s.Type == "null" })
				if !present || (value == nil) != nullable {
					t.Errorf("%s required/null mismatch", key)
				}
				if nullable && !slices.ContainsFunc(prop.OneOf, func(s wireSchema) bool {
					return s.Ref == "#/components/schemas/"+string(fields.ByName(protoreflect.Name(key)).Message().Name())
				}) {
					t.Errorf("%s nullable reference", key)
				}
			}
			for j := range fields.Len() {
				f := fields.Get(j)
				key := string(f.Name())
				prop := spec.Properties[key]
				if (key == "waiting" && !strings.Contains(prop.Description, "waiting_all")) || (key == "next_due" && !strings.Contains(prop.Description, "one-shot")) {
					t.Errorf("missing compatibility notes for %s", key)
				}
				if f.Kind() != protoreflect.Uint64Kind {
					continue
				}
				for _, n := range []uint64{1, 9007199254740991, 9007199254740992, math.MaxUint64} {
					msg.Set(f, protoreflect.ValueOfUint64(n))
					value := wire()[key]
					variants := prop.OneOf
					if len(variants) == 0 {
						variants = []wireSchema{prop}
					}
					decimal := strconv.FormatUint(n, 10)
					matches := 0
					for _, variant := range variants {
						if variant.Format != "uint64" {
							continue
						}
						switch variant.Type {
						case "string":
							if value == decimal && regexp.MustCompile(variant.Pattern).MatchString(decimal) {
								matches++
							}
						case "integer":
							if value == json.Number(decimal) && n <= variant.Maximum && variant.Maximum == 9007199254740991 {
								matches++
							}
						}
					}
					if matches != 1 {
						t.Errorf("%s=%d does not match a unique lossless schema", key, n)
					}
				}
			}
		})
	}
}
