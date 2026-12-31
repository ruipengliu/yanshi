package controljson

import (
	"encoding/json"
	"math"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func TestFieldRulesMatchDescriptors(t *testing.T) {
	for name, rule := range rules {
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
		f, ok := d.(protoreflect.FieldDescriptor)
		if err != nil || !ok || !IsControl(f) {
			t.Errorf("unknown control field %s", name)
			continue
		}
		if rule.SafeNumber && f.Kind() != protoreflect.Uint64Kind {
			t.Errorf("numeric compatibility on %s", name)
		}
		if rule.RawJSON && (f.Kind() != protoreflect.BytesKind || f.IsList()) {
			t.Errorf("inline JSON on %s", name)
		}
		if rule.Nullable && (rule.OmitEmpty || !f.HasPresence() || f.IsList()) {
			t.Errorf("ambiguous nullability on %s", name)
		}
	}
}

func TestUint64Compatibility(t *testing.T) {
	for _, raw := range []string{`18446744073709551615`, `"18446744073709551615"`} {
		var n Uint64
		if err := json.Unmarshal([]byte(raw), &n); err != nil || n != math.MaxUint64 {
			t.Errorf("lost precision for %s", raw)
		}
	}
	for _, raw := range []string{`null`, `""`, `-1`, `1.0`, `1e1`, `"+1"`, `" 1"`, `18446744073709551616`, `"18446744073709551616"`} {
		n := Uint64(7)
		if err := json.Unmarshal([]byte(raw), &n); err == nil || n != 7 {
			t.Errorf("accepted or partially decoded %s", raw)
		}
	}
}
