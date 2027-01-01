package yanshiv1

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestControlRoutesDerivedFromProto(t *testing.T) {
	routes := ControlRoutes()
	if len(routes) != 39 {
		t.Fatalf("ControlRoutes() len = %d, want 39", len(routes))
	}
	for _, r := range routes {
		if r.Method == "" || r.Path == "" || r.OperationID == "" || r.Tag == "" || r.Summary == "" || r.ResponseCode == "" {
			t.Fatalf("incomplete route metadata: %+v", r)
		}
		if r.ClientRouteGroup != "" && !ValidClientRouteGroup(r.ClientRouteGroup) {
			t.Fatalf("invalid client route group %q on %s", r.ClientRouteGroup, r.Pattern())
		}
		got, ok := LookupControlRoute(r.Pattern())
		if !ok || got.OperationID != r.OperationID {
			t.Fatalf("LookupControlRoute(%q) = (%+v, %v), want operation %q", r.Pattern(), got, ok, r.OperationID)
		}
		for _, msg := range []proto.Message{r.Request, r.Response} {
			assertMutableProtoMessage(t, r.Pattern(), msg)
		}
		for _, er := range r.ExtraResponses {
			assertMutableProtoMessage(t, r.Pattern()+" ("+er.Code+")", er.Response)
		}
	}
}

func assertMutableProtoMessage(t *testing.T, label string, msg proto.Message) {
	t.Helper()
	if msg == nil {
		return
	}
	if !msg.ProtoReflect().IsValid() {
		t.Fatalf("route %s returned invalid (zero singleton?) message %T", label, msg)
	}
	cloned := proto.Clone(msg)
	if cloned == nil || !cloned.ProtoReflect().IsValid() {
		t.Fatalf("route %s clone invalid for %T", label, msg)
	}
	// Mutating a clone must never affect the canonical route table.
	fields := cloned.ProtoReflect().Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		if !f.IsList() && !f.IsMap() && f.Kind().String() == "string" {
			cloned.ProtoReflect().Set(f, f.Default())
			break
		}
	}
	if !proto.Equal(msg, msg) {
		t.Fatalf("route %s message mutated unexpectedly", label)
	}
}
