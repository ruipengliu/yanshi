package yanshiv2

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func dispatchFixture() *ControlledDispatch {
	return &ControlledDispatch{
		ProtocolVersion: 1,
		Request: &DispatchRequest{
			EffectId: "effect", DeliveryNo: 1, DispatchEpoch: 2,
			CapabilityId: "send", CapabilityVersion: "v2", ParamsSha256: strings.Repeat("ab01", 16),
			Deadline: &timestamppb.Timestamp{Seconds: 123, Nanos: 456},
		},
		Command: &BoundCommand{
			SessionId: "session", ExecId: "exec", BusinessLine: "line", EndUser: "user",
			AdapterId: "a2a", Recipient: "recipient", Resource: "resource", Operation: "send",
			CanonicalizerVersion: "jcs", PolicyVersion: "v1", ReceiverId: "receiver",
			ProjectionSha256: strings.Repeat("cd23", 16), DataLabels: []string{"a", "b"},
			Payload: &BoundCommand_Json{Json: &JsonCommand{
				ParamsJson: []byte("{}"), SafetyProjection: &SafetyProjection{Texts: []string{"a", "b"}},
			}},
		},
		Authorization: &Authorization{
			ExecutionProof: "execution",
			Approval: &Authorization_Approved{Approved: &ApprovedExecution{
				ApprovalProof: "approval", Approver: "approver",
			}},
		},
	}
}

func preparedFixture() *ControlledDispatch {
	d := dispatchFixture()
	d.Command.Payload = &BoundCommand_Prepared{Prepared: &PrepareResponse{
		ImmutableCommand: []byte("command"), DisplayManifestJcs: []byte("{}"),
		ResourceVersion: "r1", SafetyProjection: &SafetyProjection{},
	}}
	return d
}

func checkRequestFixture() *ExecutionCheckRequest {
	return &ExecutionCheckRequest{
		SessionId: "session", EffectId: "effect", ExecutionProof: "execution", DispatchEpoch: 2, DeliveryNo: 1,
	}
}

func checkResponseFixture() *ExecutionCheckResponse {
	return &ExecutionCheckResponse{Authorized: true, ValidUntil: &timestamppb.Timestamp{Seconds: 1, Nanos: 999999999}}
}

func marshalWire(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func marshalJSON(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := protojson.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func requireRejected[T proto.Message](t *testing.T, raw []byte, decode func([]byte) (T, error)) {
	t.Helper()
	got, err := decode(raw)
	var ce *ContractDecodeError
	if got.ProtoReflect().IsValid() || !errors.As(err, &ce) {
		t.Fatalf("expected nil and ContractDecodeError, got %v, %v", got, err)
	}
}

func checkEncodings[T proto.Message](t *testing.T, msg T, binary, json func([]byte) (T, error), valid bool) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		raw    []byte
		decode func([]byte) (T, error)
	}{
		{"wire", marshalWire(t, msg), binary},
		{"JSON", marshalJSON(t, msg), json},
	} {
		if !valid {
			requireRejected(t, tc.raw, tc.decode)
			continue
		}
		got, err := tc.decode(tc.raw)
		if err != nil || !proto.Equal(got, msg) {
			t.Fatalf("%s round trip: got %v, %v, want %v", tc.name, got, err, msg)
		}
	}
}

func TestControlledDispatchRoundTrip(t *testing.T) {
	exempt := dispatchFixture()
	exempt.Authorization.Approval = &Authorization_Exempt{Exempt: &ExemptExecution{}}
	exempt.Command.DataLabels = nil
	for _, d := range []*ControlledDispatch{dispatchFixture(), exempt, preparedFixture()} {
		checkEncodings(t, d, DecodeControlledDispatchProto, DecodeControlledDispatchJSON, true)
	}
	checkEncodings(t, checkRequestFixture(), DecodeExecutionCheckRequestProto, DecodeExecutionCheckRequestJSON, true)
	for _, r := range []*ExecutionCheckResponse{checkResponseFixture(), {RejectionCode: "revoked"}} {
		checkEncodings(t, r, DecodeExecutionCheckResponseProto, DecodeExecutionCheckResponseJSON, true)
	}
}

// 每次仅清除一个字段，检查两个解码器都执行同样的语义校验。
func checkRequiredFields[T proto.Message](t *testing.T, msg T, binary, json func([]byte) (T, error), paths ...string) {
	t.Helper()
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			m := proto.CloneOf(msg)
			fields := strings.Split(path, ".")
			parent := m.ProtoReflect()
			for i, name := range fields {
				f := parent.Descriptor().Fields().ByName(protoreflect.Name(name))
				if f == nil || !parent.Has(f) {
					t.Fatalf("missing fixture field %q", name)
				}
				if i == len(fields)-1 {
					parent.Clear(f)
				} else {
					parent = parent.Get(f).Message()
				}
			}
			checkEncodings(t, m, binary, json, false)
		})
	}
}

func TestControlledDispatchRequiredFields(t *testing.T) {
	checkRequiredFields(t, dispatchFixture(), DecodeControlledDispatchProto, DecodeControlledDispatchJSON,
		"protocol_version", "request", "command", "authorization",
		"request.effect_id", "request.delivery_no", "request.dispatch_epoch",
		"request.capability_id", "request.capability_version", "request.params_sha256", "request.deadline",
		"command.session_id", "command.exec_id", "command.business_line", "command.end_user",
		"command.adapter_id", "command.recipient", "command.resource", "command.operation",
		"command.canonicalizer_version", "command.projection_sha256", "command.policy_version", "command.receiver_id",
		"command.json", "command.json.params_json", "command.json.safety_projection",
		"authorization.execution_proof", "authorization.approved", "authorization.approved.approval_proof",
		"authorization.approved.approver")
	checkRequiredFields(t, preparedFixture(), DecodeControlledDispatchProto, DecodeControlledDispatchJSON,
		"command.prepared.immutable_command", "command.prepared.display_manifest_jcs",
		"command.prepared.resource_version", "command.prepared.safety_projection")
	checkRequiredFields(t, checkRequestFixture(), DecodeExecutionCheckRequestProto, DecodeExecutionCheckRequestJSON,
		"session_id", "effect_id", "dispatch_epoch", "delivery_no", "execution_proof")
}

func TestControlledDispatchInvalidValues(t *testing.T) {
	if ValidateControlledDispatch(nil) == nil {
		t.Fatal("accepted nil dispatch")
	}
	for name, mutate := range map[string]func(*ControlledDispatch){
		"version":              func(d *ControlledDispatch) { d.ProtocolVersion = 2 },
		"short params":         func(d *ControlledDispatch) { d.Request.ParamsSha256 = "a" },
		"uppercase params":     func(d *ControlledDispatch) { d.Request.ParamsSha256 = strings.Repeat("A", 64) },
		"short projection":     func(d *ControlledDispatch) { d.Command.ProjectionSha256 = "abcd" },
		"uppercase projection": func(d *ControlledDispatch) { d.Command.ProjectionSha256 = strings.Repeat("F", 64) },
		"nonhex":               func(d *ControlledDispatch) { d.Command.ProjectionSha256 = strings.Repeat("g", 64) },
		"label order":          func(d *ControlledDispatch) { d.Command.DataLabels = []string{"b", "a"} },
		"label duplicate":      func(d *ControlledDispatch) { d.Command.DataLabels = []string{"a", "a"} },
		"empty label":          func(d *ControlledDispatch) { d.Command.DataLabels = []string{"", "b"} },
	} {
		t.Run(name, func(t *testing.T) {
			d := dispatchFixture()
			mutate(d)
			checkEncodings(t, d, DecodeControlledDispatchProto, DecodeControlledDispatchJSON, false)
		})
	}
	d := preparedFixture()
	d.Command.GetPrepared().RejectionCode = "denied"
	checkEncodings(t, d, DecodeControlledDispatchProto, DecodeControlledDispatchJSON, false)
	for _, payload := range []isBoundCommand_Payload{
		&BoundCommand_Json{}, &BoundCommand_Prepared{}, (*BoundCommand_Json)(nil), (*BoundCommand_Prepared)(nil),
	} {
		d := dispatchFixture()
		d.Command.Payload = payload
		if ValidateControlledDispatch(d) == nil {
			t.Errorf("accepted empty %T", payload)
		}
	}
	for _, approval := range []isAuthorization_Approval{
		&Authorization_Approved{}, &Authorization_Exempt{}, (*Authorization_Approved)(nil), (*Authorization_Exempt)(nil),
	} {
		d := dispatchFixture()
		d.Authorization.Approval = approval
		if ValidateControlledDispatch(d) == nil {
			t.Errorf("accepted empty %T", approval)
		}
	}
}

func TestExecutionCheckInvalidResponse(t *testing.T) {
	conflict := checkResponseFixture()
	conflict.RejectionCode = "revoked"
	for _, r := range []*ExecutionCheckResponse{{}, {Authorized: true}, conflict} {
		checkEncodings(t, r, DecodeExecutionCheckResponseProto, DecodeExecutionCheckResponseJSON, false)
	}
	requireRejected(t, []byte(`{"authorized":true,"validUntil":"2026-02-30T00:00:00Z"}`), DecodeExecutionCheckResponseJSON)
	for _, ts := range []*timestamppb.Timestamp{{Seconds: 253402300800}, {Nanos: -1}, {Nanos: 1000000000}} {
		d := dispatchFixture()
		d.Request.Deadline = ts
		requireRejected(t, marshalWire(t, d), DecodeControlledDispatchProto)
		r := &ExecutionCheckResponse{Authorized: true, ValidUntil: ts}
		requireRejected(t, marshalWire(t, r), DecodeExecutionCheckResponseProto)
		r.Authorized, r.RejectionCode = false, "denied"
		requireRejected(t, marshalWire(t, r), DecodeExecutionCheckResponseProto)
	}
}

func TestDecodeInboxItemProto(t *testing.T) {
	direct := &InboxItem{Item: &InboxItem_Invoke{Invoke: &Invoke{CallId: "old"}}}
	call := &ControlledInvoke{CallId: "new", Dispatch: dispatchFixture()}
	controlled := &InboxItem{Item: &InboxItem_ControlledInvoke{ControlledInvoke: call}}
	forget := &InboxItem{Item: &InboxItem_ForgetSession{ForgetSession: &ForgetSession{CallId: "forget_s1", SessionId: "s1"}}}
	for _, item := range []*InboxItem{direct, controlled, forget} {
		raw := marshalWire(t, item)
		got, err := DecodeInboxItemProto(raw)
		if err != nil || !proto.Equal(got, item) {
			t.Fatalf("inbox round trip: %v, %v", got, err)
		}
		requireRejected(t, append(raw, raw...), DecodeInboxItemProto)
	}
	requireRejected(t, nil, DecodeInboxItemProto)
	requireRejected(t, append(marshalWire(t, direct), marshalWire(t, controlled)...), DecodeInboxItemProto)
	direct.GetInvoke().Deadline = &timestamppb.Timestamp{Nanos: -1}
	requireRejected(t, marshalWire(t, direct), DecodeInboxItemProto)
	forget.GetForgetSession().SessionId = ""
	requireRejected(t, marshalWire(t, forget), DecodeInboxItemProto)
	forget.GetForgetSession().SessionId = "s1"
	forget.GetForgetSession().CallId = ""
	requireRejected(t, marshalWire(t, forget), DecodeInboxItemProto)
	call.CallId = ""
	requireRejected(t, marshalWire(t, controlled), DecodeInboxItemProto)
	call.CallId = "new"
	call.Dispatch.ProtocolVersion = 3
	requireRejected(t, marshalWire(t, controlled), DecodeInboxItemProto)
	call.Dispatch = nil
	requireRejected(t, marshalWire(t, controlled), DecodeInboxItemProto)
}

func wireVarint(n protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(nil, n, protowire.VarintType), v)
}

func wireBytes(n protowire.Number, v []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), v)
}

func TestControlledDispatchStrictWire(t *testing.T) {
	d := dispatchFixture()
	raw := marshalWire(t, d)
	for _, extra := range [][]byte{
		wireVarint(99, 1), wireBytes(1, nil), wireVarint(1, 1), wireBytes(2, nil), {0x80},
	} {
		requireRejected(t, append(raw, extra...), DecodeControlledDispatchProto)
	}
	// 越界后截断为合法值 1，不能靠重复字段或语义检查拒绝。
	d.ProtocolVersion = 0
	requireRejected(t, append(marshalWire(t, d), wireVarint(1, 1<<32+1)...), DecodeControlledDispatchProto)
	d = dispatchFixture()
	d.Request.Deadline.Nanos = 0
	d.Request.Deadline.ProtoReflect().SetUnknown(wireVarint(2, 1<<32+1))
	requireRejected(t, marshalWire(t, d), DecodeControlledDispatchProto)

	// 将额外字段注入嵌套消息，确保普通解码的最后一个分支单独看仍合法。
	d = dispatchFixture()
	for _, tc := range []struct {
		parent proto.Message
		extra  []byte
	}{
		{d.Command, wireBytes(11, marshalWire(t, preparedFixture().Command.GetPrepared()))},
		{d.Authorization, wireBytes(4, nil)},
		{d.Authorization, wireBytes(3, nil)},
		{d.Command.GetJson().SafetyProjection, wireBytes(90, nil)},
		{d.Command.GetJson().SafetyProjection, wireVarint(4, 1)}, // recipient 必须是字符串
		{d.Authorization, wireBytes(2, nil)},                     // revocation_epoch 必须是 varint
		{d.Request, wireVarint(2, 2)},
		{d.Request.Deadline, wireVarint(2, 123)},
	} {
		tc.parent.ProtoReflect().SetUnknown(tc.extra)
		requireRejected(t, marshalWire(t, d), DecodeControlledDispatchProto)
		tc.parent.ProtoReflect().SetUnknown(nil)
	}
	req := marshalWire(t, checkRequestFixture())
	requireRejected(t, append(req, wireBytes(1, []byte("other"))...), DecodeExecutionCheckRequestProto)
	resp := marshalWire(t, checkResponseFixture())
	requireRejected(t, append(resp, wireVarint(2, 1)...), DecodeExecutionCheckResponseProto)
	requireRejected(t, append(wireVarint(2, 2), wireBytes(4, nil)...), DecodeExecutionCheckResponseProto)
}

func TestDispatchWireRepeatedFields(t *testing.T) {
	versions := &DispatchFeatures{SupportedVersions: []uint32{1, 300}}
	var got DispatchFeatures
	mixed := append(marshalWire(t, versions), wireVarint(1, 2)...)
	if err := unmarshalContractProto(mixed, &got); err != nil || !proto.Equal(&got, &DispatchFeatures{SupportedVersions: []uint32{1, 300, 2}}) {
		t.Fatalf("mixed packed and unpacked versions: %v, %v", &got, err)
	}
	for _, packed := range [][]byte{{0x80}, protowire.AppendVarint([]byte{1}, 1<<32)} {
		if err := unmarshalContractProto(wireBytes(1, packed), &got); err == nil {
			t.Fatal("accepted malformed packed values")
		}
	}
	spec := &AdapterCapabilitySpec{OptionalMeta: map[string]string{"a": "1", "b": "2"}}
	var result AdapterCapabilitySpec
	if err := unmarshalContractProto(marshalWire(t, spec), &result); err != nil || !proto.Equal(&result, spec) {
		t.Fatalf("map round trip: %v, %v", &result, err)
	}
	for _, n := range []protowire.Number{1, 2} {
		entry := append(wireBytes(n, []byte("a")), wireBytes(n, []byte("b"))...)
		if err := unmarshalContractProto(wireBytes(10, entry), &result); err == nil {
			t.Fatal("accepted duplicate map entry field")
		}
	}
	if err := unmarshalContractProto(wireVarint(4, 99), &result); err == nil {
		t.Fatal("accepted unknown enum")
	}
	// 严格解码同样拒绝能力声明中的重复标量字段。
	spec.CapabilityId, spec.CapabilityVersion, spec.CanonicalizerVersion = "old", "v1", "jcs"
	raw := append(marshalWire(t, spec), wireBytes(1, []byte("new"))...)
	if _, err := DecodeAdapterCapabilitySpecProto(raw); err == nil {
		t.Fatal("accepted duplicate scalar field in capability spec")
	}
}

func TestControlledDispatchStrictJSON(t *testing.T) {
	d := dispatchFixture()
	raw := string(marshalJSON(t, d))
	prepared := string(marshalJSON(t, preparedFixture().Command.GetPrepared()))
	for _, tc := range []struct{ field, prefix string }{
		{`"protocolVersion":`, `"protocolVersion":1,`},
		{`"protocolVersion":`, `"protocol_version":1,`},
		{`"effectId":`, `"unknown":true,`},
		{`"effectId":`, `"effectId":"other",`},
		{`"json":`, `"prepared":` + prepared + ","},
		{`"approved":`, `"exempt":{},`},
	} {
		invalid := strings.Replace(raw, tc.field, tc.prefix+tc.field, 1)
		if raw == invalid {
			t.Fatalf("missing JSON field %s", tc.field)
		}
		requireRejected(t, []byte(invalid), DecodeControlledDispatchJSON)
	}
	req := marshalJSON(t, checkRequestFixture())
	requireRejected(t, append([]byte(`{"sessionId":"other",`), req[1:]...), DecodeExecutionCheckRequestJSON)
	requireRejected(t, []byte(`{"rejectionCode":"denied","extra":1}`), DecodeExecutionCheckResponseJSON)
}

func TestGatewayMessageInvokeCompatibility(t *testing.T) {
	legacy := &GatewayMessage{Msg: &GatewayMessage_Invoke{Invoke: &Invoke{
		SessionId: "s", ExecId: "e", CallId: "c", Capability: "x", ArgumentsJson: "{}",
		Deadline: &timestamppb.Timestamp{Seconds: 1},
	}}}
	// 旧 GatewayMessage 的字段 2，内部 Invoke 的字段 1 至 6。
	golden := []byte("\x12\x14\x0a\x01s\x12\x01e\x1a\x01c\x22\x01x\x2a\x02{}\x32\x02\x08\x01")
	if raw := marshalWire(t, legacy); !bytes.Equal(raw, golden) {
		t.Fatalf("legacy invoke wire changed: %x", raw)
	}
	var decoded GatewayMessage
	if err := proto.Unmarshal(golden, &decoded); err != nil || !proto.Equal(&decoded, legacy) {
		t.Fatalf("legacy invoke round trip: %v, %v", &decoded, err)
	}
	controlled := &GatewayMessage{Msg: &GatewayMessage_ControlledInvoke{ControlledInvoke: &ControlledInvoke{
		CallId: "c", Dispatch: dispatchFixture(),
	}}}
	raw := marshalWire(t, controlled)
	if err := proto.Unmarshal(raw, &decoded); err != nil || !proto.Equal(&decoded, controlled) ||
		raw[0] != 0x62 || controlled.GetInvoke() != nil || decoded.GetInvoke() != nil {
		t.Fatalf("controlled invoke must use field 12 only: %v, %v", &decoded, err)
	}
}
