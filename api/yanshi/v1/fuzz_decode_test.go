package yanshiv1_test

import (
	"bytes"
	"testing"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func fuzzMandatoryRegistry() *v1.MandatoryRegistry {
	reg := v1.NewMandatoryRegistry()
	if err := reg.RegisterBytes("audit.tag", 1, func(raw []byte) bool {
		return len(raw) > 0 && utf8.Valid(raw)
	}); err != nil {
		panic(err)
	}
	return reg
}

func fuzzProposalSample(withMandatory bool) *v1.Proposal {
	p := &v1.Proposal{
		ProposalId: "p1",
		ExecId:     "e1",
		ExecEpoch:  1,
		Barrier:    v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{
			Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
		},
	}
	if withMandatory {
		p.Mandatory = []*v1.MandatoryConstraint{
			{Kind: "audit.tag", Version: 1, Value: []byte("ok")},
		}
	}
	return p
}

func fuzzDispatchSample(exempt, prepared bool) *v1.ControlledDispatch {
	d := &v1.ControlledDispatch{
		ProtocolVersion: 1,
		Request: &v1.DispatchRequest{
			EffectId:          "eff_1",
			DeliveryNo:        1,
			DispatchEpoch:     2,
			CapabilityId:      "send",
			CapabilityVersion: "v1",
			ParamsSha256:      string(bytes.Repeat([]byte("ab01"), 16)),
			Deadline:          &timestamppb.Timestamp{Seconds: 1700000000, Nanos: 456},
		},
		Command: &v1.BoundCommand{
			SessionId:            "ses_1",
			ExecId:               "exec_1",
			BusinessLine:         "line",
			EndUser:              "user",
			AdapterId:            "http",
			ReceiverId:           "receiver",
			Recipient:            "recipient",
			Resource:             "resource",
			Operation:            "send",
			CanonicalizerVersion: "jcs",
			PolicyVersion:        "v1",
			ProjectionSha256:     string(bytes.Repeat([]byte("cd23"), 16)),
			DataLabels:           []string{"alpha", "beta"},
		},
		Authorization: &v1.Authorization{
			ExecutionProof: "exec-proof",
		},
	}
	if prepared {
		d.Command.Payload = &v1.BoundCommand_Prepared{Prepared: &v1.PrepareResponse{
			ImmutableCommand:   []byte("cmd"),
			DisplayManifestJcs: []byte(`{}`),
			ResourceVersion:    "r1",
			SafetyProjection:   &v1.SafetyProjection{},
		}}
	} else {
		d.Command.Payload = &v1.BoundCommand_Json{Json: &v1.JsonCommand{
			ParamsJson:       []byte(`{}`),
			SafetyProjection: &v1.SafetyProjection{Texts: []string{"ok"}},
		}}
	}
	if exempt {
		d.Command.DataLabels = nil
		d.Authorization.Approval = &v1.Authorization_Exempt{Exempt: &v1.ExemptExecution{}}
	} else {
		d.Authorization.Approval = &v1.Authorization_Approved{Approved: &v1.ApprovedExecution{
			ApprovalProof: "appr-proof",
			Approver:      "approver",
		}}
	}
	return d
}

func appendUnknownWireField(base []byte, fieldNum protowire.Number) []byte {
	out := append([]byte(nil), base...)
	out = protowire.AppendTag(out, fieldNum, protowire.VarintType)
	return protowire.AppendVarint(out, 1)
}

func FuzzDecodeProposalProtoAndJSON(f *testing.F) {
	reg := fuzzMandatoryRegistry()
	validator := reg.Validator()

	for _, withMandatory := range []bool{false, true} {
		p := fuzzProposalSample(withMandatory)
		if wire, err := proto.Marshal(p); err == nil {
			f.Add(wire)
			f.Add(appendUnknownWireField(wire, 999))
			if len(wire) > 2 {
				f.Add(wire[:len(wire)-2])
			}
		}
		if js, err := protojson.Marshal(p); err == nil {
			f.Add(js)
		}
	}

	// Seed invalid UTF-8, out-of-range enum, and non-finite float payloads.
	var badEnum []byte
	badEnum = protowire.AppendTag(badEnum, 1, protowire.BytesType)
	badEnum = protowire.AppendString(badEnum, "p1")
	badEnum = protowire.AppendTag(badEnum, 2, protowire.BytesType)
	badEnum = protowire.AppendString(badEnum, "e1")
	badEnum = protowire.AppendTag(badEnum, 3, protowire.VarintType)
	badEnum = protowire.AppendVarint(badEnum, 1)
	badEnum = protowire.AppendTag(badEnum, 4, protowire.VarintType)
	badEnum = protowire.AppendVarint(badEnum, 999)
	f.Add(badEnum)

	f.Add([]byte(`{"proposalId":"\xff","execId":"e1","execEpoch":"1"}`))
	f.Add([]byte(`{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"},"unknownField":true}`))
	f.Add([]byte(`{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":NaN}`))
	f.Add([]byte(`{"proposalId":"p1","execId":"e1","execEpoch":"1","mandatory":[{"kind":"audit.tag","version":1,"value":"AQ=="}],"score":Infinity}`))
	f.Add([]byte{0xff, 0xfe, 0x00, 0x01})
	f.Add([]byte(``))

	f.Fuzz(func(t *testing.T, raw []byte) {
		if p, err := v1.DecodeProposalProto(raw, validator); err == nil {
			if _, vErr := v1.ValidateProposal(p, validator); vErr != nil {
				t.Fatalf("ValidateProposal failed on decoded proto proposal: %v", vErr)
			}
			wire, mErr := proto.Marshal(p)
			if mErr != nil {
				t.Fatalf("proto.Marshal failed on decoded proposal: %v", mErr)
			}
			p2, dErr := v1.DecodeProposalProto(wire, validator)
			if dErr != nil {
				t.Fatalf("wire round-trip DecodeProposalProto failed: %v", dErr)
			}
			if !proto.Equal(p, p2) {
				t.Fatalf("wire round-trip mismatch: %v != %v", p, p2)
			}
			js, jErr := protojson.Marshal(p)
			if jErr != nil {
				t.Fatalf("protojson.Marshal failed on decoded proposal: %v", jErr)
			}
			p3, dErr := v1.DecodeProposalJSON(js, validator)
			if dErr != nil {
				t.Fatalf("JSON round-trip DecodeProposalJSON failed: %v", dErr)
			}
			if !proto.Equal(p, p3) {
				t.Fatalf("JSON round-trip mismatch: %v != %v", p, p3)
			}
		}

		if p, err := v1.DecodeProposalJSON(raw, validator); err == nil {
			if _, vErr := v1.ValidateProposal(p, validator); vErr != nil {
				t.Fatalf("ValidateProposal failed on decoded JSON proposal: %v", vErr)
			}
			wire, mErr := proto.Marshal(p)
			if mErr != nil {
				t.Fatalf("proto.Marshal failed on decoded JSON proposal: %v", mErr)
			}
			p2, dErr := v1.DecodeProposalProto(wire, validator)
			if dErr != nil {
				t.Fatalf("wire round-trip from JSON DecodeProposalProto failed: %v", dErr)
			}
			if !proto.Equal(p, p2) {
				t.Fatalf("JSON->wire round-trip mismatch: %v != %v", p, p2)
			}
		}
	})
}

func FuzzDecodeControlledDispatchProtoAndJSON(f *testing.F) {
	samples := []*v1.ControlledDispatch{
		fuzzDispatchSample(false, false),
		fuzzDispatchSample(true, false),
		fuzzDispatchSample(false, true),
	}
	for _, d := range samples {
		if wire, err := proto.Marshal(d); err == nil {
			f.Add(wire)
			f.Add(appendUnknownWireField(wire, 999))
			if len(wire) > 3 {
				f.Add(wire[:len(wire)-3])
			}
		}
		if js, err := protojson.Marshal(d); err == nil {
			f.Add(js)
		}
	}

	unsorted := fuzzDispatchSample(false, false)
	unsorted.Command.DataLabels = []string{"b", "a"}
	if wire, err := proto.Marshal(unsorted); err == nil {
		f.Add(wire)
	}
	badSHA := fuzzDispatchSample(false, false)
	badSHA.Request.ParamsSha256 = "not-a-sha256"
	if js, err := protojson.Marshal(badSHA); err == nil {
		f.Add(js)
	}

	inbox := &v1.InboxItem{
		Item: &v1.InboxItem_ForgetSession{ForgetSession: &v1.ForgetSession{
			CallId:    "call_1",
			SessionId: "ses_1",
		}},
	}
	if wire, err := proto.Marshal(inbox); err == nil {
		f.Add(wire)
	}
	checkReq := &v1.ExecutionCheckRequest{
		SessionId:      "ses_1",
		EffectId:       "eff_1",
		ExecutionProof: "exec-proof",
		DispatchEpoch:  2,
		DeliveryNo:     1,
	}
	if wire, err := proto.Marshal(checkReq); err == nil {
		f.Add(wire)
	}
	if js, err := protojson.Marshal(checkReq); err == nil {
		f.Add(js)
	}
	f.Add([]byte(`{}`))
	f.Add([]byte{0xff, 0x00, 0xaa})

	f.Fuzz(func(t *testing.T, raw []byte) {
		if d, err := v1.DecodeControlledDispatchProto(raw); err == nil {
			if vErr := v1.ValidateControlledDispatch(d); vErr != nil {
				t.Fatalf("ValidateControlledDispatch failed on decoded proto dispatch: %v", vErr)
			}
			wire, mErr := proto.Marshal(d)
			if mErr != nil {
				t.Fatalf("proto.Marshal failed on decoded dispatch: %v", mErr)
			}
			d2, dErr := v1.DecodeControlledDispatchProto(wire)
			if dErr != nil {
				t.Fatalf("wire round-trip DecodeControlledDispatchProto failed: %v", dErr)
			}
			if !proto.Equal(d, d2) {
				t.Fatalf("wire round-trip dispatch mismatch: %v != %v", d, d2)
			}
		}

		if d, err := v1.DecodeControlledDispatchJSON(raw); err == nil {
			if vErr := v1.ValidateControlledDispatch(d); vErr != nil {
				t.Fatalf("ValidateControlledDispatch failed on decoded JSON dispatch: %v", vErr)
			}
			wire, mErr := proto.Marshal(d)
			if mErr != nil {
				t.Fatalf("proto.Marshal failed on decoded JSON dispatch: %v", mErr)
			}
			d2, dErr := v1.DecodeControlledDispatchProto(wire)
			if dErr != nil {
				t.Fatalf("JSON->wire round-trip DecodeControlledDispatchProto failed: %v", dErr)
			}
			if !proto.Equal(d, d2) {
				t.Fatalf("JSON->wire round-trip dispatch mismatch: %v != %v", d, d2)
			}
		}

		_, _ = v1.DecodeInboxItemProto(raw)
		_, _ = v1.DecodeExecutionCheckRequestProto(raw)
		_, _ = v1.DecodeExecutionCheckRequestJSON(raw)
	})
}

func FuzzDecodeDecideStreamLineJSON(f *testing.F) {
	f.Add([]byte(`{"delta":{"text":"hi"}}`))
	f.Add([]byte(`{"delta":{"text":"hi","reasoning":"step"}}`))
	f.Add([]byte(`{"proposal":{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"}}}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"delta":{},"proposal":{}}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(``))

	f.Fuzz(func(t *testing.T, raw []byte) {
		line, err := v1.DecodeDecideStreamLineJSON(raw, nil)
		if err != nil {
			return
		}
		if prop := line.GetProposal(); prop != nil {
			if _, vErr := v1.ValidateProposal(prop, nil); vErr != nil {
				t.Fatalf("ValidateProposal failed on decoded DecideStreamLine proposal: %v", vErr)
			}
		}
	})
}
