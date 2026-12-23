package service_test

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestApprovalInputFromEffect(t *testing.T) {
	st := &session.State{Created: &v2.SessionCreated{BusinessLine: "biz"}}
	projection := &v2.SafetyProjection{Texts: []string{"send"}}
	raw, err := proto.Marshal(projection)
	if err != nil {
		t.Fatal(err)
	}
	row := effect.Effect{
		Key: effect.Key{SessionID: "sid", EffectID: "id"}, AdapterID: "adapter",
		CapabilityID: "send", CapabilityVersion: "v2", Recipient: "recipient", Resource: "resource",
		ApprovalApprover: "end_user:user", ApprovalRevocationEpoch: 7,
		ParamsJSON: `{"n":1}`, SafetyProjectionProto: string(raw),
	}
	want := effect.ApprovalTarget{
		Key: row.Key, Domain: "biz", Audience: "adapter", CapabilityID: "send", CapabilityVersion: "v2",
		Recipient: "recipient", Resource: "resource", Approver: "end_user:user", RevocationEpoch: 7,
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil || cmd.ApprovalTarget != want || string(cmd.ParamsJSON) != row.ParamsJSON || !proto.Equal(cmd.Projection, projection) {
		t.Fatalf("审批命令绑定不符，err=%v", err)
	}
	row.SafetyProjectionProto = "\xff"
	cmd, err = service.ApprovalInputFromEffect(st, row)
	if !errors.Is(err, service.ErrInvalid) || cmd.EffectID != "" || cmd.ParamsJSON != nil {
		t.Fatalf("损坏投影返回了可用命令，err=%v", err)
	}
}
