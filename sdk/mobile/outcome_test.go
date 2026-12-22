package yanshi

import (
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type nativeReceipt []byte

func (r nativeReceipt) Execute([]byte) ([]byte, error) { return r, nil }

func TestNativeReceipt(t *testing.T) {
	const (
		unknown = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
		success = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
		failed  = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
	)
	for _, tc := range []struct {
		code  *v1.OutcomeKnowledge
		isErr bool
		want  v1.OutcomeKnowledge
	}{
		{unknown.Enum(), false, unknown}, {unknown.Enum(), true, unknown},
		{success.Enum(), false, success}, {success.Enum(), true, unknown},
		{failed.Enum(), false, unknown}, {failed.Enum(), true, failed},
		{nil, true, unknown}, {nil, false, success},
		{v1.OutcomeKnowledge(99).Enum(), false, unknown},
	} {
		body := &v1.ContentBlock{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "receipt"}}}
		raw, err := proto.Marshal(&v1.InvokeResult{CallId: "foreign", Content: []*v1.ContentBlock{body}, OutcomeKnowledge: tc.code, IsError: tc.isErr})
		if err != nil {
			t.Fatal(err)
		}
		e := nodesdk.NewExecutor(nodesdk.NewMemLedger(), nodesdk.Capability{Spec: &v1.CapabilitySpec{Name: "send"}, Handler: bridge(nativeReceipt(raw))})
		res, err := e.Execute(t.Context(), &v1.Invoke{CallId: "original", Capability: "send"})
		if err != nil || res.GetCallId() != "original" || res.GetOutcomeKnowledge() != tc.want || res.IsError != (tc.want != success) || len(res.Content) != 1 || !proto.Equal(body, res.Content[0]) {
			t.Errorf("code=%v error=%t result=%v err=%v", tc.code, tc.isErr, res, err)
		}
	}
}
