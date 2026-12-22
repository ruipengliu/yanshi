package stdloop

import (
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
)

func TestStdloopDeliveredTokens(t *testing.T) {
	e := &v1.Event{Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
		RunId: "r", ParamsJson: []byte(`{"text":"已交付"}`),
	}}}
	if n := eventTokens(e, 0, nil); n != model.EstimateMessage(model.Message{Role: model.RoleAssistant, Content: model.TextBlocks("已交付")}) {
		t.Fatal(n)
	}
	for _, term := range []string{"覆盖范围", "分组", "重复计入"} {
		if !strings.Contains(summaryInstructions, term) {
			t.Errorf("摘要缺少 %q", term)
		}
	}
}
