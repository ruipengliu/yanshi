package sim

import (
	"context"
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
)

// 请求开始前 Janitor 刚删掉日志时，模拟服务无法再重建对照状态；旧回复仍由 Worker 的提交检查挡住。
func TestLoopStateComparisonDuringDeletion(t *testing.T) {
	w, err := New(Options{Seed: 106, Workers: 1, Sessions: 1, ExternalLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sid := w.sessions[0]
	if _, err := w.deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", RequestedAt: w.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := w.log.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	_, err = (simLoop{w}).Step(ctx, "sim", "bl", &v1.LoopStepRequest{SessionId: sid, RunId: "r", Turn: 2, State: []byte("committed-before-deletion"), Messages: []*v1.LoopMessage{{Role: "user", Content: model.TextBlocks("start")}}, Tools: []*v1.ToolSpec{{Name: "echo"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(w.violations) != 0 {
		t.Fatalf("deletion caused a false state comparison: %v", w.violations)
	}
}
