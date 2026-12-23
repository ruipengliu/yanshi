package claims20step

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestPlugPull20StepWorkflowRestore(t *testing.T) {
	const sourceRef = "artifact://source"
	reads := 0
	config := Config{
		SourceRef: sourceRef, SummaryRef: "artifact://summary", Recipient: "user",
		ReadArtifact: func(_ context.Context, _ *v2.DecideRequest, ref string) ([]byte, error) {
			reads++
			if ref != sourceRef {
				return nil, errors.New("未授权的来源")
			}
			return []byte("versioned source"), nil
		},
	}
	req := &v2.DecideRequest{SessionId: "session", ExecId: "execution", ExecEpoch: 1, BizVersion: Version,
		FactsThrough: 1, NewFacts: []*v2.Event{{SessionId: "session", Seq: 1, Payload: &v2.Event_InputAccepted{
			InputAccepted: &v2.InputAccepted{InputId: "idempotent-input"},
		}}}}
	for step := 1; step <= 3; step++ {
		p, err := New(config).HandleDecide(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		replayed, err := New(config).HandleDecide(t.Context(), proto.CloneOf(req))
		if err != nil || !proto.Equal(p, replayed) {
			t.Fatalf("步骤 %d 的重放不一致: %v", step, err)
		}
		if !strings.Contains(string(p.GetNewExactSnapshot()), "idempotent-input") {
			t.Fatalf("步骤 %d 的快照丢失输入标识", step)
		}
		if step == 2 && (!strings.Contains(string(p.GetNewExactSnapshot()), "source_digest") ||
			strings.Contains(string(p.GetNewExactSnapshot()), "versioned source")) {
			t.Fatal("来源读取没有固化摘要，或快照含有原文")
		}
		if step == 3 {
			if len(p.GetSummaries()) != 1 || len(p.GetSummaries()[0].GetSourceDependencies()) != 1 {
				t.Fatal("缺少摘要版本依赖")
			}
			if dep := p.GetSummaries()[0].GetSourceDependencies()[0]; dep.GetVersionRef() != sourceRef || dep.GetSourceEpoch() != 1 {
				t.Fatal("版本依赖没有恢复")
			}
		}
		req.StateRev++
		req.ConsumedSeq, req.BizStateVersion, req.ExactSnapshot = p.GetConsumedSeq(), p.GetBizStateVersion(), p.GetNewExactSnapshot()
		req.FactsThrough = req.ConsumedSeq + 1
		req.NewFacts = []*v2.Event{{SessionId: req.GetSessionId(), Seq: req.GetFactsThrough(),
			Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{ExecId: req.GetExecId(),
				ProposalId: p.GetProposalId(), StateRev: req.GetStateRev()}}}}
	}
	if reads != 2 {
		t.Fatalf("受管来源读取计数 = %d", reads)
	}
	req.BizStateVersion = "unknown"
	if _, err := New(config).HandleDecide(t.Context(), req); err == nil {
		t.Fatal("接受了未知的快照版本")
	}
}

func TestPlugPull20StepImports(t *testing.T) {
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		name := file.Name()
		if file.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		tree, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range tree.Imports {
			path := strings.Trim(spec.Path.Value, "`\"")
			domain, _, _ := strings.Cut(path, "/")
			if strings.Contains(domain, ".") &&
				!strings.HasPrefix(path, "google.golang.org/protobuf/") &&
				!strings.HasPrefix(path, "github.com/ruipengliu/yanshi/api/") &&
				!strings.HasPrefix(path, "github.com/ruipengliu/yanshi/sdk/go/") ||
				domain == "yanshi" && path != "github.com/ruipengliu/yanshi/sdk/go/orchestrator" {
				t.Errorf("%s 引用了不允许的包 %s", name, path)
			}
		}
	}
}
