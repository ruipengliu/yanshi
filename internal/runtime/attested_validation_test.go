package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/agentview"
	"yanshi/internal/capability"
	"yanshi/internal/capture"
	"yanshi/internal/clock"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/summary"
)

const testCapturePage = `{"kind":"page","span":"0.0","segments":[{"ref":"0.0","speaker":"wearer","text":"这段原话应当计入结果预算"}]}`

func attestedInvocation() capability.Invocation {
	st := &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	return capability.Invocation{State: st, BusinessLine: "bl", EndUser: "u", SessionID: st.SessionID, Agent: &agentview.Definition{Context: agentview.Context{MaxToolResult: 1}}}
}

type testPageDecoder func(json.RawMessage, int) (capture.Layout, error)

func (f testPageDecoder) DecodePage(page json.RawMessage, budget int) (capture.Layout, error) {
	return f(page, budget)
}

func TestAttestedRenderingConfigurationAndBudget(t *testing.T) {
	// 由 Worker 独立计算预算，排版回调不检查预算。
	decoder := testPageDecoder(func(json.RawMessage, int) (capture.Layout, error) {
		return func(approved []*v1.CaptureSegment) ([]*v1.ContentBlock, error) {
			return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Capture{Capture: approved[0]}}}, nil
		}, nil
	})
	nilLayout := testPageDecoder(func(json.RawMessage, int) (capture.Layout, error) { return nil, nil })
	for _, tc := range []struct {
		name, want string
		renderer   capture.PageRenderer
		render     HistoryRendering
	}{
		{name: "missing renderer", want: "渲染器未配置"},
		{name: "nil layout", renderer: nilLayout, want: "渲染器未返回排版"},
		{name: "missing formatter", renderer: decoder, want: "文本展开策略未配置"},
		{name: "empty expansion", renderer: decoder, render: HistoryRendering{CaptureText: func(*v1.CaptureSegment) string { return "" }}, want: "文本展开结果为空"},
		{name: "budget counts capture", renderer: decoder, render: HistoryRendering{CaptureText: l1capture.CaptureText}, want: "渲染结果超出预算"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := New(Config{CaptureRenderer: tc.renderer, HistoryRendering: tc.render, Store: &session.Store{Clock: clock.NewFake(time.Unix(1, 0))}})
			if blocks, err := w.attestedPage(t.Context(), attestedInvocation(), json.RawMessage(testCapturePage)); err == nil || !strings.Contains(err.Error(), tc.want) || blocks != nil {
				t.Fatalf("可信页得到 %v，错误为 %v，预期 %q", blocks, err, tc.want)
			}
		})
	}
}

type testCaptureRevocations func(context.Context, string, string, []summary.SourceVersion) (bool, string, error)

func (f testCaptureRevocations) CheckAuthoritative(ctx context.Context, businessLine, endUser string, sources []summary.SourceVersion) (bool, string, error) {
	return f(ctx, businessLine, endUser, sources)
}

func TestAttestedRevocationFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name, want      string
		policy, bounded bool
		check, revoked  bool
		queryErr        error
	}{
		{name: "revoked", policy: true, check: true, revoked: true, want: "来源不可用"},
		{name: "lookup error", policy: true, check: true, queryErr: errors.New("不得回显的故障详情"), want: "撤回校验暂不可用"},
		{name: "missing authority", policy: true, want: "撤回校验未配置"},
		{name: "bounded session missing policy", bounded: true, want: "撤回校验未配置"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := attestedInvocation()
			inv.Agent.Context.MaxToolResult = 0
			if tc.bounded {
				inv.State.CreatedEnvelope = &v1.EventEnvelope{Retention: timestamppb.New(time.Unix(2, 0))}
			}
			cfg := Config{CaptureRenderer: l1capture.Renderer{}, HistoryRendering: HistoryRendering{CaptureText: l1capture.CaptureText},
				Store: &session.Store{Clock: clock.NewFake(time.Unix(1, 0))}}
			if tc.policy {
				cfg.Policy = &policy.Evaluator{}
			}
			called := false
			if tc.check {
				cfg.Policy.Revocations = testCaptureRevocations(func(_ context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
					called = true
					if bl != "bl" || eu != "u" || len(sources) != 1 || sources[0].Kind != "capture" || sources[0].ID != "0.0" {
						t.Fatalf("撤回查询范围为 %q/%q %v", bl, eu, sources)
					}
					return tc.revoked, "", tc.queryErr
				})
			}
			blocks, err := New(cfg).attestedPage(t.Context(), inv, json.RawMessage(testCapturePage))
			if err == nil || !strings.Contains(err.Error(), tc.want) || blocks != nil || called != tc.check {
				t.Fatalf("可信页得到 %v，撤回查询=%t，错误=%v", blocks, called, err)
			}
		})
	}
}

func TestCaptureTranscriptRequiresFormatter(t *testing.T) {
	st := captureState(t, captureBlock(v1.Speaker_SPEAKER_WEARER, "", "原话", false))
	if messages, err := Transcript(st, 0); !errors.Is(err, errCaptureFormatterMissing) || messages != nil {
		t.Fatalf("缺少展开策略时得到 %v，错误为 %v", messages, err)
	}
}
