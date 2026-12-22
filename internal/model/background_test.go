package model

import (
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// 同一条到期记录既可能来自未投递的调用，也可能来自已执行但回执丢失的调用。
func TestBackgroundTimeoutPreservesUncertainty(t *testing.T) {
	for _, tc := range []struct{ capability, prefix string }{
		{"phone__set_alarm", "[后台调用到期]"},
		{"agent__assistant", "[后台委托到期]"},
	} {
		t.Run(tc.capability, func(t *testing.T) {
			r := &v1.BackgroundResult{CallId: "c-42", Capability: tc.capability, Reason: "timeout"}
			text := Text(BackgroundResultBlocks(r))
			if !strings.HasPrefix(text, tc.prefix) {
				t.Errorf("unexpected timeout prefix: %q", text)
			}
			for _, required := range []string{tc.capability, r.CallId, "平台", "结果未知", "不要重试"} {
				if !strings.Contains(text, required) {
					t.Errorf("missing %q in %q", required, text)
				}
			}
			for _, unsupported := range []string{"设备仍未上线", "没有执行", "没有办成", "子任务已中断"} {
				if strings.Contains(text, unsupported) {
					t.Errorf("unsupported conclusion %q in %q", unsupported, text)
				}
			}
		})
	}
}

// 设备也可能在执行前拒绝过期调用。错误回执本身不能说明处理函数已运行。
func TestBackgroundErrorPreservesReceipt(t *testing.T) {
	const receipt = "deadline exceeded before execution; the call was not executed"
	r := &v1.BackgroundResult{CallId: "c", Capability: "mac__write_file", Reason: "result", IsError: true, Content: TextBlocks(receipt)}
	got := Text(BackgroundResultBlocks(r))
	if !strings.Contains(got, receipt) || !strings.Contains(got, "错误") || strings.Contains(got, "已在设备上执行") {
		t.Fatalf("background error = %q", got)
	}
}

func TestBackgroundCancellationDoesNotConfirmExecution(t *testing.T) {
	for _, capability := range []string{"phone__set_alarm", "agent__assistant"} {
		got := BackgroundCancelledText(&v1.BackgroundCancelled{CallId: "c-42", Capability: capability})
		if !strings.Contains(got, "已取消") || !strings.Contains(got, capability) || !strings.Contains(got, "c-42") ||
			strings.Contains(got, "子任务已中断") || strings.Contains(got, "不会再执行") {
			t.Errorf("background cancellation = %q", got)
		}
	}
}
