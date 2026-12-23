package sim

import (
	"context"
	"errors"
	"hash/fnv"
	"slices"

	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
)

// 内容安全的模拟（ADR-0021）：模拟提供商按文本的散列决定是否拦截——同一文本总得到
// 同一结论，因此"被拦截的输出从不出现在日志中"可以精确检查；故障模式下还随机返回错误（服务不可用）。

type simModerator struct{ w *World }

// blocked 按散列拦截约 1/12 的文本（长 Run 模式下约 1/400：被拦截的输出会使 Run 以拒答结束，
// 拦截太多则长 Run 几乎跑不满）；拒答文本本身不拦截。
func (w *World) blocked(text string) bool {
	if text == moderation.Refusal {
		return false
	}
	h := fnv.New32a()
	h.Write([]byte(text))
	if w.opts.LongRuns {
		return h.Sum32()%400 == 0
	}
	return h.Sum32()%12 == 0
}

func (m simModerator) Check(_ context.Context, req moderation.Request) (moderation.Verdict, error) {
	if m.w.faults && m.w.chance(0.03) {
		m.w.Stats.ModerationErrors++
		return moderation.Verdict{}, errors.New("simulated moderation outage")
	}
	if !m.w.blocked(req.Text) {
		return moderation.Verdict{}, nil
	}
	if req.Stage == moderation.Output {
		m.w.Stats.OutputBlocks++
	}
	return moderation.Verdict{Block: true, Labels: []string{"sim"}}, nil
}

// submitModerated 报告提交是否因内容安全被拒绝或无法检查（预期结果，不是错误）。
func (w *World) submitModerated(err error) bool {
	switch {
	case errors.Is(err, moderation.ErrRejected):
		w.Stats.InputBlocks++
		return true
	case errors.Is(err, moderation.ErrUnavailable):
		return true
	}
	return false
}

// checkModeration 检查：日志中没有会被拦截的输入或输出；每个 ContentModerated 之后紧跟拒答文本且没有调用。
func (w *World) checkModeration() error {
	ctx := context.Background()
	for _, sid := range append(slices.Clone(w.sessions), w.closed...) {
		if _, err := w.syncSessionCache(ctx, sid); err != nil {
			return err
		}
	}
	return nil
}
