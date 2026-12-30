package usage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Meter 按价格表折算并记录用量。
//
// 记录失败时只记日志与指标：调用方（Worker、沙箱控制器）此时已经拿到结果，
// 让 Step 失败重试会再花一次钱，少计一次的代价更小。
type Meter struct {
	Store  Store
	Prices *PriceList
	// Reporter 非 nil 时，将原始计量事实（token/时长）直接回调至外部计费/计量中台，
	// 无需本地 Usage 表或微元 PriceList。
	Reporter func(context.Context, Entry) error
	// Deletions 非 nil 时，写入后检查 EndUser 屏障与 Session 的删除记录（先写、后查）：已被删除时
	// （不论原因）把这条用量匿名化。只看 account_deletion 不够：Session 可能先被单独删除，
	// 之后才注销账号，删除记录仍是原来的原因，而持有它的 Worker 可能在注销之后才写入（模拟测试发现）。
	Deletions lifecycle.Deletions
	Logger    *slog.Logger

	dynamicPrices atomic.Pointer[PriceList]
}

// Active 报告计量器是否启用（本地 Store 或外部 Reporter 至少配置其一）。
func (m *Meter) Active() bool {
	return m != nil && (m.Store != nil || m.Reporter != nil)
}

// SetPrices 原子替换价格表快照，供动态配置热更新使用。
func (m *Meter) SetPrices(p *PriceList) {
	if m == nil {
		return
	}
	m.dynamicPrices.Store(p)
}

func (m *Meter) currentPrices() *PriceList {
	if m == nil {
		return nil
	}
	if p := m.dynamicPrices.Load(); p != nil {
		return p
	}
	return m.Prices
}

// Scope 是用量的归属。SessionID 只用于删除检查，不随用量保存。
type Scope struct {
	SessionID    string
	BusinessLine string
	EndUser      string
}

// Model 记录一次模型调用（含上下文压缩）。id 是本次调用的唯一 ID，agent 是 name@version。
func (m *Meter) Model(ctx context.Context, s Scope, id, agent, model string, u *v2.Usage, at time.Time) {
	if m == nil || u == nil {
		return
	}
	m.record(ctx, s, &Entry{ID: id, BusinessLine: s.BusinessLine, EndUser: s.EndUser, Kind: Model, Model: model, TargetID: agent,
		InputTokens: u.GetInputTokens(), CachedInputTokens: u.GetCachedInputTokens(), OutputTokens: u.GetOutputTokens(),
		Cost: m.currentPrices().ModelCost(model, u.GetInputTokens(), u.GetCachedInputTokens(), u.GetOutputTokens()), At: at})
}

// Loop 记录外部循环的一步。key 是登记的 "<业务线>/<名称>"，agent 是 name@version。
func (m *Meter) Loop(ctx context.Context, s Scope, id, agent, key string, at time.Time) {
	if m == nil {
		return
	}
	m.record(ctx, s, &Entry{ID: id, BusinessLine: s.BusinessLine, EndUser: s.EndUser, Kind: Loop, Model: key, TargetID: agent,
		Cost: m.currentPrices().LoopCost(key), At: at})
}

// Call 记录 Call 中实时语音模型的一轮交互。id 是该轮的唯一 ID（Call ID 加轮次），agent 是 name@version。
func (m *Meter) Call(ctx context.Context, s Scope, id, agent, model string, t CallTokens, at time.Time) {
	if m == nil {
		return
	}
	m.record(ctx, s, &Entry{ID: id, BusinessLine: s.BusinessLine, EndUser: s.EndUser, Kind: Call, Model: model, TargetID: agent,
		InputTokens: t.InputText + t.InputAudio, CachedInputTokens: min(t.CachedInput, t.InputText+t.InputAudio),
		OutputTokens: t.OutputText + t.OutputAudio, Cost: m.currentPrices().CallCost(model, t), At: at})
}

// Speech 记录一次语音识别（input 为音频秒数）或播报（output 为字数）。id 由调用方生成，每次请求一个。
func (m *Meter) Speech(ctx context.Context, s Scope, id, agent, model string, input, output uint64, at time.Time) {
	if m == nil {
		return
	}
	m.record(ctx, s, &Entry{ID: id, BusinessLine: s.BusinessLine, EndUser: s.EndUser, Kind: Speech, Model: model, TargetID: agent,
		InputTokens: input, OutputTokens: output, Cost: m.currentPrices().ModelCost(model, input, 0, output), At: at})
}

// Sandbox 记录一次沙箱执行。id 取自调用的 call_id：同一调用被重新投递时不重复计费。
func (m *Meter) Sandbox(ctx context.Context, s Scope, id string, d time.Duration, at time.Time) {
	if m == nil {
		return
	}
	var ms uint64
	if raw := d.Milliseconds(); raw > 0 {
		ms = uint64(raw)
	}
	m.record(ctx, s, &Entry{ID: id, BusinessLine: s.BusinessLine, EndUser: s.EndUser, Kind: Sandbox, Model: string(Sandbox),
		SandboxMillis: ms, Cost: m.currentPrices().SandboxCost(d), At: at})
}

// RecordManaged 结清已持久化的用量回执，沿用现有用量幂等和删除复查。调用方可用原回执重试。
func (m *Meter) RecordManaged(ctx context.Context, sessionID string, receipt Entry) error {
	if m == nil {
		return nil
	}
	return m.write(ctx, Scope{SessionID: sessionID, BusinessLine: receipt.BusinessLine, EndUser: receipt.EndUser}, &receipt)
}

func (m *Meter) record(ctx context.Context, s Scope, e *Entry) {
	if m.write(ctx, s, e) == nil {
		metrics.UsageCost.WithLabelValues(e.BusinessLine, string(e.Kind)).Add(float64(e.Cost))
	}
}

func (m *Meter) write(ctx context.Context, s Scope, e *Entry) error {
	if !m.Active() {
		return nil
	}
	// 各入口仍只消费原来的一次生成器（沙箱与 Call 不消费）；在归属齐全处统一嵌 EndUser 槽。
	// 原键完整保留为幂等键，摘要仅编码新 ID 的 token，不把 Session 槽继承到用量中。
	e.IdempotencyKey = e.ID
	var err error
	if m.Reporter != nil {
		err = errors.Join(err, m.Reporter(ctx, *e))
	}
	if m.Store != nil {
		sum := sha256.Sum256([]byte(e.IdempotencyKey))
		id, idErr := ids.WithEndUser("use", hex.EncodeToString(sum[:]), s.EndUser)
		storeErr := idErr
		if storeErr == nil {
			e.ID = id
			storeErr = m.Store.Record(ctx, e)
		}
		// 写入报错也复查：回包丢失不代表没有落盘。
		withdraw := func(ctx context.Context) error { return m.Store.AnonymizeEntry(ctx, s.EndUser, e.DedupKey()) }
		_, sessionErr := lifecycle.Recheck(ctx, m.Deletions, s.SessionID, withdraw)
		_, userErr := lifecycle.RecheckEndUser(ctx, m.Deletions, s.BusinessLine, s.EndUser,
			func(ctx context.Context, _ *lifecycle.EndUserTombstone) error { return withdraw(ctx) })
		storeErr = errors.Join(storeErr, sessionErr, userErr)
		if storeErr != nil {
			// 计量不能向用户报错；删除状态查不清时保留费用、去掉个人标识。
			storeErr = errors.Join(storeErr, withdraw(context.WithoutCancel(ctx)))
		}
		err = errors.Join(err, storeErr)
	}
	if err != nil {
		metrics.UsageRecordErrors.WithLabelValues().Inc()
		if m.Logger != nil {
			m.Logger.Warn("usage record failed", "session", s.SessionID, "usage", e.ID, "err_code", tracing.ErrorCode(err))
		}
	}
	return err
}
