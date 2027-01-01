// Package tracing 记录 Run 的执行耗时，供部署按 Run ID 查询。
package tracing

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	spiobs "github.com/ruipengliu/yanshi/spi/observability"
)

const (
	FieldTraceID      = "trace_id"
	FieldSpanID       = "span_id"
	FieldParentSpanID = "parent_span_id"
	FieldLinkTraceID  = "link_trace_id"
	FieldName         = "name"
	FieldStart        = "start"
	FieldDuration     = "duration_ms"
	FieldOutcome      = "outcome"
	FieldSession      = "session"
	FieldExec         = "exec"
	FieldCall         = "call"
	FieldWorker       = "worker"
	FieldRetries      = "retries"
	FieldFirstToken   = "first_token_ms"
	FieldQueueWait    = "queue_wait_ms"
	FieldKind         = "kind"
	FieldTurn         = "turn"
	FieldDeltas       = "deltas"
	FieldBizVersion   = "biz_version"
	FieldExecEpoch    = "exec_epoch"
	FieldEffectID     = "effect_id"
	FieldFirstDelta   = "first_delta_ms"
)

type Name uint8

const (
	ExecSubmit Name = iota
	QueueClaim
	ExecAttempt
	ExecEnd
	ToolCall
	NodeDeliver
	ToolResult
	LoopStep
	LiveStream
	ProposalCommit
	EffectCommit
	EffectDispatch
	EffectReconcile
	EffectReconcileAttempt
	InteractionOpen
	InteractionRespond
)

var names = [...]string{
	"exec.submit", "queue.claim", "exec.attempt", "exec.end",
	"tool.call", "node.deliver", "tool.result",
	"loop.step", "live.stream", "proposal.commit", "effect.commit", "effect.dispatch", "effect.reconcile",
	"effect.reconcile.attempt", "interaction.open", "interaction.respond",
}

type Outcome uint8

const (
	OK Outcome = iota
	Done
	Failed
	Handoff
	Suspended
	Lost
	Interrupted
	Error
	Canceled
	Timeout
	Dispatched
	Backgrounded
	NoEvidence
)

var outcomes = [...]string{
	"ok", "done", "failed", "handoff", "suspended", "lost", "interrupted", "error", "canceled", "timeout",
	"dispatched", "backgrounded", "no_evidence",
}

// OutcomeFromError 将常规错误映射为追踪结果分类，避免各包重复依赖模型层辅助函数。
func OutcomeFromError(err error) Outcome {
	switch {
	case err == nil:
		return OK
	case errors.Is(err, context.DeadlineExceeded):
		return Timeout
	case errors.Is(err, context.Canceled):
		return Canceled
	default:
		return Error
	}
}

type ToolKind uint8

const (
	Local ToolKind = iota
	Node
	Delegation
	AskUser
)

var kinds = [...]string{"local", "node", "delegation", "ask_user"}

type CountName uint8

const (
	Retries CountName = iota
	Turn
	Deltas
)

var counts = [...]string{FieldRetries, FieldTurn, FieldDeltas}

// Attribute 只经本包的构造函数生成，调用方只能在指定字段传入对应的 ID 或数值。
type Attribute struct{ attr slog.Attr }

func Session(id string) Attribute { return Attribute{slog.String(FieldSession, id)} }
func Exec(id string) Attribute    { return Attribute{slog.String(FieldExec, id)} }
func Call(id string) Attribute    { return Attribute{slog.String(FieldCall, id)} }
func Worker(id string) Attribute  { return Attribute{slog.String(FieldWorker, id)} }

func BizVersion(id string) Attribute { return Attribute{slog.String(FieldBizVersion, id)} }
func ExecEpoch(n uint64) Attribute   { return Attribute{slog.Uint64(FieldExecEpoch, n)} }
func EffectID(id string) Attribute   { return Attribute{slog.String(FieldEffectID, id)} }

func Count(name CountName, n int) Attribute {
	if int(name) < len(counts) {
		return Attribute{slog.Int(counts[name], n)}
	}
	return Attribute{}
}

func Kind(kind ToolKind) Attribute {
	if int(kind) < len(kinds) {
		return Attribute{slog.String(FieldKind, kinds[kind])}
	}
	return Attribute{}
}

func QueueWait(d time.Duration) Attribute {
	return Attribute{slog.Float64(FieldQueueWait, milliseconds(d))}
}

func LinkRun(id string) Attribute {
	if id == "" {
		return Attribute{}
	}
	return Attribute{slog.String(FieldLinkTraceID, TraceID(id))}
}

func milliseconds(d time.Duration) float64 { return float64(max(0, d)) / float64(time.Millisecond) }

// TraceID 只依赖 Run ID，使各进程可用已有的 ID 关联追踪记录。
func TraceID(runID string) string {
	if runID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("yanshi/trace/v1\x00" + runID))
	return nonzeroHex(sum[:16])
}

func ensureNonzero(id []byte) {
	for _, b := range id {
		if b != 0 {
			return
		}
	}
	// W3C Trace Context 保留全零 ID。
	id[len(id)-1] = 1
}

func nonzeroHex(id []byte) string {
	for _, b := range id {
		if b != 0 {
			return hex.EncodeToString(id)
		}
	}
	// 不原地改写调用方切片，避免在读锁下产生数据竞态。
	cp := slices.Clone(id)
	cp[len(cp)-1] = 1
	return hex.EncodeToString(cp)
}

// Tracer 与其零值均可并发使用。nil 与零值关闭追踪。
type Tracer struct {
	logger      *slog.Logger
	spiExporter spiobs.SpanExporter
}

func New(logger *slog.Logger) *Tracer { return &Tracer{logger: logger} }

// NewWithSpanExporter 构造输出到任意 spi/observability.SpanExporter 的 Tracer。
func NewWithSpanExporter(logger *slog.Logger, exp spiobs.SpanExporter) *Tracer {
	return &Tracer{logger: logger, spiExporter: exp}
}

func (t *Tracer) Enabled() bool {
	return t != nil && (t.logger != nil || t.spiExporter != nil)
}

// Span 由开始它的同步路径持有，读方法（如 TraceContext）可并发安全调用。
type Span struct {
	mu              sync.RWMutex
	tracer          *Tracer
	name            Name
	start           time.Time
	traceID         string
	fallbackTraceID string
	remoteTrace     bool
	traceFlags      byte
	traceState      string
	id              [8]byte
	parent          string
	attrs           []slog.Attr
}

func (t *Tracer) Start(name Name, attrs ...Attribute) *Span {
	if !t.Enabled() {
		return nil
	}
	return t.start(name, time.Now(), attrs)
}

// StartWithRemote 继承 ctx 中的本地 Span 或远端 W3C TraceContext，并返回挂载新 Span 的 ctx。
func (t *Tracer) StartWithRemote(ctx context.Context, name Name, attrs ...Attribute) (*Span, context.Context) {
	if !t.Enabled() {
		return nil, ctx
	}
	if parent := FromContext(ctx); parent != nil {
		child := parent.Child(name)
		child.Set(attrs...)
		return child, child.Context(ctx)
	}
	s := t.start(name, time.Now(), attrs)
	if s == nil {
		return nil, ctx
	}
	if tc, ok := TraceContextFromContext(ctx); ok {
		s.mu.Lock()
		s.traceID = tc.TraceID
		s.parent = tc.SpanID
		s.remoteTrace = true
		s.traceFlags = tc.Flags
		s.traceState = tc.State
		var runID string
		for _, a := range s.attrs {
			if a.Key == FieldExec {
				runID = a.Value.String()
				break
			}
		}
		if runID != "" && !hasAttr(s.attrs, FieldLinkTraceID) {
			s.set(slog.String(FieldLinkTraceID, TraceID(runID)))
		}
		s.mu.Unlock()
	}
	return s, s.Context(ctx)
}

// StartAt 用于认领在前、取得 Run ID 在后的路径。
func (t *Tracer) StartAt(name Name, start time.Time, attrs ...Attribute) *Span {
	if !t.Enabled() {
		return nil
	}
	return t.start(name, start, attrs)
}

// Record 使用已提交 Event 的时间记录跨 Attempt 的 Run 总时长。
func (t *Tracer) Record(name Name, start, end time.Time, outcome Outcome, attrs ...Attribute) {
	if !t.Enabled() {
		return
	}
	t.start(name, start, attrs).end(end, outcome)
}

func (t *Tracer) start(name Name, start time.Time, attrs []Attribute) *Span {
	if int(name) >= len(names) {
		return nil
	}
	var fallback [16]byte
	_, _ = rand.Read(fallback[:])
	ensureNonzero(fallback[:])
	return t.startWithFallback(name, start, hex.EncodeToString(fallback[:]), attrs)
}

func (t *Tracer) startWithFallback(name Name, start time.Time, fallbackTraceID string, attrs []Attribute) *Span {
	if int(name) >= len(names) {
		return nil
	}
	if fallbackTraceID == "" {
		var fallback [16]byte
		_, _ = rand.Read(fallback[:])
		ensureNonzero(fallback[:])
		fallbackTraceID = hex.EncodeToString(fallback[:])
	}
	s := &Span{
		tracer:          t,
		name:            name,
		start:           start,
		fallbackTraceID: fallbackTraceID,
		traceFlags:      1,
	}
	// 与 Event 的 ID 生成器分开，追踪开关不改变持久 ID 序列。
	_, _ = rand.Read(s.id[:])
	ensureNonzero(s.id[:])
	s.Set(attrs...)
	return s
}

func (s *Span) Child(name Name) *Span {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	tr := s.tracer
	tid := s.traceID
	fallback := s.fallbackTraceID
	parentID := nonzeroHex(s.id[:])
	remote := s.remoteTrace
	flags := s.traceFlags
	state := s.traceState
	var inherited []slog.Attr
	var runID string
	for _, attr := range s.attrs {
		switch attr.Key {
		case FieldSession, FieldExec, FieldCall, FieldWorker, FieldKind, FieldBizVersion, FieldExecEpoch, FieldEffectID, FieldLinkTraceID:
			inherited = append(inherited, attr)
			if attr.Key == FieldExec {
				runID = attr.Value.String()
			}
		}
	}
	s.mu.RUnlock()
	if !tr.Enabled() {
		return nil
	}
	child := tr.startWithFallback(name, time.Now(), fallback, nil)
	if child == nil {
		return nil
	}
	child.mu.Lock()
	child.traceID = tid
	child.parent = parentID
	child.remoteTrace = remote
	child.traceFlags = flags
	child.traceState = state
	child.attrs = append(child.attrs, inherited...)
	if remote && runID != "" && !hasAttr(child.attrs, FieldLinkTraceID) {
		child.set(slog.String(FieldLinkTraceID, TraceID(runID)))
	}
	child.mu.Unlock()
	return child
}

// Set 补录开始时未知的值，例如提交后才确定的 Run ID。
func (s *Span) Set(attrs ...Attribute) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range attrs {
		switch a.attr.Key {
		case "":
			continue
		case FieldExec:
			runID := a.attr.Value.String()
			if !s.remoteTrace {
				s.traceID = TraceID(runID)
			} else if runID != "" && !hasAttr(s.attrs, FieldLinkTraceID) {
				// 保留外部 W3C traceID 时自动关联执行 ID 对应的确定性追踪链路。
				s.set(slog.String(FieldLinkTraceID, TraceID(runID)))
			}
		}
		s.set(a.attr)
	}
}

func hasAttr(attrs []slog.Attr, key string) bool {
	return slices.ContainsFunc(attrs, func(a slog.Attr) bool { return a.Key == key })
}

func (s *Span) set(a slog.Attr) {
	i := slices.IndexFunc(s.attrs, func(old slog.Attr) bool { return old.Key == a.Key })
	if i >= 0 {
		s.attrs[i] = a
		return
	}
	s.attrs = append(s.attrs, a)
}

func (s *Span) FirstToken() {
	s.first(FieldFirstToken)
}

func (s *Span) FirstDelta() {
	s.first(FieldFirstDelta)
}

func (s *Span) first(key string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.ContainsFunc(s.attrs, func(a slog.Attr) bool { return a.Key == key }) {
		return
	}
	s.attrs = append(s.attrs, slog.Float64(key, milliseconds(time.Since(s.start))))
}

// ExtendStart 补录已持久化的派发时间。缺失或时钟偏差时保留本地观察到的开始时间。
func (s *Span) ExtendStart(start time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !start.IsZero() && start.Before(s.start) {
		s.start = start
	}
	s.mu.Unlock()
}

func (s *Span) Is(name Name) bool { return s != nil && s.name == name }

func (s *Span) End(outcome Outcome) {
	if s == nil {
		return
	}
	s.end(time.Now(), outcome)
}

func (s *Span) end(end time.Time, outcome Outcome) {
	if s == nil || int(outcome) >= len(outcomes) {
		return
	}
	s.mu.Lock()
	tr := s.tracer
	if tr == nil {
		s.mu.Unlock()
		return
	}
	s.tracer = nil
	spanID := nonzeroHex(s.id[:])
	parent := s.parent
	name := s.name
	start := s.start
	traceID := s.traceID
	fallback := s.fallbackTraceID
	attrsCopy := slices.Clone(s.attrs)
	s.mu.Unlock()

	if tr.logger != nil {
		attrs := []slog.Attr{
			slog.String(FieldSpanID, spanID),
			slog.String(FieldParentSpanID, parent),
			slog.String(FieldName, names[name]),
			slog.String(FieldStart, start.UTC().Format(time.RFC3339Nano)),
			slog.Float64(FieldDuration, milliseconds(end.Sub(start))),
			slog.String(FieldOutcome, outcomes[outcome]),
		}
		if traceID != "" {
			attrs = append(attrs, slog.String(FieldTraceID, traceID))
		}
		tr.logger.LogAttrs(context.Background(), slog.LevelInfo, "span", append(attrs, attrsCopy...)...)
	}
	if tr.spiExporter != nil {
		effectiveTID := traceID
		if effectiveTID == "" {
			effectiveTID = fallback
		}
		tr.spiExporter.ExportSpan(buildSpanRecord(effectiveTID, spanID, parent, names[name], start, end.Sub(start), outcomes[outcome], attrsCopy))
	}
}

func buildSpanRecord(traceID, spanID, parentID, name string, start time.Time, dur time.Duration, outcome string, attrs []slog.Attr) spiobs.SpanRecord {
	rec := spiobs.SpanRecord{
		TraceID:      traceID,
		SpanID:       spanID,
		ParentSpanID: parentID,
		Name:         name,
		Start:        start,
		Duration:     dur,
		Outcome:      outcome,
	}
	for _, a := range attrs {
		switch a.Key {
		case FieldLinkTraceID:
			rec.LinkTraceID = a.Value.String()
		case FieldSession:
			rec.SessionID = a.Value.String()
		case FieldExec:
			rec.ExecID = a.Value.String()
		case FieldCall:
			rec.CallID = a.Value.String()
		case FieldWorker:
			rec.Worker = a.Value.String()
		case FieldEffectID:
			rec.EffectID = a.Value.String()
		case FieldKind:
			rec.Kind = a.Value.String()
		case FieldBizVersion:
			rec.BizVersion = a.Value.String()
		case FieldExecEpoch:
			rec.ExecEpoch = a.Value.Uint64()
		case FieldTurn:
			rec.Turn = int(a.Value.Int64())
		case FieldRetries:
			rec.Retries = int(a.Value.Int64())
		case FieldDeltas:
			rec.Deltas = int(a.Value.Int64())
		case FieldFirstToken:
			rec.FirstTokenMS = int64(a.Value.Float64())
		case FieldQueueWait:
			rec.QueueWaitMS = int64(a.Value.Float64())
		case FieldFirstDelta:
			rec.FirstDeltaMS = int64(a.Value.Float64())
		}
	}
	return rec
}

type spanKey struct{}

func (s *Span) Context(ctx context.Context) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, spanKey{}, s)
}

func FromContext(ctx context.Context) *Span {
	s, _ := ctx.Value(spanKey{}).(*Span)
	return s
}
