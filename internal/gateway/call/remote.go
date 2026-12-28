package call

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	yanshiv2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	maxPrepareCallBody    = 4 << 20
	defaultPrepareTimeout = 15 * time.Second
)

var defaultPrepareClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	},
}

// RemoteOrchestrator 通过目标注册表的 CallEndpoint 跨进程调用 POST /v2/call/prepare，
// 使实时语音通话初始化与工具回传彻底脱离进程内业务依赖。
type RemoteOrchestrator struct {
	Targets target.Registry
	HTTP    *http.Client
}

func (r RemoteOrchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	if r.Targets == nil || view.Target == nil || view.BusinessLine == "" {
		return callapi.MediaPlan{}, ErrNotSupported
	}
	tgt, err := r.Targets.Resolve(view.BusinessLine, view.Target.GetTargetId(), view.Target.GetVersion())
	if err != nil || tgt.Call == nil || tgt.Call.PrepareURL == "" {
		return callapi.MediaPlan{}, ErrNotSupported
	}
	reqProto := &yanshiv2.PrepareCallRequest{
		SessionId:             view.SessionID,
		BusinessLine:          view.BusinessLine,
		EndUser:               view.EndUser,
		Target:                &yanshiv2.TargetRef{TargetId: tgt.ID, Version: tgt.Version},
		CallId:                view.CallID,
		FactsThrough:          view.FactsThrough,
		RecentEvents:          slices.Clone(view.History),
		AllowedRealtimeModels: slices.Clone(tgt.AllowedRealtimeModels),
	}
	body, err := protojson.Marshal(reqProto)
	if err != nil {
		return callapi.MediaPlan{}, err
	}
	ctx := view.Context
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := tgt.Call.Timeout
	if timeout <= 0 {
		timeout = defaultPrepareTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, tgt.Call.PrepareURL, bytes.NewReader(body))
	if err != nil {
		return callapi.MediaPlan{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	for k, v := range tgt.Call.Headers {
		httpReq.Header.Set(k, v)
	}
	tracing.InjectHTTP(ctx, httpReq.Header)
	hc := r.HTTP
	if hc == nil {
		hc = defaultPrepareClient
	}
	resp, err := hc.Do(httpReq)
	if err != nil {
		return callapi.MediaPlan{}, fmt.Errorf("%w: prepare call endpoint failed", ErrProvider)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPrepareCallBody+1))
	if err != nil || len(raw) > maxPrepareCallBody {
		return callapi.MediaPlan{}, fmt.Errorf("%w: invalid prepare call response size", ErrProvider)
	}
	if resp.StatusCode != http.StatusOK {
		return callapi.MediaPlan{}, fmt.Errorf("%w: prepare call returned status %d", ErrProvider, resp.StatusCode)
	}
	prepared, err := yanshiv2.DecodePrepareCallResponseJSON(raw)
	if err != nil {
		return callapi.MediaPlan{}, fmt.Errorf("%w: %w", ErrNotSupported, err)
	}
	if !slices.Contains(tgt.AllowedRealtimeModels, prepared.GetModel()) {
		return callapi.MediaPlan{}, fmt.Errorf("%w: model %q outside target allowed_realtime_models", ErrNotSupported, prepared.GetModel())
	}
	cfg := realtime.Config{
		Instructions: prepared.GetInstructions(),
		Voice:        prepared.GetVoice(),
	}
	for _, t := range prepared.GetTools() {
		cfg.Tools = append(cfg.Tools, realtime.Tool{
			Name:           t.GetName(),
			Description:    t.GetDescription(),
			ParametersJSON: t.GetParametersJson(),
		})
	}
	for _, turn := range prepared.GetInitialTurns() {
		cfg.History = append(cfg.History, realtime.Turn{
			Role: turn.GetRole(),
			Text: turn.GetText(),
		})
	}
	plan := callapi.MediaPlan{
		Model:  prepared.GetModel(),
		Config: cfg,
	}
	if fb := prepared.GetFallbackReplies(); fb != nil {
		replies := r.Replies()
		if v := fb.GetUnavailable(); v != "" {
			replies.Unavailable = v
		}
		if v := fb.GetInvalidParams(); v != "" {
			replies.InvalidParams = v
		}
		if v := fb.GetTranscriptBlocked(); v != "" {
			replies.TranscriptBlocked = v
		}
		plan.FallbackReplies = &replies
	}
	return plan, nil
}

// OnCallFact 将实时语音模型的工具调用事实转为结构化输入，唤醒常规 v2 Execution 管线。
func (r RemoteOrchestrator) OnCallFact(req *yanshiv2.StreamToolRequested) callapi.ToolAction {
	input, invalid := service.EncodeCallToolFact(req)
	return callapi.ToolAction{Input: input, InvalidReply: invalid}
}

func (r RemoteOrchestrator) Replies() callapi.ToolReplies {
	return callapi.ToolReplies{
		Unavailable:       "tool execution is currently unavailable",
		InvalidParams:     "invalid tool arguments",
		TranscriptBlocked: "response blocked by safety policy",
	}
}

func (r RemoteOrchestrator) Attach(_ context.Context, _ callapi.ExecSeed, media callapi.Media) callapi.Observer {
	return &remoteCallObserver{media: media}
}

type remoteCallObserver struct {
	mu      sync.Mutex
	media   callapi.Media
	pending []string
}

func (o *remoteCallObserver) OnEvent(e *yanshiv2.Event) {
	out := e.GetOutputDelivered()
	if out == nil || o.media == nil {
		return
	}
	text := speech.DefaultDeliveredText(out)
	if text == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.media.TrySay(text, nil) {
		o.pending = append(o.pending, text)
	}
}

func (o *remoteCallObserver) OnTaskAccepted(toolCallID string, task callapi.TaskAccepted) {
	if o.media == nil {
		return
	}
	if task.ExecID != "" {
		o.media.TaskStatus(task.ExecID, "accepted")
	}
	if toolCallID != "" {
		o.media.ToolResult(toolCallID, "accepted")
	}
}

func (o *remoteCallObserver) OnTurnIdle() {
	if o.media == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.pending) == 0 {
		return
	}
	if o.media.TrySay(o.pending[0], nil) {
		o.pending = o.pending[1:]
	}
}

// ApplyStreamCommand 将已核准的 v2 StreamCommand 投递到当前活跃通话的媒体通道。
func (c *Call) ApplyStreamCommand(cmd *yanshiv2.StreamCommand) error {
	if c == nil || cmd == nil {
		return errors.New("call: nil call or stream command")
	}
	if cmd.GetStreamId() != "" && cmd.GetStreamId() != c.meterID {
		return fmt.Errorf("call: stream_id mismatch %q != %q", cmd.GetStreamId(), c.meterID)
	}
	m := mediaOutput{c}
	switch a := cmd.GetAction().(type) {
	case *yanshiv2.StreamCommand_ToolResult:
		m.ToolResult(a.ToolResult.GetProviderToolCallId(), a.ToolResult.GetText())
		return nil
	case *yanshiv2.StreamCommand_Say:
		var turns []realtime.Turn
		for _, t := range a.Say.GetContextTurns() {
			turns = append(turns, realtime.Turn{Role: t.GetRole(), Text: t.GetText()})
		}
		m.TrySay(a.Say.GetText(), turns)
		return nil
	case *yanshiv2.StreamCommand_TaskStatus:
		m.TaskStatus(a.TaskStatus.GetExecId(), a.TaskStatus.GetStatus())
		return nil
	default:
		return errors.New("call: unsupported stream command action")
	}
}
