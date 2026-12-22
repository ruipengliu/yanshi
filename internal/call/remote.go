package call

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	yanshiv2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"yanshi/internal/call/callapi"
	"yanshi/internal/realtime"
	"yanshi/internal/target"
)

const maxPrepareCallBody = 4 << 20

// RemoteOrchestrator 通过目标注册表的 CallEndpoint 跨进程调用 POST /v2/call/prepare，
// 使实时语音通话初始化与工具回传彻底脱离进程内 AgentDef/callorch 依赖（ADR-0076）。
type RemoteOrchestrator struct {
	Targets target.Registry
	HTTP    *http.Client
}

func (r RemoteOrchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	if r.Targets == nil || view.Agent == nil || view.BusinessLine == "" {
		return callapi.MediaPlan{}, ErrNotSupported
	}
	tgt, err := r.Targets.Resolve(view.BusinessLine, view.Agent.GetName(), view.Agent.GetVersion())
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
		AllowedRealtimeModels: slices.Clone(tgt.AllowedRealtimeModels),
	}
	body, err := protojson.Marshal(reqProto)
	if err != nil {
		return callapi.MediaPlan{}, err
	}
	ctx := context.Background()
	var cancel context.CancelFunc
	if tgt.Call.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, tgt.Call.Timeout)
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, tgt.Call.PrepareURL, bytes.NewReader(body))
	if err != nil {
		return callapi.MediaPlan{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	for k, v := range tgt.Call.Headers {
		httpReq.Header.Set(k, v)
	}
	hc := r.HTTP
	if hc == nil {
		hc = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	resp, err := hc.Do(httpReq)
	if err != nil {
		return callapi.MediaPlan{}, fmt.Errorf("%w: prepare call endpoint failed", ErrProvider)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPrepareCallBody+1))
	if err != nil || len(raw) > maxPrepareCallBody {
		return callapi.MediaPlan{}, fmt.Errorf("%w: invalid prepare call response size", ErrProvider)
	}
	if resp.StatusCode != http.StatusOK {
		return callapi.MediaPlan{}, fmt.Errorf("%w: prepare call returned status %d", ErrProvider, resp.StatusCode)
	}
	prepared, err := yanshiv2.DecodePrepareCallResponseJSON(raw)
	if err != nil {
		return callapi.MediaPlan{}, fmt.Errorf("%w: %v", ErrNotSupported, err)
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
	return callapi.MediaPlan{
		Model:  prepared.GetModel(),
		Config: cfg,
	}, nil
}

// OnCallFact 将实时语音模型的工具调用事实转为结构化输入，唤醒常规 v2 Execution 管线。
func (r RemoteOrchestrator) OnCallFact(req *v1.StreamToolRequested) callapi.ToolAction {
	if req == nil || strings.TrimSpace(req.GetToolName()) == "" {
		return callapi.ToolAction{InvalidReply: "missing tool name"}
	}
	payload := struct {
		Kind          string          `json:"kind"`
		ToolName      string          `json:"tool_name"`
		ToolCallID    string          `json:"tool_call_id"`
		ArgumentsJSON json.RawMessage `json:"arguments_json,omitempty"`
	}{
		Kind:       "stream_tool_requested",
		ToolName:   req.GetToolName(),
		ToolCallID: req.GetProviderToolCallId(),
	}
	if args := strings.TrimSpace(string(req.GetParams())); args != "" {
		if !json.Valid([]byte(args)) {
			return callapi.ToolAction{InvalidReply: "invalid tool arguments json"}
		}
		payload.ArgumentsJSON = json.RawMessage(args)
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return callapi.ToolAction{InvalidReply: "cannot encode tool request"}
	}
	return callapi.ToolAction{Input: string(b)}
}

func (r RemoteOrchestrator) Replies() callapi.ToolReplies {
	return callapi.ToolReplies{
		Unavailable:       "tool execution is currently unavailable",
		InvalidParams:     "invalid tool arguments",
		TranscriptBlocked: "response blocked by safety policy",
	}
}

func (r RemoteOrchestrator) Attach(_ context.Context, _ callapi.RunSeed, media callapi.Media) callapi.Observer {
	return &remoteCallObserver{media: media}
}

type remoteCallObserver struct {
	mu      sync.Mutex
	media   callapi.Media
	pending []string
}

func (o *remoteCallObserver) OnEvent(e *v1.Event) {
	out := e.GetOutputDelivered()
	if out == nil || o.media == nil {
		return
	}
	text := extractOutputSpeechText(out.GetParamsJson())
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
	if task.RunID != "" {
		o.media.TaskStatus(task.RunID, "accepted")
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

func extractOutputSpeechText(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return ""
	}
	for _, key := range []string{"speech_text", "text"} {
		var s string
		if json.Unmarshal(fields[key], &s) == nil && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}
