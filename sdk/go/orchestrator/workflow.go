// Package orchestrator translates deterministic business steps into proposals committed by the kernel.
package orchestrator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

const MaxExactSnapshotBytes = v1.MaxExactSnapshotBytes

// ArtifactUploader writes immutable content idempotently by (sessionID, proposalID), returning the same ref on retry.
type ArtifactUploader interface {
	Upload(ctx context.Context, sessionID, proposalID string, data []byte) (string, error)
}

type ArtifactReader interface {
	Read(ctx context.Context, sessionID, ref string) ([]byte, error)
}

// StepFunc decides solely from StepContext; external writes are emitted as intents for kernel approval and reconciliation.
type StepFunc func(*StepContext) error

type Workflow struct {
	BizVersion      string
	BizStateVersion string
	// GuaranteeTier optionally overrides the negotiated guarantee tier served by Handler
	// (defaults to kernel.TierL0Mediated when empty).
	GuaranteeTier string
	steps         []step
}

type step struct {
	key string
	run StepFunc
}

func (w *Workflow) Step(key string, run StepFunc) *Workflow {
	w.steps = append(w.steps, step{key, run})
	return w
}

func (w *Workflow) Branch(key string, choose func(*StepContext) (string, error)) *Workflow {
	if choose == nil {
		return w.Step(key, nil)
	}
	return w.Step(key, func(ctx *StepContext) error {
		next, err := choose(ctx)
		if err != nil {
			return err
		}
		return ctx.GoTo(next)
	})
}

// Parallel computes branches by stable key within a single revision so the kernel can dispatch them concurrently.
func (w *Workflow) Parallel(key string, branches map[string]StepFunc) *Workflow {
	branches = maps.Clone(branches)
	keys := slices.Sorted(maps.Keys(branches))
	if len(keys) == 0 || slices.ContainsFunc(keys, func(name string) bool {
		return name == "" || branches[name] == nil
	}) {
		return w.Step(key, nil)
	}
	return w.Step(key, func(ctx *StepContext) error {
		for _, name := range keys {
			ctx.branch = name
			if err := branches[name](ctx); err != nil {
				return err
			}
			if ctx.nextSet || ctx.proposal.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE {
				return errors.New("parallel branches must emit intents without changing workflow control")
			}
		}
		ctx.branch = ""
		return ctx.WaitEffects()
	})
}

// Handler returns an http.Handler serving POST /negotiate (defaulting to TIER_L0_MEDIATED unless
// GuaranteeTier is set) and POST /decide for this workflow.
func (w *Workflow) Handler() http.Handler {
	tier := TierL0Mediated
	if w != nil && w.GuaranteeTier != "" {
		tier = w.GuaranteeTier
	}
	return kernel.DeciderHandler{
		GuaranteeTier: tier,
		Decide:        Runner{Workflow: w}.HandleDecideStream,
	}.Handler()
}

type Runner struct {
	Workflow  *Workflow
	Uploader  ArtifactUploader
	Reader    ArtifactReader
	Snapshots *kernel.SnapshotClient
}

type checkpoint struct {
	Cursor     int                        `json:"cursor"`
	Completed  map[string]bool            `json:"completed"`
	Values     map[string]json.RawMessage `json:"values"`
	Effects    map[string]string          `json:"effects,omitempty"`
	Pending    []string                   `json:"pending,omitempty"`
	ProposalID string                     `json:"proposal_id,omitempty"`
}

type StepContext struct {
	// Request is supplied by the kernel and is read-only during decision.
	Request *v1.DecideRequest

	state    *checkpoint
	proposal *v1.Proposal
	workflow *Workflow
	draft    kernel.DraftWriter
	step     string
	branch   string
	nextSet  bool
}

// SendDraft streams an incremental text or reasoning delta when the caller negotiated streaming NDJSON.
func (s *StepContext) SendDraft(text, reasoning string) error {
	if s.draft == nil {
		return nil
	}
	return s.draft.SendDelta(text, reasoning)
}

func (s *StepContext) Set(key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	// Custom MarshalJSON and RawMessage outputs must remain strictly decodable by the next step.
	if !validateStrictJSON(raw) {
		return errors.New("invalid workflow value")
	}
	s.state.Values[key] = raw
	return nil
}

func (s *StepContext) Get(key string, value any) (bool, error) {
	raw, ok := s.state.Values[key]
	if !ok {
		return false, nil
	}
	return true, json.Unmarshal(raw, value)
}

func (s *StepContext) Completed(key string) bool { return s.state.Completed[key] }

func (s *StepContext) EffectID(intentID string) string { return s.state.Effects[intentID] }

// EffectOutcome returns the latest recorded outcome for an effect (accepting either
// a bound intentID or a raw kernel effectID), exposing UNKNOWN and FAILED_CONFIRMED explicitly.
func (s *StepContext) EffectOutcome(idOrIntentID string) (kernel.EffectOutcome, bool) {
	id := s.state.Effects[idOrIntentID]
	if id == "" {
		id = idOrIntentID
	}
	return kernel.LatestEffectOutcome(s.Request, id)
}

// SuccessfulInlineResult returns the complete inline result body for a bound intentID or effectID.
func (s *StepContext) SuccessfulInlineResult(idOrIntentID string) *v1.EffectResultBody {
	id := s.state.Effects[idOrIntentID]
	if id == "" {
		id = idOrIntentID
	}
	return kernel.SuccessfulInlineResult(s.Request, id)
}

// CapabilityVersion returns the advertised version for capabilityID in the current request.
func (s *StepContext) CapabilityVersion(capabilityID string) string {
	return kernel.CapabilityVersion(s.Request, capabilityID)
}

// LastUserText extracts the latest plain-text user input from the current request's new_facts.
func (s *StepContext) LastUserText() string {
	return kernel.LastUserText(s.Request)
}

func (s *StepContext) GoTo(key string) error {
	for i, step := range s.workflow.steps {
		if step.key == key {
			s.state.Cursor, s.nextSet = i, true
			return nil
		}
	}
	return fmt.Errorf("unknown workflow step %q", key)
}

func (s *StepContext) WaitEffects(ids ...string) error {
	if len(ids) == 0 && len(s.proposal.GetIntents()) == 0 {
		return errors.New("wait requires effects")
	}
	return s.control(&v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: slices.Clone(ids)})
}

func (s *StepContext) WaitTimer(at time.Time) error {
	ts := timestamppb.New(at)
	if at.IsZero() || ts.CheckValid() != nil {
		return errors.New("invalid resume time")
	}
	return s.control(&v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, ResumeAt: ts})
}

func (s *StepContext) Done() error {
	return s.control(&v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE})
}

func (s *StepContext) Fail(code string) error {
	return s.control(&v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: code})
}

func (s *StepContext) control(value *v1.WaitOrDone) error {
	if s.proposal.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE {
		return errors.New("workflow step has multiple control decisions")
	}
	s.proposal.Control = value
	s.proposal.Barrier = v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS
	return nil
}

func (s *StepContext) Emit(key string, input *v1.EffectIntent) (string, error) {
	if key == "" || input == nil {
		return "", errors.New("intent key and effect are required")
	}
	intent := proto.CloneOf(input)
	intent.IntentId = stableID("intent", s.Request, s.step, s.branch, key)
	for _, previous := range s.proposal.GetIntents() {
		if previous.GetIntentId() == intent.IntentId {
			return "", fmt.Errorf("duplicate intent key %q", key)
		}
	}
	s.proposal.Intents = append(s.proposal.Intents, intent)
	if s.proposal.Barrier == v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY {
		s.proposal.Barrier = v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS
	}
	return intent.IntentId, nil
}

// EffectTarget describes the destination verified by L0 and the summary shown on approval screens.
type EffectTarget struct {
	Recipient, Resource               string
	Texts, ArtifactRefs, ExternalURLs []string
}

// BindIntent binds raw parameters and safety projection; callers must supply matching Recipient and Resource.
func BindIntent(intent *v1.EffectIntent, target EffectTarget) error {
	if intent == nil || target.Recipient == "" || target.Resource == "" {
		return errors.New("intent recipient and resource are required")
	}
	hash, err := jcs.ParamsSHA256(intent.GetParamsJson())
	if err != nil {
		return err
	}
	intent.Recipient, intent.Resource = target.Recipient, target.Resource
	intent.ArtifactRefs = slices.Clone(target.ArtifactRefs)
	intent.SafetyProjection = &v1.SafetyProjection{
		Recipient: target.Recipient, PayloadSha256: hash, Texts: slices.Clone(target.Texts),
		ArtifactRefs: slices.Clone(target.ArtifactRefs), ExternalUrls: slices.Clone(target.ExternalURLs),
	}
	return nil
}

func (s *StepContext) emitBound(key string, intent *v1.EffectIntent, target EffectTarget) (string, error) {
	if err := BindIntent(intent, target); err != nil {
		return "", err
	}
	return s.Emit(key, intent)
}

func (s *StepContext) Capability(key, id, version string, target EffectTarget, payload []byte) (string, error) {
	return s.emitBound(key, &v1.EffectIntent{Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: id, CapabilityVersion: version, ParamsJson: payload}, target)
}

func (s *StepContext) Output(key string, target EffectTarget, payload []byte) (string, error) {
	return s.emitBound(key, &v1.EffectIntent{
		Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		ParamsJson:        payload,
	}, target)
}

// Reply emits a plain-text end_user output intent with key "reply".
func (s *StepContext) Reply(text string) (string, error) {
	if text == "" {
		return "", errors.New("reply text is required")
	}
	payload, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return "", err
	}
	return s.Output("reply", EffectTarget{
		Recipient: "end_user",
		Resource:  "output://end_user/reply",
		Texts:     []string{text},
	}, payload)
}

func (s *StepContext) Interaction(key string, target EffectTarget, payload []byte) (string, error) {
	return s.emitBound(key, &v1.EffectIntent{
		Kind:              v1.EffectKind_EFFECT_KIND_INTERACTION,
		CapabilityId:      "interaction",
		CapabilityVersion: "v1",
		ParamsJson:        payload,
	}, target)
}

func (s *StepContext) Schedule(key string, target EffectTarget, payload []byte) (string, error) {
	return s.emitBound(key, &v1.EffectIntent{
		Kind:              v1.EffectKind_EFFECT_KIND_SCHEDULE,
		CapabilityId:      "schedule",
		CapabilityVersion: "v1",
		ParamsJson:        payload,
	}, target)
}

func (s *StepContext) SpawnChild(key string, target EffectTarget, payload []byte) (string, error) {
	return s.emitBound(key, &v1.EffectIntent{
		Kind:              v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
		CapabilityId:      "child_execution",
		CapabilityVersion: "v1",
		ParamsJson:        payload,
	}, target)
}

func (s *StepContext) Cancel(key, effectID string, target EffectTarget) (string, error) {
	if effectID == "" {
		return "", errors.New("effect ID is required")
	}
	if target.Recipient == "" {
		target.Recipient = "cancel"
	}
	if target.Resource == "" {
		target.Resource = effectID
	}
	return s.emitBound(key, &v1.EffectIntent{
		Kind:              v1.EffectKind_EFFECT_KIND_CANCEL,
		CapabilityId:      "cancel",
		CapabilityVersion: "v1",
		TargetEffectId:    effectID,
		ParamsJson:        []byte("{}"),
	}, target)
}

func (s *StepContext) Compensate(key, effectID string, input *v1.EffectIntent) (string, error) {
	if effectID == "" || input == nil {
		return "", errors.New("compensation requires an effect to compensate and a new intent")
	}
	intent := proto.CloneOf(input)
	intent.CompensationOf = effectID
	return s.Emit(key, intent)
}

func stableID(prefix string, req *v1.DecideRequest, keys ...string) string {
	parts := append([]string{prefix, req.GetExecId(), strconv.FormatUint(req.GetStateRev(), 10)}, keys...)
	h := sha256.New()
	for _, part := range parts {
		_, _ = fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return prefix + "_" + hex.EncodeToString(h.Sum(nil))
}

// HandleDecide restores the step cursor and emits the updated cursor and intents in the same proposal.
func (r Runner) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return r.HandleDecideStream(ctx, req, nil)
}

// HandleDecideStream runs the current workflow step with optional incremental draft streaming.
func (r Runner) HandleDecideStream(ctx context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
	w := r.Workflow
	if w == nil || w.BizVersion == "" || w.BizStateVersion == "" || len(w.steps) == 0 {
		return nil, errors.New("workflow requires both versions and at least one step")
	}
	if err := ValidateDecide(req); err != nil {
		return nil, err
	}
	if req.GetBizVersion() != w.BizVersion {
		return nil, errors.New("unsupported workflow version")
	}
	keys := make(map[string]bool, len(w.steps))
	for _, step := range w.steps {
		if step.key == "" || step.run == nil || keys[step.key] {
			return nil, errors.New("invalid or duplicate workflow step")
		}
		keys[step.key] = true
	}
	state, err := r.restore(ctx, req, keys)
	if err != nil {
		return nil, err
	}
	if state.Cursor < 0 || state.Cursor >= len(w.steps) {
		return nil, errors.New("invalid workflow cursor")
	}

	current := w.steps[state.Cursor]
	proposal := &v1.Proposal{
		ProposalId: stableID("proposal", req, current.key), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(), BizStateVersion: w.BizStateVersion,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
	sc := &StepContext{Request: req, workflow: w, proposal: proposal, state: state, draft: draft, step: current.key}
	if err := current.run(sc); err != nil {
		return nil, err
	}
	state.Completed[current.key] = true
	if !sc.nextSet {
		state.Cursor++
	}
	if state.Cursor == len(w.steps) && proposal.GetControl().GetKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE {
		if err := sc.Done(); err != nil {
			return nil, err
		}
	}
	if state.Cursor == len(w.steps) && (proposal.GetControl().GetKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER ||
		proposal.GetControl().GetKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS) {
		return nil, errors.New("waiting workflow needs a continuation step")
	}
	state.Pending = nil
	state.ProposalID = proposal.GetProposalId()
	for _, intent := range proposal.GetIntents() {
		state.Pending = append(state.Pending, intent.GetIntentId())
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	builder := kernel.NewProposal(req).
		ProposalID(proposal.GetProposalId()).
		Barrier(proposal.GetBarrier())
	for _, intent := range proposal.GetIntents() {
		builder.AddIntent(intent)
	}
	switch ctrl := proposal.GetControl(); ctrl.GetKind() {
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
		builder.Continue()
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		builder.WaitEffects(ctrl.GetEffectIds()...)
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		builder.WaitTimer(ctrl.GetResumeAt().AsTime())
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
		builder.Done()
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
		builder.Fail(ctrl.GetFailureCode())
	default:
		return nil, errors.New("unsupported workflow control kind")
	}
	uploader := r.Uploader
	if uploader == nil && r.Snapshots != nil && req.GetStepToken() != "" {
		uploader = r.Snapshots.SnapshotStore(req.GetStepToken())
	}
	var spill func(context.Context, string, []byte) (string, error)
	if uploader != nil {
		spill = func(ctx context.Context, proposalID string, data []byte) (string, error) {
			return uploader.Upload(ctx, req.GetSessionId(), proposalID, data)
		}
	}
	return builder.ExactSnapshotSpill(ctx, raw, w.BizStateVersion, spill).Build()
}

func (r Runner) restore(ctx context.Context, req *v1.DecideRequest, keys map[string]bool) (*checkpoint, error) {
	raw := req.GetExactSnapshot()
	ref := req.GetExactSnapshotArtifactRef()
	if req.GetStateRev() == 0 && len(raw) == 0 && ref == "" && req.GetBizStateVersion() == "" {
		return &checkpoint{Completed: map[string]bool{}, Values: map[string]json.RawMessage{}, Effects: map[string]string{}}, nil
	}
	if req.GetStateRev() == 0 || req.GetBizStateVersion() != r.Workflow.BizStateVersion || (len(raw) == 0) == (ref == "") {
		return nil, errors.New("missing workflow snapshot or unsupported state version")
	}
	if ref != "" {
		reader := r.Reader
		if reader == nil {
			reader, _ = r.Uploader.(ArtifactReader)
		}
		if reader == nil && r.Snapshots != nil && req.GetStepToken() != "" {
			reader = r.Snapshots.SnapshotStore(req.GetStepToken())
		}
		if reader == nil {
			return nil, errors.New("workflow snapshot artifact reader is unavailable")
		}
		var err error
		raw, err = reader.Read(ctx, req.GetSessionId(), ref)
		if err != nil {
			return nil, err
		}
	}
	// Cursor 0 is valid for the first step; missing or null must retain the negative sentinel to avoid silently rerunning step 0.
	state := &checkpoint{Cursor: -1, Effects: map[string]string{}}
	err := decodeStrictCheckpoint(raw, state)
	if err != nil || state.ProposalID == "" || len(state.Completed) == 0 || state.Values == nil || state.Effects == nil {
		return nil, errors.New("invalid workflow snapshot")
	}
	for key, done := range state.Completed {
		if !done || !keys[key] {
			return nil, errors.New("invalid completed workflow step")
		}
	}
	if err := state.bindEffects(req); err != nil {
		return nil, err
	}
	return state, nil
}

// validateStrictJSON rejects duplicate keys and trailing garbage via stdlib decoding while preserving valid 64-bit JSON values.
func validateStrictJSON(raw []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := validateStrictJSONValue(dec, 0); err != nil {
		return false
	}
	_, err := dec.Token()
	return errors.Is(err, io.EOF)
}

func validateStrictJSONValue(dec *json.Decoder, depth int) error {
	if depth > 128 {
		return errors.New("json depth limit exceeded")
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]struct{}{}
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := kTok.(string)
			if !ok {
				return errors.New("expected object key")
			}
			if _, dup := seen[key]; dup {
				return errors.New("duplicate json object key")
			}
			seen[key] = struct{}{}
			if err := validateStrictJSONValue(dec, depth+1); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim('}') {
			return errors.New("unterminated json object")
		}
	case '[':
		for dec.More() {
			if err := validateStrictJSONValue(dec, depth+1); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim(']') {
			return errors.New("unterminated json array")
		}
	default:
		return errors.New("unexpected json delimiter")
	}
	return nil
}

// decodeStrictCheckpoint matches field names strictly and rejects duplicate/unknown keys, null cursors, and trailing bytes without encoding/json/v1.
func decodeStrictCheckpoint(raw []byte, dst *checkpoint) error {
	if !validateStrictJSON(raw) {
		return errors.New("invalid json")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return errors.New("invalid checkpoint object")
	}
	for k, v := range fields {
		trimmed := bytes.TrimSpace(v)
		switch k {
		case "cursor":
			if bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(trimmed, &dst.Cursor); err != nil {
				return err
			}
		case "completed":
			if bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(trimmed, &dst.Completed); err != nil {
				return err
			}
		case "values":
			if bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(trimmed, &dst.Values); err != nil {
				return err
			}
		case "effects":
			if bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(trimmed, &dst.Effects); err != nil {
				return err
			}
		case "pending":
			if bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(trimmed, &dst.Pending); err != nil {
				return err
			}
		case "proposal_id":
			if bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(trimmed, &dst.ProposalID); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unknown checkpoint field %q", k)
		}
	}
	return nil
}

// Every committed acceptance event follows the proposal consumed watermark; verify restored revision even without pending effects.
func (state *checkpoint) bindEffects(req *v1.DecideRequest) error {
	var receipt *v1.ProposalAccepted
	for _, fact := range req.GetNewFacts() {
		p := fact.GetProposalAccepted()
		if p == nil || p.GetExecId() != req.GetExecId() || p.GetStateRev() != req.GetStateRev() {
			continue
		}
		if receipt != nil || p.GetProposalId() != state.ProposalID {
			return errors.New("ambiguous or mismatched workflow receipt")
		}
		receipt = p
	}
	if receipt == nil || len(receipt.GetEffectIds()) != len(state.Pending) {
		return errors.New("missing workflow receipt or mismatched pending intents")
	}
	seen := make(map[string]bool, len(state.Effects)+len(state.Pending))
	for key, id := range state.Effects {
		if key == "" || id == "" || seen[id] {
			return errors.New("invalid workflow effect mapping")
		}
		seen[id] = true
	}
	for i, key := range state.Pending {
		id := receipt.GetEffectIds()[i]
		if key == "" || id == "" || state.Effects[key] != "" || seen[id] {
			return errors.New("invalid pending effect mapping")
		}
		state.Effects[key], seen[id] = id, true
	}
	state.Pending = nil
	return nil
}
