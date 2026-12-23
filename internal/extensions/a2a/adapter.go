// Package a2a 将已批准的出站任务交给显式登记的 A2A 对端。
package a2a

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

const AdapterID = effect.ThirdPartyA2AAdapterID

var opaqueID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type Registration struct {
	Endpoint      string                    `json:"endpoint"`
	Protocol      string                    `json:"protocol"`
	Recipient     string                    `json:"recipient"`
	Resource      string                    `json:"resource"`
	Token         string                    `json:"token"`
	CallbackToken string                    `json:"callback_token"`
	Spec          *v2.AdapterCapabilitySpec `json:"spec"`
}

type peer struct {
	Registration
	window time.Duration
}

type capabilityKey struct{ id, version string }

type Adapter struct {
	peers    map[capabilityKey]peer
	clock    clock.Clock
	store    Store
	verifier effect.ProofVerifier
	http     *http.Client
}

func New(registrations []Registration, store Store, verifier effect.ProofVerifier, clk clock.Clock, client *http.Client) (*Adapter, error) {
	if len(registrations) == 0 || store == nil || verifier == nil || clk == nil {
		return nil, effect.ErrInvalid
	}
	h := http.Client{}
	if client != nil {
		h = *client
	}
	h.Timeout = 15 * time.Second
	// 登记同时固定目的端及凭据的受众。
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	a := &Adapter{peers: make(map[capabilityKey]peer), clock: clk, store: store, verifier: verifier, http: &h}
	for _, r := range registrations {
		if err := a.register(r); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func (a *Adapter) register(r Registration) error {
	u, err := url.Parse(r.Endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())) ||
		r.Protocol != ProtocolVersion || r.Recipient == "" || r.Resource == "" || r.Spec == nil ||
		(r.CallbackToken != "" && r.CallbackToken == r.Token) {
		return effect.ErrInvalid
	}
	raw, err := proto.Marshal(r.Spec)
	if err != nil {
		return effect.ErrInvalid
	}
	spec, err := v2.DecodeAdapterCapabilitySpecProto(raw)
	window := time.Duration(spec.GetIdempotencyWindowSeconds()) * time.Second
	if err != nil || spec.CanonicalizerVersion != "jcs" || spec.RequiresPrepare || window >= claimTTL {
		return effect.ErrInvalid
	}
	key := capabilityKey{spec.CapabilityId, spec.CapabilityVersion}
	if _, ok := a.peers[key]; ok {
		return effect.ErrInvalid
	}
	for _, existing := range a.peers {
		if r.CallbackToken != "" && r.CallbackToken == existing.CallbackToken &&
			(r.Endpoint != existing.Endpoint || r.Recipient != existing.Recipient) {
			return effect.ErrInvalid
		}
	}
	r.Spec = spec
	a.peers[key] = peer{Registration: r, window: window}
	return nil
}

func (a *Adapter) Specs(context.Context) ([]*v2.AdapterCapabilitySpec, error) {
	specs := make([]*v2.AdapterCapabilitySpec, 0, len(a.peers))
	for _, p := range a.peers {
		specs = append(specs, proto.CloneOf(p.Spec))
	}
	slices.SortFunc(specs, func(a, b *v2.AdapterCapabilitySpec) int {
		if n := strings.Compare(a.CapabilityId, b.CapabilityId); n != 0 {
			return n
		}
		return strings.Compare(a.CapabilityVersion, b.CapabilityVersion)
	})
	return specs, nil
}

type taskParams struct {
	Task    string  `json:"task"`
	Context *string `json:"context,omitempty"`
}

func project(raw []byte, recipient string) (taskParams, []byte, *v2.SafetyProjection, error) {
	canonical, err := jcs.Canonicalize(raw)
	if err != nil || len(canonical) > maxBody/2 {
		return taskParams{}, nil, nil, effect.ErrInvalid
	}
	var fields map[string]json.RawMessage
	var params taskParams
	if json.Unmarshal(canonical, &fields) != nil || json.Unmarshal(canonical, &params) != nil || params.Task == "" {
		return taskParams{}, nil, nil, effect.ErrInvalid
	}
	for k, value := range fields {
		if (k != "task" && k != "context") || bytes.Equal(value, []byte("null")) {
			return taskParams{}, nil, nil, effect.ErrInvalid
		}
	}
	digest, err := jcs.ParamsSHA256(canonical)
	if err != nil {
		return taskParams{}, nil, nil, effect.ErrInvalid
	}
	texts := []string{params.Task}
	if params.Context != nil {
		texts = append(texts, *params.Context)
	}
	return params, canonical, &v2.SafetyProjection{Recipient: recipient, PayloadSha256: digest, Texts: texts}, nil
}

// ApprovalParams 与 Prepare 共用登记协议的投影器。即使提案方重算了摘要，也不能改写展示正文。
func ApprovalParams(intent *v2.EffectIntent) ([]string, error) {
	params, _, projection, err := project(intent.GetParamsJson(), intent.GetRecipient())
	if err != nil || !proto.Equal(projection, intent.GetSafetyProjection()) {
		return nil, effect.ErrInvalid
	}
	names := []string{"task"}
	if params.Context != nil {
		names = append(names, "context")
	}
	return names, nil
}

// Prepare 提供同源审批展示。派发固定使用 JCS 参数绑定模式。
func (a *Adapter) Prepare(_ context.Context, req *v2.PrepareRequest) (*v2.PrepareResponse, error) {
	p, ok := a.peers[capabilityKey{req.GetCapabilityId(), req.GetCapabilityVersion()}]
	if !ok || req.GetRecipient() != p.Recipient || req.GetResource() != p.Resource ||
		len(req.ProtoReflect().GetUnknown()) != 0 {
		return nil, effect.ErrInvalid
	}
	_, canonical, projection, err := project(req.GetParamsJson(), p.Recipient)
	if err != nil {
		return nil, err
	}
	return &v2.PrepareResponse{ImmutableCommand: canonical, DisplayManifestJcs: canonical, SafetyProjection: projection}, nil
}

type commandKey struct{}

// WithCommand 携带 L0 核验过的命令及当前撤销代次，供接收方重算绑定。
func WithCommand(ctx context.Context, command effect.ApprovalInput) context.Context {
	return context.WithValue(ctx, commandKey{}, command)
}

type deliveryClaim struct {
	a        *Adapter
	peer     peer
	delivery uint64
	deadline time.Time
}

func (d *deliveryClaim) Claim(ctx context.Context, effectID, jti string, mode v2.IdempotencyMode) (bool, error) {
	now := d.a.clock.Now()
	var c Claim
	var err error
	replay := d.delivery > 1
	if replay {
		if mode != v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
			return false, adapter.ErrReplayConflict
		}
		c, err = d.a.store.Get(ctx, effectID, now)
		if errors.Is(err, ErrClaimMissing) || (err == nil && c.JTI != jti) {
			return false, adapter.ErrReplayConflict
		}
	} else {
		var duplicate bool
		c, duplicate, err = d.a.store.Claim(ctx, Claim{JTI: jti, EffectID: effectID, ExpiresAt: now.Add(claimTTL).Truncate(time.Microsecond)})
		if duplicate {
			return false, adapter.ErrReplayConflict
		}
	}
	if err != nil {
		return false, err
	}
	if mode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
		// 以首次认领作为最早可能发送的时点，避免重启后滑动去重窗口。
		d.deadline = d.deadline.Truncate(time.Microsecond)
		d.deadline = minTime(d.deadline, c.ExpiresAt.Add(d.peer.window-claimTTL).Truncate(time.Microsecond))
	}
	if !now.Before(d.deadline) {
		return false, adapter.ErrDispatchDeadline
	}
	return replay, nil
}

type dispatchVerifier struct {
	effect.ProofVerifier
	claim *deliveryClaim
}

func (v dispatchVerifier) VerifyApprovalProof(token, domain string, binding adapter.ApprovalProofBinding) (adapter.TokenLifetime, error) {
	life, err := v.ProofVerifier.VerifyApprovalProof(token, domain, auth.ApprovalProofBinding{
		Audience:          binding.Audience,
		EffectID:          binding.EffectID,
		CapabilityVersion: binding.CapabilityVersion,
		Resource:          binding.Resource,
		ParamsSHA256:      binding.ParamsSHA256,
		ProjectionSHA256:  binding.ProjectionSHA256,
		Approver:          binding.Approver,
		RevocationEpoch:   binding.RevocationEpoch,
	})
	if err == nil {
		v.claim.deadline = minTime(v.claim.deadline, life.ExpiresAt)
	}
	return adapter.TokenLifetime{JTI: life.JTI, IssuedAt: life.IssuedAt, ExpiresAt: life.ExpiresAt}, err
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func (a *Adapter) Dispatch(ctx context.Context, req *v2.DispatchRequest) (*v2.DispatchResponse, error) {
	observations, err := a.DispatchObservations(ctx, req)
	return &v2.DispatchResponse{Evidence: primary(observations)}, err
}

func (a *Adapter) DispatchObservations(ctx context.Context, req *v2.DispatchRequest) ([]Observation, error) {
	p, ok := a.peers[capabilityKey{req.GetCapabilityId(), req.GetCapabilityVersion()}]
	cmd, hasCommand := ctx.Value(commandKey{}).(effect.ApprovalInput)
	if !ok || !hasCommand || req.GetDeliveryNo() == 0 || req.GetDispatchEpoch() == 0 ||
		req.GetImmutableCommandRef() != "" || cmd.Audience != AdapterID || cmd.Recipient != p.Recipient || cmd.Resource != p.Resource {
		return nil, auth.ErrInvalidKernelToken
	}
	_, canonical, projection, err := project(cmd.ParamsJSON, p.Recipient)
	if err != nil || !proto.Equal(projection, cmd.Projection) {
		return nil, auth.ErrInvalidKernelToken
	}
	claim := &deliveryClaim{a: a, peer: p, delivery: req.DeliveryNo, deadline: req.GetDeadline().AsTime()}
	guard := adapter.ProofGuard{Now: a.clock.Now, Verifier: dispatchVerifier{a.verifier, claim}, Deduper: claim}
	in := adapter.CommandInput{
		SessionID:         cmd.Key.SessionID,
		EffectID:          cmd.Key.EffectID,
		Audience:          cmd.Audience,
		Domain:            cmd.Domain,
		CapabilityID:      cmd.CapabilityID,
		CapabilityVersion: cmd.CapabilityVersion,
		Recipient:         cmd.Recipient,
		Resource:          cmd.Resource,
		Approver:          cmd.Approver,
		RevocationEpoch:   cmd.RevocationEpoch,
		RequiresPrepare:   cmd.RequiresPrepare,
		ParamsJSON:        cmd.ParamsJSON,
		Projection:        cmd.Projection,
		Prepared:          cmd.Prepared,
	}
	if _, err := guard.Authorize(ctx, req, p.Spec, in); err != nil {
		return nil, err
	}
	remaining := claim.deadline.Sub(a.clock.Now())
	if remaining <= 0 {
		return nil, adapter.ErrDispatchDeadline
	}
	callCtx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	response, err := p.rpc(callCtx, a.http, req.EffectId+"/"+strconv.FormatUint(req.DeliveryNo, 10), "message/send", map[string]any{
		"message": message{Kind: "message", Role: "user", MessageID: req.EffectId,
			Parts: []part{{Kind: "text", Text: string(canonical)}}},
		"configuration": map[string]bool{"blocking": false},
		"metadata":      map[string]receiptMetadata{receiptProfile: {EffectID: req.EffectId, NotAfter: &claim.deadline}},
	})
	if err != nil {
		return nil, err
	}
	return a.observe(ctx, req.EffectId, response)
}

func (a *Adapter) Reconcile(ctx context.Context, req *v2.ReconcileRequest) (*v2.ReconcileResponse, error) {
	observations, err := a.ReconcileObservations(ctx, req)
	return &v2.ReconcileResponse{Evidence: primary(observations)}, err
}

func (a *Adapter) ReconcileObservations(ctx context.Context, req *v2.ReconcileRequest) ([]Observation, error) {
	p, ok := a.peers[capabilityKey{req.GetCapabilityId(), req.GetCapabilityVersion()}]
	if !ok || req.GetEffectId() == "" || req.GetDispatchEpoch() == 0 || len(req.ProtoReflect().GetUnknown()) != 0 {
		return nil, effect.ErrInvalid
	}
	if p.Spec.ReconcileMode != v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID {
		return []Observation{{Evidence: &v2.AdapterEvidence{ReceiverReceiptId: "a2a:outcome-unknown",
			OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN}}}, nil
	}
	return a.query(ctx, p, req.EffectId, "tasks/get")
}

func (a *Adapter) Cancel(ctx context.Context, req *v2.CancelEffectRequest) (*v2.CancelEffectResponse, error) {
	observations, err := a.CancelObservations(ctx, req)
	return &v2.CancelEffectResponse{Evidence: primary(observations)}, err
}

func (a *Adapter) CancelObservations(ctx context.Context, req *v2.CancelEffectRequest) ([]Observation, error) {
	p, ok := a.peers[capabilityKey{req.GetCapabilityId(), req.GetCapabilityVersion()}]
	if !ok || req.GetEffectId() == "" || req.GetDispatchEpoch() == 0 || len(req.ProtoReflect().GetUnknown()) != 0 {
		return nil, effect.ErrInvalid
	}
	if p.Spec.CancelMode != v2.CancelMode_CANCEL_MODE_REQUEST {
		return nil, nil
	}
	return a.query(ctx, p, req.EffectId, "tasks/cancel")
}

func (a *Adapter) query(ctx context.Context, p peer, effectID, method string) ([]Observation, error) {
	c, err := a.store.Get(ctx, effectID, a.clock.Now())
	if err != nil {
		return nil, err
	}
	id := c.RemoteTaskID
	if id == "" {
		if method != "tasks/get" {
			return nil, nil
		}
		id = effectID
	}
	result, err := p.rpc(ctx, a.http, effectID+"/"+method, method, map[string]any{
		"id": id, "metadata": map[string]receiptMetadata{receiptProfile: {EffectID: effectID}},
	})
	if err != nil {
		return nil, err
	}
	return a.observe(ctx, effectID, result)
}

// ObserveCallback 验证对端凭据，并与同步回执走同一路径。调用方以既有 L0 效果绑定请求。
func (a *Adapter) ObserveCallback(ctx context.Context, req *v2.ReconcileRequest, token string, raw json.RawMessage) ([]Observation, error) {
	p, ok := a.peers[capabilityKey{req.GetCapabilityId(), req.GetCapabilityVersion()}]
	if !ok || p.CallbackToken == "" || req.GetDispatchEpoch() == 0 || !sameToken(token, p.CallbackToken) ||
		len(req.ProtoReflect().GetUnknown()) != 0 {
		return nil, auth.ErrInvalidKernelToken
	}
	var result task
	if len(raw) > maxBody || json.Unmarshal(raw, &result) != nil {
		return nil, ErrPeerResponse
	}
	return a.observe(ctx, req.EffectId, result)
}

func sameToken(a, b string) bool {
	x, y := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(x[:], y[:]) == 1
}

// Observation 的正文仅用于受控回注。证据引用和私有表都只保留不透明标识。
type Observation struct {
	Evidence   *v2.AdapterEvidence `json:"evidence"`
	Content    []string            `json:"content,omitempty"`
	Provenance v2.Provenance       `json:"provenance,omitempty"`
	DataLabels []string            `json:"data_labels,omitempty"`
}

func (a *Adapter) observe(ctx context.Context, effectID string, t task) ([]Observation, error) {
	var m receiptMetadata
	if t.Kind != "task" || !opaqueID.MatchString(t.ID) ||
		json.Unmarshal(t.Metadata[receiptProfile], &m) != nil || m.EffectID == "" || m.EffectID != effectID {
		return nil, ErrPeerResponse
	}
	outcome, err := taskOutcome(t.Status.State, m.NotExecuted)
	if err != nil {
		return nil, err
	}
	var out []Observation
	appendReceipt := func(id string, knowledge v2.OutcomeKnowledge, disposition v2.CancelDisposition) {
		out = append(out, Observation{Evidence: &v2.AdapterEvidence{ReceiverReceiptId: id,
			OutcomeKnowledge: knowledge, CancelDisposition: disposition, EvidenceRef: "a2a:task:" + t.ID}})
	}
	const noCancel = v2.CancelDisposition_CANCEL_DISPOSITION_NONE
	if m.Accepted != "" {
		appendReceipt(m.Accepted, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING, noCancel)
	}
	if m.Terminal != "" && outcome != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
		appendReceipt(m.Terminal, outcome, noCancel)
	}
	if m.Cancelled != "" && t.Status.State == "canceled" && m.NotExecuted {
		appendReceipt(m.Cancelled, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED, v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED)
	}
	for i, observation := range out {
		id := observation.Evidence.ReceiverReceiptId
		if !opaqueID.MatchString(id) || slices.ContainsFunc(out[:i], func(s Observation) bool { return s.Evidence.ReceiverReceiptId == id }) {
			return nil, ErrPeerResponse
		}
	}
	if len(out) == 0 {
		return nil, ErrPeerResponse
	}
	if err := a.store.BindTask(ctx, effectID, t.ID, a.clock.Now()); err != nil {
		return nil, err
	}
	last := &out[len(out)-1]
	last.Provenance = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
	last.DataLabels = []string{"origin:third_party", "taint:untrusted_external"}
	if t.Status.Message != nil {
		last.Content = appendParts(last.Content, t.Status.Message.Parts)
	}
	for _, artifact := range t.Artifacts {
		last.Content = appendParts(last.Content, artifact.Parts)
	}
	return out, nil
}

func appendParts(content []string, parts []part) []string {
	for _, p := range parts {
		if p.Kind == "text" && p.Text != "" {
			content = append(content, p.Text)
		}
	}
	return content
}

func primary(observations []Observation) *v2.AdapterEvidence {
	if len(observations) == 0 {
		return nil
	}
	return observations[len(observations)-1].Evidence
}

func taskOutcome(state string, notExecuted bool) (v2.OutcomeKnowledge, error) {
	switch state {
	case "completed":
		if !notExecuted {
			return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, nil
		}
	case "failed", "rejected", "canceled":
		if notExecuted {
			return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED, nil
		}
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN, nil
	case "submitted", "working", "input-required", "auth-required":
		if !notExecuted {
			return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING, nil
		}
	}
	return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED, ErrPeerResponse
}

func (a *Adapter) Prune(ctx context.Context) error { return a.store.Prune(ctx, a.clock.Now()) }
