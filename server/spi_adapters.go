package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	spispeech "github.com/ruipengliu/yanshi/spi/speech"
)

// --- Auth & TenantDirectory adapters ---

func toKernelPrincipal(p spiauth.Principal) auth.Principal {
	endUser := p.Tenant.EndUser
	if p.IsService {
		endUser = ""
	}
	return auth.Principal{
		BusinessLine: p.Tenant.BusinessLine,
		EndUser:      endUser,
		Unrestricted: p.Unrestricted,
	}
}

func toSPIPrincipal(p auth.Principal) spiauth.Principal {
	return spiauth.Principal{
		Tenant: spi.TenantContext{
			BusinessLine: p.BusinessLine,
			EndUser:      p.EndUser,
		},
		IsService:    p.Service(),
		Unrestricted: p.Unrestricted,
	}
}

func adaptSPIAuth(res spiauth.Result) (auth.Verifier, node.Authenticator, auth.ClientAccessPolicy, func(string, consent.Kind) bool, func(string) (string, bool), error) {
	if res.Authenticator == nil {
		return nil, nil, nil, nil, nil, errors.New("strategies.auth factory returned nil Authenticator")
	}
	verifier := auth.NewExternalVerifier(func(token string) (auth.Principal, error) {
		p, err := res.Authenticator.Verify(context.Background(), token)
		if err != nil {
			if errors.Is(err, spiauth.ErrUnauthenticated) {
				return auth.Principal{}, auth.ErrUnauthenticated
			}
			return auth.Principal{}, auth.ErrUnauthenticated
		}
		return toKernelPrincipal(p), nil
	})
	var nodeAuth node.Authenticator
	if res.NodeAuthenticator != nil {
		nodeAuth = spiNodeAuthAdapter{na: res.NodeAuthenticator}
	} else {
		nodeAuth = node.TokenAuth{Verifier: verifier}
	}
	var clientAccess auth.ClientAccessPolicy
	var consentFn func(string, consent.Kind) bool
	var domainFn func(string) (string, bool)
	if res.Directory != nil {
		dir := res.Directory
		clientAccess = spiClientAccessAdapter{dir: dir}
		consentFn = func(businessLine string, kind consent.Kind) bool {
			pol, ok := dir.Lookup(businessLine)
			if !ok {
				return false
			}
			return pol.ConsentEnabled[string(kind)]
		}
		domainFn = func(businessLine string) (string, bool) {
			pol, ok := dir.Lookup(businessLine)
			if !ok || !pol.Known {
				return "", false
			}
			return pol.IdentityDomain, true
		}
	}
	return verifier, nodeAuth, clientAccess, consentFn, domainFn, nil
}

type spiNodeAuthAdapter struct {
	na spiauth.NodeAuthenticator
}

func (a spiNodeAuthAdapter) Authenticate(ctx context.Context, h *v2.Hello) (node.Identity, error) {
	p, err := a.na.VerifyNode(ctx, h.GetToken())
	if err != nil || p.IsService || p.Tenant.BusinessLine == "" || p.Tenant.EndUser == "" {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	if h.GetBusinessLine() != "" && h.GetBusinessLine() != p.Tenant.BusinessLine {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	if h.GetEndUser() != "" && h.GetEndUser() != p.Tenant.EndUser {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	return node.Identity{
		BusinessLine: p.Tenant.BusinessLine,
		EndUser:      p.Tenant.EndUser,
	}, nil
}

type spiClientAccessAdapter struct {
	dir spiauth.TenantDirectory
}

func (a spiClientAccessAdapter) AllowsSessionCreation(p auth.Principal) bool {
	if p.Unrestricted || p.Service() {
		return true
	}
	return a.dir.AllowsSessionCreation(toSPIPrincipal(p))
}

func (a spiClientAccessAdapter) AllowsRoute(p auth.Principal, group string) bool {
	if p.Unrestricted || p.Service() {
		return true
	}
	return a.dir.AllowsRoute(toSPIPrincipal(p), group)
}

// --- Secrets -> Outbox TokenCodec adapter ---

func outboxCodecFromSecrets(ring spisecrets.OutboxKeyRing) (*outbox.TokenCodec, error) {
	if ring.ActiveKID == "" && len(ring.Keys) == 0 && len(ring.PartitionKey) == 0 {
		return nil, nil
	}
	return outbox.NewTokenCodec(outbox.TokenConfig{
		ActiveKID:    ring.ActiveKID,
		Keys:         ring.Keys,
		PartitionKey: ring.PartitionKey,
	})
}

// --- RateLimit adapter ---

type spiRateLimiterAdapter struct {
	l spiratelimit.Limiter
}

func adaptSPIRateLimiter(l spiratelimit.Limiter) httpapi.ContextLimiter {
	if l == nil {
		return nil
	}
	return spiRateLimiterAdapter{l: l}
}

func (a spiRateLimiterAdapter) Acquire(businessLine, endUser string, isStream bool) (func(), bool) {
	return a.AcquireContext(context.Background(), businessLine, endUser, isStream)
}

func (a spiRateLimiterAdapter) AcquireStream(businessLine, endUser string) (func(), bool) {
	return a.AcquireStreamContext(context.Background(), businessLine, endUser)
}

func (a spiRateLimiterAdapter) AcquireContext(ctx context.Context, businessLine, endUser string, isStream bool) (func(), bool) {
	tenant := spi.TenantContext{BusinessLine: businessLine, EndUser: endUser}
	if isStream {
		return a.AcquireStreamContext(ctx, businessLine, endUser)
	}
	ok, err := a.l.AllowRequest(ctx, tenant)
	if err != nil || !ok {
		return nil, false
	}
	return func() {}, true
}

func (a spiRateLimiterAdapter) AcquireStreamContext(ctx context.Context, businessLine, endUser string) (func(), bool) {
	tenant := spi.TenantContext{BusinessLine: businessLine, EndUser: endUser}
	rel, ok, err := a.l.AcquireStream(ctx, tenant)
	if err != nil || !ok {
		return nil, false
	}
	if rel == nil {
		rel = func() {}
	}
	return rel, true
}

// --- Policy (Moderation / Disclosure / Relay / Admission) adapters ---

type spiModeratorAdapter struct {
	m spipolicy.Moderator
}

func adaptSPIModerator(m spipolicy.Moderator) moderation.Moderator {
	if m == nil {
		return nil
	}
	return spiModeratorAdapter{m: m}
}

func (a spiModeratorAdapter) Check(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
	stage := spipolicy.StageInput
	if req.Stage == moderation.Output {
		stage = spipolicy.StageOutput
	}
	imgs := make([]spipolicy.MediaRef, len(req.Images))
	for i, img := range req.Images {
		imgs[i] = spipolicy.MediaRef{ArtifactID: img.ArtifactID, MimeType: img.MimeType, Size: img.Size, SHA256: img.SHA256}
	}
	aud := make([]spipolicy.MediaRef, len(req.Audio))
	for i, x := range req.Audio {
		aud[i] = spipolicy.MediaRef{ArtifactID: x.ArtifactID, MimeType: x.MimeType, Size: x.Size, SHA256: x.SHA256}
	}
	v, err := a.m.Check(ctx, spipolicy.ModerationRequest{
		Tenant:    spi.TenantContext{BusinessLine: req.BusinessLine},
		Stage:     stage,
		SessionID: req.SessionID,
		Text:      req.Text,
		Images:    imgs,
		Audio:     aud,
	})
	if err != nil {
		return moderation.Verdict{}, err
	}
	return moderation.Verdict{Block: v.Block, Labels: v.Labels}, nil
}

type spiDisclosureHookAdapter struct {
	h spipolicy.DisclosureHook
}

func adaptSPIDisclosureHooks(hooks []spipolicy.DisclosureHook) []policy.RiskHook {
	if len(hooks) == 0 {
		return nil
	}
	out := make([]policy.RiskHook, 0, len(hooks))
	for _, h := range hooks {
		if h != nil {
			out = append(out, spiDisclosureHookAdapter{h: h})
		}
	}
	return out
}

func exitKindName(k policy.ExitKind) string {
	switch k {
	case policy.ExitReplyArtifact:
		return "reply_artifact"
	case policy.ExitInteractionCard:
		return "interaction_card"
	case policy.ExitCapabilityAdapter:
		return "capability_adapter"
	case policy.ExitMemoryScheduleWrite:
		return "memory_schedule_write"
	case policy.ExitExternalLoop:
		return "external_loop"
	case policy.ExitThirdPartyA2A:
		return "third_party_a2a"
	default:
		return "unknown"
	}
}

func (a spiDisclosureHookAdapter) TightenDisclosure(ctx context.Context, req policy.DisclosureRequest, base policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	spiReq := spipolicy.DisclosureRequest{
		Tenant:           spi.TenantContext{BusinessLine: req.BusinessLine, EndUser: req.EndUser},
		SessionID:        req.SessionID,
		ExitKind:         exitKindName(req.Exit),
		Recipient:        req.Destination,
		Labels:           req.AppendLabels(nil),
		Untrusted:        policy.ExternalProvenance(req.Provenance),
		LocalDestination: req.Local,
	}
	spiBase := spipolicy.DisclosureDecision{
		Allow:           base.Decision != policy.Deny,
		RequireApproval: base.RequiredApproval || base.Decision == policy.RequireApproval,
	}
	next, err := a.h.TightenDisclosure(ctx, spiReq, spiBase)
	if err != nil {
		return policy.DisclosureDecision{}, err
	}
	hookDecision := policy.DisclosureDecision{
		Decision:         policy.Allow,
		RequiredApproval: next.RequireApproval,
	}
	if !next.Allow {
		hookDecision.Decision = policy.Deny
	} else if next.RequireApproval {
		hookDecision.Decision = policy.RequireApproval
	}
	return policy.Tighten(base, hookDecision), nil
}

func adaptSPIRelayPolicy(rp spipolicy.RelayPolicy) policy.RelayPolicy {
	if rp == nil {
		return nil
	}
	return func(ctx context.Context, businessLine, destination string) (bool, error) {
		return rp.AllowRelay(ctx, spi.TenantContext{BusinessLine: businessLine}, destination)
	}
}

type spiAdmissionAdapter struct {
	c spipolicy.AdmissionController
}

func adaptSPIAdmission(c spipolicy.AdmissionController) service.Admission {
	if c == nil {
		return nil
	}
	return spiAdmissionAdapter{c: c}
}

func (a spiAdmissionAdapter) Admit(ctx context.Context, businessLine string) error {
	err := a.c.Admit(ctx, spipolicy.AdmissionRequest{
		Tenant: spi.TenantContext{BusinessLine: businessLine},
	})
	if err != nil {
		return service.ErrOverloaded
	}
	return nil
}

// --- Blob & Sandbox adapters ---

type spiBlobStoreAdapter struct {
	s spiblob.Store
}

func adaptSPIBlobStore(s spiblob.Store) artifact.BlobStore {
	if s == nil {
		return nil
	}
	return spiBlobStoreAdapter{s: s}
}

func (a spiBlobStoreAdapter) Put(ctx context.Context, key string, r io.Reader) error {
	return a.s.Put(ctx, key, r)
}

func (a spiBlobStoreAdapter) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := a.s.Get(ctx, key)
	if errors.Is(err, spiblob.ErrNotFound) {
		return nil, artifact.ErrNotFound
	}
	return rc, err
}

func (a spiBlobStoreAdapter) Copy(ctx context.Context, src, dst string) error {
	err := a.s.Copy(ctx, src, dst)
	if errors.Is(err, spiblob.ErrNotFound) {
		return artifact.ErrNotFound
	}
	return err
}

func (a spiBlobStoreAdapter) Delete(ctx context.Context, key string) error {
	err := a.s.Delete(ctx, key)
	if errors.Is(err, spiblob.ErrNotFound) {
		return artifact.ErrNotFound
	}
	return err
}

type kernelBlobAsSPI struct {
	s artifact.BlobStore
}

func (a kernelBlobAsSPI) Put(ctx context.Context, key string, r io.Reader) error {
	return a.s.Put(ctx, key, r)
}

func (a kernelBlobAsSPI) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := a.s.Get(ctx, key)
	if errors.Is(err, artifact.ErrNotFound) {
		return nil, spiblob.ErrNotFound
	}
	return rc, err
}

func (a kernelBlobAsSPI) Copy(ctx context.Context, src, dst string) error {
	err := a.s.Copy(ctx, src, dst)
	if errors.Is(err, artifact.ErrNotFound) {
		return spiblob.ErrNotFound
	}
	return err
}

func (a kernelBlobAsSPI) Delete(ctx context.Context, key string) error {
	err := a.s.Delete(ctx, key)
	if errors.Is(err, artifact.ErrNotFound) {
		return spiblob.ErrNotFound
	}
	return err
}

type spiSandboxAdapter struct {
	p spisandbox.Provider
}

func adaptSPISandboxProvider(p spisandbox.Provider) sandbox.Provider {
	if p == nil {
		return nil
	}
	return spiSandboxAdapter{p: p}
}

func (a spiSandboxAdapter) Ensure(ctx context.Context, id string) error { return a.p.Ensure(ctx, id) }

func (a spiSandboxAdapter) Exec(ctx context.Context, id string, req sandbox.ExecRequest) (*sandbox.ExecResult, error) {
	res, err := a.p.Exec(ctx, id, spisandbox.ExecRequest{
		Argv:    req.Argv,
		Stdin:   req.Stdin,
		Timeout: req.Timeout,
	})
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, nil
	}
	return &sandbox.ExecResult{
		ExitCode:        res.ExitCode,
		Stdout:          res.Stdout,
		Stderr:          res.Stderr,
		StdoutTruncated: res.StdoutTruncated,
		StderrTruncated: res.StderrTruncated,
		TimedOut:        res.TimedOut,
	}, nil
}

func (a spiSandboxAdapter) CopyIn(ctx context.Context, id, path string, r io.Reader) error {
	return a.p.CopyIn(ctx, id, path, r)
}

func (a spiSandboxAdapter) CopyOut(ctx context.Context, id, path string, w io.Writer) error {
	return a.p.CopyOut(ctx, id, path, w)
}

func (a spiSandboxAdapter) ReadFile(ctx context.Context, id, path string, max int) ([]byte, bool, error) {
	return a.p.ReadFile(ctx, id, path, max)
}

func (a spiSandboxAdapter) Stop(ctx context.Context, id string) error {
	err := a.p.Stop(ctx, id)
	switch {
	case errors.Is(err, spisandbox.ErrWorkspaceTooLarge):
		return sandbox.ErrWorkspaceTooLarge
	case errors.Is(err, spisandbox.ErrStopConflict):
		return sandbox.ErrStopConflict
	default:
		return err
	}
}

func (a spiSandboxAdapter) Destroy(ctx context.Context, id string) error {
	return a.p.Destroy(ctx, id)
}

// --- Model & Speech adapters ---

type spiModelProviderAdapter struct {
	p spimodel.Provider
}

func adaptSPIModelProvider(p spimodel.Provider) model.Provider {
	if p == nil {
		return nil
	}
	return spiModelProviderAdapter{p: p}
}

func (a spiModelProviderAdapter) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	msgs := make([]spimodel.Message, len(req.Messages))
	for i, m := range req.Messages {
		tcs := make([]*spimodel.ToolCall, len(m.ToolCalls))
		for j, tc := range m.ToolCalls {
			if tc != nil {
				tcs[j] = &spimodel.ToolCall{
					CallID:        tc.CallId,
					Capability:    tc.Capability,
					ArgumentsJSON: tc.ArgumentsJson,
				}
			}
		}
		msgs[i] = spimodel.Message{
			Role:       spimodel.Role(m.Role),
			Content:    m.Content,
			ToolCalls:  tcs,
			ToolCallID: m.ToolCallID,
		}
	}
	tools := make([]spimodel.ToolSpec, len(req.Tools))
	for i, t := range req.Tools {
		tools[i] = spimodel.ToolSpec{Name: t.Name, Description: t.Description, InputSchema: t.InputSchema}
	}
	var cb func(spimodel.Delta)
	if onDelta != nil {
		cb = func(d spimodel.Delta) {
			onDelta(model.Delta{Text: d.Text, Reasoning: d.Reasoning})
		}
	}
	resp, err := a.p.Generate(ctx, &spimodel.Request{
		Model:          req.Model,
		System:         req.System,
		Messages:       msgs,
		Tools:          tools,
		MaxTokens:      req.MaxTokens,
		TopLogprobs:    req.TopLogprobs,
		Temperature:    req.Temperature,
		TopP:           req.TopP,
		Stop:           req.Stop,
		ToolChoice:     req.ToolChoice,
		ResponseFormat: req.ResponseFormat,
		Seed:           req.Seed,
	}, cb)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, nil
	}
	outTCs := make([]*model.ToolCall, len(resp.ToolCalls))
	for i, tc := range resp.ToolCalls {
		if tc != nil {
			outTCs[i] = &model.ToolCall{
				CallId:        tc.CallID,
				Capability:    tc.Capability,
				ArgumentsJson: tc.ArgumentsJSON,
			}
		}
	}
	return &model.Response{
		Content:      resp.Content,
		ToolCalls:    outTCs,
		Usage:        resp.Usage,
		Model:        resp.Model,
		Logprobs:     resp.Logprobs,
		Reasoning:    resp.Reasoning,
		FinishReason: resp.FinishReason,
	}, nil
}

type spiSpeechProviderAdapter struct {
	s spispeech.Provider
}

func adaptSPISpeechProvider(s spispeech.Provider) modelgw.SpeechProvider {
	if s == nil {
		return nil
	}
	return spiSpeechProviderAdapter{s: s}
}

func (a spiSpeechProviderAdapter) Recognize(ctx context.Context, audio []byte) (string, time.Duration, error) {
	return a.s.Transcribe(ctx, audio, "audio/wav", "")
}

func (a spiSpeechProviderAdapter) Synthesize(ctx context.Context, text string) ([]byte, int, error) {
	return a.s.Synthesize(ctx, text, "", "pcm16le")
}

func adaptSPIUsageReporter(r spimodel.UsageReporter) func(context.Context, usage.Entry) error {
	if r == nil {
		return nil
	}
	return func(ctx context.Context, e usage.Entry) error {
		return r.ReportUsage(ctx, spimodel.UsageRecord{
			ID:                e.ID,
			IdempotencyKey:    e.DedupKey(),
			Tenant:            spi.TenantContext{BusinessLine: e.BusinessLine, EndUser: e.EndUser},
			Kind:              string(e.Kind),
			Model:             e.Model,
			TargetID:          e.TargetID,
			InputTokens:       e.InputTokens,
			CachedInputTokens: e.CachedInputTokens,
			OutputTokens:      e.OutputTokens,
			SandboxMillis:     e.SandboxMillis,
			At:                e.At,
		})
	}
}

func adaptSPIQuotaChecker(q spimodel.QuotaChecker) func(context.Context, string, string) error {
	if q == nil {
		return nil
	}
	return func(ctx context.Context, businessLine, endUser string) error {
		err := q.CheckQuota(ctx, spi.TenantContext{
			BusinessLine: businessLine,
			EndUser:      endUser,
		})
		if errors.Is(err, spimodel.ErrQuotaExceeded) {
			return usage.ErrExceeded
		}
		return err
	}
}

// --- Notify Pusher & DeviceWaker adapters ---

type spiPusherAdapter struct {
	p spinotify.Pusher
}

func adaptSPINotifyPusher(p spinotify.Pusher) notify.Pusher {
	if p == nil {
		return nil
	}
	return spiPusherAdapter{p: p}
}

func (a spiPusherAdapter) Push(ctx context.Context, d *notify.Device, m notify.Message) error {
	var dev spinotify.Device
	if d != nil {
		dev = spinotify.Device{
			Tenant:   spi.TenantContext{BusinessLine: d.BusinessLine, EndUser: d.EndUser},
			DeviceID: d.DeviceID,
			Platform: d.Platform,
			Token:    d.Token,
		}
	}
	err := a.p.Push(ctx, dev, spinotify.Message{
		Kind:      string(m.Kind),
		SessionID: m.SessionID,
		ExecID:    m.ExecID,
		CallID:    m.CallID,
		Failed:    m.Failed,
	})
	if errors.Is(err, spinotify.ErrInvalidToken) {
		return notify.ErrInvalidToken
	}
	return err
}

type spiWakerAdapter struct {
	w      spinotify.DeviceWaker
	logger *slog.Logger
}

func adaptSPINotifyWaker(w spinotify.DeviceWaker, logger *slog.Logger) node.Waker {
	if w == nil {
		return nil
	}
	return spiWakerAdapter{w: w, logger: logger}
}

func (a spiWakerAdapter) Wake(ctx context.Context, info *node.Info) {
	if info == nil {
		return
	}
	if err := a.w.Wake(ctx, spi.TenantContext{BusinessLine: info.Scope.BusinessLine, EndUser: info.Scope.EndUser}, info.NodeID, ""); err != nil && a.logger != nil {
		a.logger.Warn("device wake failed", "err_code", tracing.ErrorCode(err))
	}
}
