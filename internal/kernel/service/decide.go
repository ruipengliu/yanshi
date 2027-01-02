package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const ExecutionStepAudience = "execution-step"

type DecideOptions struct {
	TokenDomain   string
	TokenAudience string
	Capabilities  []*v1.CapabilitySummary
	OptionalMeta  map[string]string
	// 仅供内核在签发步令牌前裁决披露。
	CheckDisclosure func(*v1.DecideRequest) error
}

// BuildDecideRequest 从给定投影取固定上界，只向该执行提供自己的精确恢复状态。
// 启用跨分片来源撤回检查时，带来源的摘要须在 Session 事务外读取。
func (s *Service) BuildDecideRequest(ctx context.Context, st *session.State, execID string, options ...DecideOptions) (*v1.DecideRequest, error) {
	if s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	if st == nil || st.Created == nil {
		return nil, ErrNotFound
	}
	exec := st.Executions.Get(execID)
	if st.Closed != nil || exec == nil || !exec.Active || exec.ConsumedSeq > st.Seq || !executionSourceRunOpen(st, exec) {
		return nil, ErrConflict
	}
	if exec.Status == session.ExecutionWaiting {
		if s.Store.Clock == nil {
			return nil, ErrExecutionConfiguration
		}
		if ready, _ := exec.ReadyToResume(st, s.Store.Clock.Now()); !ready {
			return nil, ErrConflict
		}
	}

	if err := s.CheckSnapshotSource(ctx, st.SessionID, st.Created.GetBusinessLine(), st.Created.GetEndUser(), exec.ExactSnapshotRef); err != nil {
		return nil, err
	}
	var opts DecideOptions
	if len(options) > 1 {
		return nil, ErrInvalid
	}
	if len(options) == 1 {
		opts = options[0]
	}
	req := &v1.DecideRequest{
		SessionId: st.SessionID, ExecId: execID, BizVersion: exec.BizVersion, ExecEpoch: exec.ExecEpoch,
		StateRev: exec.StateRev, ExactSnapshot: slices.Clone(exec.ExactSnapshot), ExactSnapshotArtifactRef: exec.ExactSnapshotRef,
		BizStateVersion: exec.BizStateVersion, FactsThrough: st.Seq, ConsumedSeq: exec.ConsumedSeq,
		OptionalMeta: maps.Clone(opts.OptionalMeta),
	}
	for _, cap := range opts.Capabilities {
		req.Capabilities = append(req.Capabilities, proto.CloneOf(cap))
	}
	facts, err := executionFactsFromState(ctx, s.Store.History(), st, st.SessionID, req.ConsumedSeq, req.FactsThrough)
	if err != nil {
		return nil, err
	}
	req.NewFacts, req.SupersededFacts = core.FilterSupersededFacts(st, facts)
	req.ActiveDataLabels, err = core.ActiveFactLabels(st, req.NewFacts)
	if err != nil {
		return nil, err
	}
	req.EffectResults, err = s.populateEffectResultViews(ctx, st, req.NewFacts)
	if err != nil {
		return nil, err
	}
	if opts.CheckDisclosure != nil {
		if err := opts.CheckDisclosure(req); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.checkLiveHead(ctx, st); err != nil {
		return nil, err
	}
	businessLine := st.Created.GetBusinessLine()
	domain := opts.TokenDomain
	if domain == "" {
		domain = businessLine
	}
	// 本域具备步令牌签名密钥时附带短期步令牌，供外部 Decider 读取溢出快照工件。
	if s.KernelKeys != nil && s.KernelKeys.CanSignStepToken(domain) {
		if s.Store.Clock == nil || s.Store.IDs == nil {
			return nil, ErrExecutionConfiguration
		}
		jti, err := s.Store.IDs.ForSession("step", st.SessionID)
		if err != nil {
			return nil, err
		}
		audience := opts.TokenAudience
		if audience == "" {
			audience = ExecutionStepAudience
		}
		now := s.Store.Clock.Now()
		req.StepToken, err = s.KernelKeys.SignStepToken(domain, auth.StepTokenBinding{
			Audience: audience, SessionID: st.SessionID, BusinessLine: businessLine, EndUser: st.Created.GetEndUser(),
			ExecID: execID, ExecEpoch: exec.ExecEpoch,
		}, auth.KernelTokenLifetime{JTI: jti, IssuedAt: now, ExpiresAt: now.Add(time.Minute)})
		if err != nil {
			return nil, err
		}
	}
	return req, nil
}

// VerifyStepToken 仅做无数据库开销的 Ed25519 步令牌验签与有效期校验，供网关入口在读库前做身份识别与限流。
func (s *Service) VerifyStepToken(token string) (auth.StepTokenBinding, auth.KernelTokenLifetime, error) {
	var binding auth.StepTokenBinding
	var life auth.KernelTokenLifetime
	if s == nil || s.Store == nil || s.Store.Clock == nil {
		return binding, life, ErrExecutionConfiguration
	}
	if s.KernelKeys == nil {
		return binding, life, auth.ErrInvalidKernelToken
	}
	parts := strings.SplitN(token, ".", 4)
	if len(parts) != 3 {
		return binding, life, auth.ErrInvalidKernelToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return binding, life, auth.ErrInvalidKernelToken
	}
	// 仅定位验签与随后核对的绑定。VerifyStepToken 严格验证声明、受众、域和有效期。
	var claim struct {
		SessionID    string `json:"session_id"`
		BusinessLine string `json:"business_line"`
		EndUser      string `json:"end_user"`
		ExecID       string `json:"exec_id"`
		ExecEpoch    uint64 `json:"exec_epoch"`
	}
	if json.Unmarshal(raw, &claim) != nil || claim.ExecEpoch == 0 {
		return binding, life, auth.ErrInvalidKernelToken
	}
	binding = auth.StepTokenBinding{Audience: ExecutionStepAudience, SessionID: claim.SessionID, BusinessLine: claim.BusinessLine,
		EndUser: claim.EndUser, ExecID: claim.ExecID, ExecEpoch: claim.ExecEpoch}
	life, err = s.KernelKeys.VerifyStepToken(token, claim.BusinessLine, binding)
	if err != nil {
		return binding, life, err
	}
	return binding, life, nil
}

// AuthorizeExecutionStep 核对步令牌、执行代次和当前外发权限，供外部 Decider 读取溢出快照工件。
func (s *Service) AuthorizeExecutionStep(ctx context.Context, token string) (*session.State, auth.StepTokenBinding, auth.KernelTokenLifetime, error) {
	binding, life, err := s.VerifyStepToken(token)
	if err != nil {
		return nil, binding, life, err
	}
	st, err := s.Load(ctx, binding.SessionID)
	if err != nil {
		return nil, binding, life, err
	}
	exec := st.Executions.Get(binding.ExecID)
	if st.Closed != nil || exec == nil || !exec.Active || exec.ExecEpoch != binding.ExecEpoch ||
		!executionSourceRunOpen(st, exec) ||
		st.Created.GetBusinessLine() != binding.BusinessLine || st.Created.GetEndUser() != binding.EndUser {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	if ready, _ := exec.ReadyToResume(st, s.Store.Clock.Now()); !ready {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	req := st.ExternalDisclosure(binding.BusinessLine + "/" + ExecutionStepAudience)
	req.ExactSnapshotArtifactRef = exec.ExactSnapshotRef
	if err := s.authorizeHistory(ctx, st, req); err != nil {
		return nil, binding, life, err
	}
	if !s.Store.Clock.Now().Before(life.ExpiresAt) {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	return st, binding, life, nil
}

// CheckSnapshotSource 在构建和披露决策视图时核验快照归属与封读状态。
func (s *Service) CheckSnapshotSource(ctx context.Context, sid, _, _, ref string) error {
	if ref == "" {
		return nil
	}
	if err := s.checkSnapshotArtifact(ctx, sid, ref); err != nil {
		if errors.Is(err, artifact.ErrNotFound) {
			return ErrSourceErased
		}
		return err
	}
	return nil
}

func (s *Service) checkSnapshotArtifact(ctx context.Context, sid, ref string) error {
	if store, ok := s.Artifacts.(interface {
		StatSnapshot(context.Context, string, string) (*artifact.Meta, error)
	}); ok {
		id, valid := artifact.ParseURI(ref)
		if !valid {
			return ErrInvalid
		}
		meta, err := store.StatSnapshot(ctx, sid, id)
		if err != nil {
			return err
		}
		if meta == nil || meta.ID != id || meta.SessionID != sid || meta.Blocked() {
			return ErrInvalid
		}
		return nil
	}
	return s.checkExecutionArtifact(ctx, sid, ref)
}

func (s *Service) checkExecutionArtifact(ctx context.Context, sid, ref string) error {
	_, err := s.executionArtifact(ctx, sid, ref)
	return err
}

func checkExecutionArtifactInTx(ctx context.Context, view storage.SessionView, ref string) error {
	_, err := executionArtifactInTx(ctx, view, ref)
	return err
}

func executionArtifactInTx(ctx context.Context, view storage.SessionView, ref string) (*artifact.Meta, error) {
	id, ok := artifact.ParseURI(ref)
	if !ok {
		return nil, fmt.Errorf("%w: expected a managed session artifact", ErrInvalid)
	}
	meta, err := view.GetArtifactMeta(ctx, id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, errors.Join(artifact.ErrNotFound, err)
		}
		return nil, err
	}
	if meta == nil || meta.ID != id || meta.SessionID != view.Scope().SessionID || meta.Blocked() || artifact.IsReservedMediaType(meta.MimeType) {
		return nil, artifact.ErrNotFound
	}
	return meta, nil
}

func checkSnapshotArtifactInTx(ctx context.Context, view storage.SessionView, ref string) error {
	id, ok := artifact.ParseURI(ref)
	if !ok {
		return ErrInvalid
	}
	meta, err := view.GetArtifactMeta(ctx, id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return errors.Join(artifact.ErrNotFound, err)
		}
		return err
	}
	return artifact.ValidateSnapshotMeta(view.Scope().SessionID, id, meta)
}

func (s *Service) executionArtifact(ctx context.Context, sid, ref string) (*artifact.Meta, error) {
	id, ok := artifact.ParseURI(ref)
	if !ok || s.Artifacts == nil {
		return nil, fmt.Errorf("%w: expected a managed session artifact", ErrInvalid)
	}
	meta, err := s.Artifacts.Stat(ctx, sid, id)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.ID != id || meta.SessionID != sid || meta.Blocked() {
		return nil, ErrInvalid
	}
	return meta, nil
}

// cachedFacts 只复用同一会话的完整连续区间，局部缓存缺页时重新读取权威日志。
func cachedFacts(st *session.State, sid string, after, through uint64) ([]*v1.Event, bool) {
	if st == nil || st.SessionID != sid {
		return nil, false
	}
	rows, ok := st.CachedEventsRange(after, through)
	if !ok || uint64(len(rows)) != through-after {
		return nil, false
	}
	return rows, eventlog.Contiguous(rows, sid, after)
}

func executionFactsFromState(ctx context.Context, log eventlog.Log, st *session.State, sid string, after, through uint64) ([]*v1.Event, error) {
	if cached, ok := cachedFacts(st, sid, after, through); ok {
		if len(cached) == 0 {
			return nil, nil
		}
		facts := make([]*v1.Event, len(cached))
		for i, e := range cached {
			facts[i] = core.ProjectFact(e)
		}
		return facts, nil
	}
	return executionFacts(ctx, log, sid, after, through)
}

func executionFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64) ([]*v1.Event, error) {
	var facts []*v1.Event
	err := walkFacts(ctx, log, sid, after, through, func(page []*v1.Event) {
		facts = slices.Grow(facts, len(page))
		for _, e := range page {
			facts = append(facts, core.ProjectFact(e))
		}
	})
	if err != nil {
		return nil, err
	}
	return facts, nil
}

// walkFacts 按固定水位分页读取并核对完整性。所有页面通过后才能发布结果。
func walkFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64, visit func([]*v1.Event)) error {
	for after < through {
		page, err := eventlog.ReadPage(ctx, log, sid, after, int(min(through-after, 512)))
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return session.ErrGone
		}
		after += uint64(len(page))
		visit(page)
	}
	return nil
}

func checkCommitBarrier(st *session.State, exec *session.Execution, p *v1.Proposal, readPage func(after uint64, limit int) ([]*v1.Event, error)) (*v1.SubmitProposalResponse, error) {
	need := core.NeedsBarrierFacts(st, p)
	if !need.AllFacts && !need.ControlFacts {
		return nil, nil
	}
	after, through := p.GetConsumedSeq(), st.Seq
	if cached, ok := cachedFacts(st, st.SessionID, after, through); ok {
		facts := make([]*v1.Event, len(cached))
		for i, e := range cached {
			facts[i] = core.ProjectFact(e)
		}
		if conflict := core.EvaluateBarrier(st, exec, p, facts); conflict != nil {
			return conflict, ErrConflict
		}
		return nil, nil
	}
	var facts []*v1.Event
	for after < through {
		page, err := readPage(after, int(min(through-after, 512)))
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, session.ErrGone
		}
		after += uint64(len(page))
		for _, e := range page {
			facts = append(facts, core.ProjectFact(e))
		}
	}
	if conflict := core.EvaluateBarrier(st, exec, p, facts); conflict != nil {
		return conflict, ErrConflict
	}
	return nil, nil
}

const (
	// EffectResultMediaType 标识经受控 Session Artifact 保存的效果结果体（v1.EffectResultBody 的 protojson）。
	EffectResultMediaType = "application/vnd.yanshi.effect-result+json"
	// MaxInlineEffectResultBytes 是 DecideRequest.effect_results 单条内联结果的体积上限。
	MaxInlineEffectResultBytes = 32 << 10
	// MaxTotalInlineEffectResultBytes 是单次 DecideRequest 内联效果结果的总体积上限。
	MaxTotalInlineEffectResultBytes = 128 << 10
)

// StoreEffectResultArtifact 将能力、端侧节点或子执行的完整结果体写入 Session 作用域的不可变工件，
// 绝不将结果正文内联进不可变事件日志；写入前后复查删除墓碑。
func (s *Service) StoreEffectResultArtifact(ctx context.Context, sid, effectID string, deliveryNo int64, body *v1.EffectResultBody) (ref, sha256Hex, mediaType string, err error) {
	if s == nil {
		return "", "", "", ErrExecutionConfiguration
	}
	artSvc, hasManagedDeletions := s.Artifacts.(*artifact.Service)
	sameDeletions := hasManagedDeletions && s.Deletions != nil && artSvc.Deletions == s.Deletions
	if !sameDeletions || body == nil {
		if err := s.checkExecutionDeletion(ctx, sid); err != nil {
			return "", "", "", err
		}
	}
	if s.Artifacts == nil || body == nil {
		return "", "", "", nil
	}
	raw, err := protojson.Marshal(body)
	if err != nil {
		return "", "", "", err
	}
	if deliveryNo <= 0 {
		deliveryNo = 1
	}
	// protojson 在不同进程中可插入不同空白，重放前先消除这一差异。
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return "", "", "", err
	}
	meta, err := s.Artifacts.PutImmutable(ctx, sid, fmt.Sprintf("effect-%s-%d.json", effectID, deliveryNo), EffectResultMediaType, compact.Bytes())
	if err != nil {
		if sameDeletions && errors.Is(err, artifact.ErrNotFound) {
			if delErr := s.checkExecutionDeletion(context.WithoutCancel(ctx), sid); delErr != nil {
				return "", "", "", delErr
			}
		}
		return "", "", "", err
	}
	if !sameDeletions {
		post := context.WithoutCancel(ctx)
		if delErr := s.checkExecutionDeletion(post, sid); delErr != nil {
			if errors.Is(delErr, session.ErrGone) {
				_ = s.Artifacts.DeleteSession(post, sid)
			}
			return "", "", "", delErr
		}
	}
	return artifact.URI(meta.ID), meta.SHA256, EffectResultMediaType, nil
}

func (s *Service) populateEffectResultViews(ctx context.Context, st *session.State, facts []*v1.Event) ([]*v1.EffectResultView, error) {
	if s == nil || st == nil || st.Created == nil || len(facts) == 0 {
		return nil, nil
	}
	var views []*v1.EffectResultView
	var usedBytes int64
	for _, fact := range facts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ev := fact.GetEffectEvidenceRecorded()
		if ev == nil || ev.GetEvidenceRef() == "" || ev.GetEvidenceMediaType() != EffectResultMediaType {
			continue
		}
		// 证据撤回、缺失或无效时保留引用，存储和核验故障交由调用方处理。
		view := &v1.EffectResultView{
			InlineOmitted:     true,
			EffectId:          ev.GetEffectId(),
			EvidenceRef:       ev.GetEvidenceRef(),
			EvidenceSha256:    ev.GetEvidenceSha256(),
			EvidenceMediaType: ev.GetEvidenceMediaType(),
		}
		views = append(views, view)
		id, ok := artifact.ParseURI(view.EvidenceRef)
		if !ok || s.Artifacts == nil {
			continue
		}
		limit := min(int64(MaxInlineEffectResultBytes), int64(MaxTotalInlineEffectResultBytes)-usedBytes)
		var rc io.ReadCloser
		if opener, ok := s.Artifacts.(interface {
			OpenMax(context.Context, string, string, int64, string) (*artifact.Meta, io.ReadCloser, error)
		}); ok {
			meta, bodyRC, err := opener.OpenMax(ctx, st.SessionID, id, limit, view.EvidenceSha256)
			if err != nil {
				if errors.Is(err, artifact.ErrNotFound) || errors.Is(err, ErrInvalid) {
					continue
				}
				return nil, err
			}
			if bodyRC == nil || meta == nil || meta.ID != id || meta.SessionID != st.SessionID || meta.Blocked() {
				if bodyRC != nil {
					_ = bodyRC.Close()
				}
				continue
			}
			rc = bodyRC
		} else {
			meta, err := s.executionArtifact(ctx, st.SessionID, view.EvidenceRef)
			if err != nil {
				if errors.Is(err, artifact.ErrNotFound) || errors.Is(err, ErrInvalid) {
					continue
				}
				return nil, err
			}
			if (view.EvidenceSha256 != "" && meta.SHA256 != view.EvidenceSha256) ||
				meta.Size > MaxInlineEffectResultBytes ||
				usedBytes+meta.Size > MaxTotalInlineEffectResultBytes {
				continue
			}
			var openErr error
			_, rc, openErr = s.Artifacts.Open(ctx, st.SessionID, id)
			if openErr != nil {
				if errors.Is(openErr, artifact.ErrNotFound) {
					continue
				}
				return nil, openErr
			}
		}
		raw, readErr := io.ReadAll(io.LimitReader(rc, MaxInlineEffectResultBytes+1))
		_ = rc.Close()
		if readErr != nil {
			return nil, readErr
		}
		if int64(len(raw)) > MaxInlineEffectResultBytes || usedBytes+int64(len(raw)) > MaxTotalInlineEffectResultBytes {
			continue
		}
		sum := sha256.Sum256(raw)
		if view.EvidenceSha256 != "" && hex.EncodeToString(sum[:]) != view.EvidenceSha256 {
			continue
		}
		body := &v1.EffectResultBody{}
		if protojson.Unmarshal(raw, body) != nil {
			continue
		}
		usedBytes += int64(len(raw))
		view.InlineBody = body
		view.InlineOmitted = false
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return views, nil
}
