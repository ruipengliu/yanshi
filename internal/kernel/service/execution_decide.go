package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

const ExecutionModelAudience = "model-gateway"

type DecideOptions struct {
	TokenDomain   string
	TokenAudience string
	AllowedModels []string
	Capabilities  []*v2.CapabilitySummary
	OptionalMeta  map[string]string
	// 仅供内核在签发步令牌前裁决披露。此时摘要仍待来源及日志水位核验。
	CheckDisclosure func(*v2.DecideRequest) error
}

// BuildDecideRequest 从给定投影取固定上界，只向该执行提供自己的精确恢复状态。
// 启用跨分片来源撤回检查时，带来源的摘要须在 Session 事务外读取。
func (s *Service) BuildDecideRequest(ctx context.Context, st *session.State, execID string, options ...DecideOptions) (*v2.DecideRequest, error) {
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

	// 首次初始化预算可能写入用户库，不能用已失效的投影创建预算。
	if exec.CallBudget != nil && exec.CallBudget.Limit != nil {
		if err := s.checkLiveHead(ctx, st); err != nil {
			return nil, err
		}
	}
	if err := s.ensureCallBudget(ctx, st, exec); err != nil {
		return nil, err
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
	req := &v2.DecideRequest{
		SessionId: st.SessionID, ExecId: execID, BizVersion: exec.BizVersion, ExecEpoch: exec.ExecEpoch,
		StateRev: exec.StateRev, ExactSnapshot: slices.Clone(exec.ExactSnapshot), ExactSnapshotArtifactRef: exec.ExactSnapshotRef,
		BizStateVersion: exec.BizStateVersion, FactsThrough: st.Seq, ConsumedSeq: exec.ConsumedSeq,
		AllowedModels: slices.Clone(opts.AllowedModels), OptionalMeta: maps.Clone(opts.OptionalMeta),
	}
	for _, cap := range opts.Capabilities {
		req.Capabilities = append(req.Capabilities, proto.CloneOf(cap))
	}
	facts, err := executionFactsFromState(ctx, s.Store.Log, st, st.SessionID, req.ConsumedSeq, req.FactsThrough)
	if err != nil {
		return nil, err
	}
	req.NewFacts, req.SupersededFacts = filterSupersededFacts(st, facts)
	req.ActiveDataLabels, err = activeFactLabels(st, req.NewFacts)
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
	// 含策略钩子、工件读取在内的准备工作可能阻塞。外发前必须使用最新的
	// 会话、用户及摘要视图，任何新事实都要求调用者重建整份请求。
	req.ValidSummaries, err = s.decisionSummaries(ctx, st)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	businessLine := st.Created.GetBusinessLine()
	domain := opts.TokenDomain
	if domain == "" {
		domain = businessLine
	}
	// 启用步令牌后，允许模型调用的请求缺少本域密钥须签发失败。其余请求仅在本域能签发时附带令牌。
	if s.KernelKeys != nil && ((len(opts.AllowedModels) > 0 && s.KernelKeys.HasStepKeys()) ||
		(len(opts.AllowedModels) == 0 && s.KernelKeys.CanSignStepToken(domain))) {
		if s.Store.Clock == nil || s.Store.IDs == nil {
			return nil, ErrExecutionConfiguration
		}
		jti, err := s.Store.IDs.ForSession("step", st.SessionID)
		if err != nil {
			return nil, err
		}
		audience := opts.TokenAudience
		if audience == "" {
			audience = ExecutionModelAudience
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
	binding = auth.StepTokenBinding{Audience: ExecutionModelAudience, SessionID: claim.SessionID, BusinessLine: claim.BusinessLine,
		EndUser: claim.EndUser, ExecID: claim.ExecID, ExecEpoch: claim.ExecEpoch}
	life, err = s.KernelKeys.VerifyStepToken(token, claim.BusinessLine, binding)
	if err != nil {
		return binding, life, err
	}
	return binding, life, nil
}

// AuthorizeExecutionModel 核对步令牌、执行代次和当前外发权限。只在验签成功后读取存储。
func (s *Service) AuthorizeExecutionModel(ctx context.Context, token string) (*session.State, auth.StepTokenBinding, auth.KernelTokenLifetime, error) {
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
	// 风控和来源核验可能阻塞。返回前须重新核对日志头、两层删除屏障和令牌时限。
	req := st.ExternalDisclosure(binding.BusinessLine + "/" + ExecutionModelAudience)
	req.ExactSnapshotArtifactRef = exec.ExactSnapshotRef
	if err := s.authorizeHistory(ctx, st, req); err != nil {
		return nil, binding, life, err
	}
	if !s.Store.Clock.Now().Before(life.ExpiresAt) {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	return st, binding, life, nil
}

// CheckSnapshotSource 在构建和披露决策视图时核验快照归属、封读状态与来源撤回屏障。
func (s *Service) CheckSnapshotSource(ctx context.Context, sid, bl, eu, ref string) error {
	if ref == "" {
		return nil
	}
	if err := s.checkSnapshotArtifact(ctx, sid, ref); err != nil {
		if errors.Is(err, artifact.ErrNotFound) {
			return ErrSourceErased
		}
		return err
	}
	id, _ := artifact.ParseURI(ref)
	err := summary.CheckSources(ctx, s.RevocationChecker, bl, eu,
		[]summary.SourceVersion{{Kind: "artifact", ID: id}})
	if errors.Is(err, summary.ErrRevoked) {
		return ErrSourceErased
	}
	return err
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
