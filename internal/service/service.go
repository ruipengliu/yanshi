// Package service 是 Session 的对外操作：创建、输入、中断、查询。
// HTTP API 与模拟测试客户端都经由这里写日志，二者走同一条代码路径。
package service

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/capability/capname"
	"yanshi/internal/consent"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/inputindex"
	"yanshi/internal/interaction"
	"yanshi/internal/interactionwire"
	"yanshi/internal/lifecycle"
	"yanshi/internal/memory"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/presence"
	"yanshi/internal/revocation"
	"yanshi/internal/session"
	"yanshi/internal/shard"
	"yanshi/internal/summary"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrInvalid      = errors.New("invalid argument")
	ErrSourceErased = errors.New("source erased")
)

// Canceler 撤回已派发到 Node 的调用（由 node.Hub 实现）。
type Canceler interface {
	Cancel(ctx context.Context, endUser, nodeID, callID string) error
}

// AgentAccess 决定业务线可以用哪些 AgentDef 创建 Session。
type AgentAccess interface {
	AllowsAgent(businessLine, name string) bool
}

type Service struct {
	InteractionView InteractionView
	Policy          *policy.Evaluator
	// CapabilityScope 由受信目录提供当前已授权的精确能力版本。
	CapabilityScope func(context.Context, *session.State) ([]*v1.CapabilityVersion, error)
	Tracer          *tracing.Tracer
	// Store 须配置 Waking：输入、审批与回答在写日志的同一事务中唤醒 Session（CommitAndWake）。
	Store                *session.Store
	Agents               agentview.Selector
	AgentAccess          AgentAccess
	ProposalReceipts     effect.ProposalReceipts
	Effects              effect.Effects
	InputAcceptances     inputindex.Store
	Interactions         interaction.Store
	DisableInputBackfill bool
	Summaries            summary.Store
	Revocations          revocation.Store
	RevocationChecker    summary.RevocationChecker
	Budgets              usage.BudgetStore
	KernelKeys           *auth.KernelKeyring
	// 执行写入依赖同分片事务。安全裁决与能力解析由 L0 装配。
	ExecutionTransaction ExecutionTransaction
	EffectApproval       effect.Approval
	ResolveEffect        EffectPolicyResolver
	// ApprovalFields 由受信适配器按协议核对投影，补充必须公开的参数。
	ApprovalFields map[string]func(*v1.EffectIntent) ([]string, error)
	// SelectCreationVersion 由装配层选择新建 Session 的业务版本。
	SelectCreationVersion func(businessLine, endUser string) string
	// SessionKeySecret 为空时禁用带键的创建，避免调用方误以为可以安全重试。
	SessionKeySecret []byte
	// Nodes 为 nil 时中断不撤回设备调用。
	Nodes Canceler

	// 生命周期（ADR-0015）：Index 与 Deletions 为 nil 时不维护索引、
	// 不支持删除；Janitor 是清理队列，关闭与删除后入队由 Janitor 回收资源。
	Index lifecycle.Index
	// EndUserData 返回与 Janitor 复扫共用的清理登记。
	EndUserData      func() []lifecycle.EndUserHolder
	Deletions        lifecycle.Deletions
	Janitor          workqueue.Queue
	CallPresence     presence.Store
	RecoverCallTools func(context.Context, *session.State, string) (bool, error)
	// Quotas 非空时，配额用尽的业务线或 EndUser 不能开始新 Run（ADR-0019）。
	Quotas *usage.Quotas
	// Tiers 与配额共用缓存，注销的固定清理路径不依赖传输层传入 remover。
	Tiers usage.TierStore
	// Consents 负责 EndUser 的单独同意与注销时的清除。
	Consents consent.Store
	// ConsentEnabled 为登记和权威读提供装配层注册的业务线约束。
	ConsentEnabled func(string, consent.Kind) bool
	// HealthEnabled 供兼容装配注册约束，同意入口统一调用 ConsentEnabled。
	HealthEnabled func(businessLine string) bool
	SourceWrite   memory.SourceWriteVerifier
	// Admission 非空时，交互工作积压过高的业务线暂不接受新 Run（ErrOverloaded）。
	Admission Admission
	// RecentDevice 非空时，没有注明来源设备的输入注明 EndUser 最近在前台使用的设备（设备歧义消解，
	// ADR-0030）；返回空串表示不知道。经 Connection 提交的输入由网关注明来源设备。
	RecentDevice func(ctx context.Context, businessLine, endUser string) string
	// Moderator 非空时，输入（新 Run 与插话）在写日志之前检查，违规的不写入（ADR-0021）。
	Moderator moderation.Moderator
	// Artifacts 非空时，输入中的 Media 须引用本 Session 的工件，其类型、大小与名称取自工件的元数据。
	Artifacts ArtifactStat
}

// ArtifactStat 查询工件元数据（artifact.Service）；带上所属 Session，分片后按 Session 选库（ADR-0051）。
type ArtifactStat interface {
	Stat(ctx context.Context, sessionID, id string) (*artifact.Meta, error)
}

// ErrConflict 表示请求与 Session 当前状态冲突（如审批已决定）。
var ErrConflict = errors.New("conflict")

type CreateRequest struct {
	TimeZone string
	// DeleteAt 限制原文副本的寿命；零值不设置绝对期限。
	DeleteAt     time.Time
	BusinessLine string
	EndUser      string
	// Agent 是 AgentDef 名称；AgentVersion 为空时取默认版本。
	Agent        string
	AgentVersion string
	// IdempotencyKey 在业务线与 EndUser 内标识一次创建，与 SessionID 互斥。
	IdempotencyKey string
	// HiddenFromList 为 true 时，该 Session 不出现在默认 GET /v1/sessions 列表中；直达 ID 与服务恢复分页仍可见。
	HiddenFromList bool
	// SessionID 只供内部调用指定（委托派生与测试）；HTTP / Connection 不接受指定 ID。
	// 必须带版本并匹配真实 EndUser 的槽位（ADR-0051）。Parent 记录委托来处。
	SessionID string
	Parent    *v1.ParentRef
	Envelope  *v1.EventEnvelope
}

var createKeyFormat = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func (s *Service) Create(ctx context.Context, req CreateRequest) (string, error) {
	id, _, err := s.CreateWithReplay(ctx, req)
	return id, err
}

// CreateWithReplay 另外返回本次是否重放已有的 Session，供 HTTP 区分 201 与 200。
func (s *Service) CreateWithReplay(ctx context.Context, req CreateRequest) (sessionID string, replay bool, err error) {
	keyed := req.IdempotencyKey != ""
	if req.BusinessLine == "" || req.EndUser == "" {
		return "", false, fmt.Errorf("%w: business_line and end_user are required", ErrInvalid)
	}
	if req.Envelope != nil {
		req.Envelope = proto.CloneOf(req.Envelope)
		if (req.Envelope.GetBusinessLine() != "" && req.Envelope.GetBusinessLine() != req.BusinessLine) ||
			(req.Envelope.GetEndUser() != "" && req.Envelope.GetEndUser() != req.EndUser) {
			return "", false, policy.ErrDenied
		}
		labels, err := policy.NormalizeLabels(req.Envelope.GetDataLabels())
		if err != nil {
			return "", false, err
		}
		req.Envelope.BusinessLine, req.Envelope.EndUser, req.Envelope.DataLabels = req.BusinessLine, req.EndUser, labels
		if retention := req.Envelope.GetRetention(); retention != nil {
			if retention.CheckValid() != nil {
				return "", false, policy.ErrDenied
			}
			if at := retention.AsTime(); req.DeleteAt.IsZero() || at.Before(req.DeleteAt) {
				req.DeleteAt = at
			}
		}
	}
	if !req.DeleteAt.IsZero() && ((!keyed && !req.DeleteAt.After(s.Store.Clock.Now())) || timestamppb.New(req.DeleteAt).CheckValid() != nil) {
		return "", false, fmt.Errorf("%w: delete_at must be a future timestamp", ErrInvalid)
	}
	if req.TimeZone != "" {
		if _, err := time.LoadLocation(req.TimeZone); err != nil || req.TimeZone == "Local" {
			return "", false, fmt.Errorf("%w: invalid IANA time_zone", ErrInvalid)
		}
	}
	var deadline *timestamppb.Timestamp
	if !req.DeleteAt.IsZero() {
		deadline = timestamppb.New(req.DeleteAt)
	}
	var def *v1.AgentRef
	var deniedDelegation error
	st := &session.State{SessionID: req.SessionID}
	if keyed {
		if req.SessionID != "" {
			return "", false, fmt.Errorf("%w: session ID and idempotency key are mutually exclusive", ErrInvalid)
		}
		if !createKeyFormat.MatchString(req.IdempotencyKey) {
			return "", false, fmt.Errorf("%w: invalid idempotency_key", ErrInvalid)
		}
		if len(s.SessionKeySecret) == 0 {
			return "", false, fmt.Errorf("%w: idempotency keys are not configured", ErrInvalid)
		}
		st.SessionID, err = ids.KeyedSessionID(s.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
	} else {
		def, err = s.resolveCreateAgent(req)
		if err != nil && req.Parent != nil && req.SessionID != "" && !s.allowsCreateAgent(req) {
			deniedDelegation, err = err, nil
		}
	}
	if err != nil {
		return "", false, err
	}
	if st.SessionID == "" {
		st.SessionID, err = s.Store.IDs.Session(req.EndUser)
		if err != nil {
			return "", false, err
		}
	}
	if slot, err := ids.EndUserSlotOfSession(st.SessionID); err != nil || slot != shard.Hash(req.EndUser) {
		if deniedDelegation != nil {
			return "", false, deniedDelegation
		}
		return "", false, fmt.Errorf("%w: session ID does not match EndUser or has an invalid format", ErrInvalid)
	}
	if deniedDelegation != nil {
		// 重投递可能发生在配置重启之后。只重放同一次委托已经写入日志的 Session。
		existing, err := s.Store.Load(ctx, st.SessionID)
		if err != nil {
			return "", false, err
		}
		if existing.Created == nil && s.Deletions != nil {
			// 子 Session 已被删除并清理：与允许的委托一样报告"已删除"，而不是"定义不存在"。
			if deleted, err := lifecycle.Deleted(ctx, s.Deletions, st.SessionID); err != nil {
				return "", false, err
			} else if deleted {
				return "", false, ErrNotFound
			}
		}
		if _, _, err := replayCreate(req, existing); err != nil ||
			existing.Created.GetAgent().GetName() != req.Agent {
			return "", false, deniedDelegation
		}
	}
	mayHaveWritten := false
	uncertainCommit := false
	ownedExisting := deniedDelegation != nil // 上面已经核对过重投委托的归属。
	// 索引与日志都可能和注销交错；所有返回路径（含指定 ID 的幂等重试）统一复查。
	defer func() {
		checkCtx := ctx
		if keyed && mayHaveWritten {
			// 连接可能在写入之后、回包之前断开；仍须读屏障，断线重试才能取得已写入的 Session。
			checkCtx = context.WithoutCancel(ctx)
		}
		withdraw := func(ctx context.Context, b *lifecycle.EndUserTombstone) error {
			// 首次创建可能在复查前崩溃，重放确认归属后也须把 Session 纳入已发现的注销。
			if !mayHaveWritten && !ownedExisting {
				return nil
			}
			var trackErr error
			requestID := ""
			if b != nil {
				requestID = b.RequestID
				trackErr = s.Deletions.AddEndUserSessions(ctx, b, []string{st.SessionID})
			}
			return errors.Join(trackErr, s.markDeletion(ctx, st.SessionID, req.BusinessLine, "account_deletion", requestID))
		}
		gone, checkErr := lifecycle.RecheckEndUser(checkCtx, s.Deletions, req.BusinessLine, req.EndUser, withdraw)
		if checkErr != nil && !gone && ((!keyed && req.SessionID == "") || st.Created != nil || uncertainCommit) {
			// 无法确认屏障时撤回本次新建；指定 ID 的幂等重试不因一次读取故障删除已有 Session。
			checkErr = errors.Join(checkErr, withdraw(context.WithoutCancel(ctx), nil))
		}
		sessionGone, sessionErr := lifecycle.Recheck(checkCtx, s.Deletions, st.SessionID, func(ctx context.Context) error {
			if !mayHaveWritten {
				return nil
			}
			return s.withdrawCreatedSession(ctx, req.EndUser, st.SessionID)
		})
		gone, checkErr = gone || sessionGone, errors.Join(checkErr, sessionErr)
		if gone {
			sessionID, replay = "", false
			err = errors.Join(ErrNotFound, checkErr)
		} else if checkErr != nil {
			sessionID, replay = "", false
			err = errors.Join(err, checkErr)
		}
	}()
	if deniedDelegation != nil {
		return st.SessionID, true, nil
	}
	if keyed {
		if s.Deletions != nil {
			deleted, err := lifecycle.Deleted(ctx, s.Deletions, st.SessionID)
			if err != nil {
				return "", false, err
			}
			if deleted {
				return "", false, ErrNotFound
			}
		}
		existing, err := s.Store.Load(ctx, st.SessionID)
		if err != nil {
			return "", false, err
		}
		if existing.Created != nil {
			ownedExisting = createOwnerMatches(req, existing.Created)
			return replayCreate(req, existing)
		}
		// 重放沿用日志里的期限与版本；新建才要求期限在未来且版本可用。
		if !req.DeleteAt.IsZero() && !req.DeleteAt.After(s.Store.Clock.Now()) {
			return "", false, fmt.Errorf("%w: delete_at must be a future timestamp", ErrInvalid)
		}
		def, err = s.resolveCreateAgent(req)
		if err != nil {
			return "", false, err
		}
	}
	envelope := proto.CloneOf(req.Envelope)
	if req.Parent == nil && s.SelectCreationVersion != nil {
		if envelope == nil {
			envelope = &v1.EventEnvelope{BusinessLine: req.BusinessLine, EndUser: req.EndUser}
		}
		envelope.BizVersion = s.SelectCreationVersion(req.BusinessLine, req.EndUser)
	}
	// 先写索引、再写日志：日志写入失败只会留下一条找不到日志的索引（列表与删除都能处理），
	// 反过来则会出现索引之外的 Session，按 EndUser 删除时会被遗漏。
	if s.Index != nil {
		now := s.Store.Clock.Now()
		mayHaveWritten = true
		if err := s.Index.Put(ctx, &lifecycle.Session{ID: st.SessionID, BusinessLine: req.BusinessLine, EndUser: req.EndUser,
			Agent: def.Name, CreatedAt: now, LastInputAt: now, DeleteAt: req.DeleteAt, HiddenFromList: req.HiddenFromList}); err != nil {
			return "", false, err
		}
		if keyed || req.SessionID != "" {
			// Put 可能沿用半成品或并发请求写入的索引；以读回的绑定为准。
			indexed, err := s.Index.Get(ctx, req.EndUser, st.SessionID)
			if errors.Is(err, lifecycle.ErrNotFound) {
				// 索引按真实 EndUser 读取。Put 后仍不可见的行可能已被别的 EndUser 占用；
				// 若是删除刚清掉了索引，defer 中的复查会返回 not_found。
				mayHaveWritten = false
				return "", false, ErrConflict
			}
			if err != nil {
				return "", false, err
			}
			if indexed.BusinessLine != req.BusinessLine || indexed.EndUser != req.EndUser {
				// Put 对已有行无操作；本次注销不能连带撤回其他归属的索引。
				mayHaveWritten = false
				return "", false, ErrConflict
			}
			if keyed && (indexed.Agent != req.Agent || !sameCreateDeadline(indexed.DeleteAt, req.DeleteAt) ||
				indexed.HiddenFromList != req.HiddenFromList) {
				return "", false, ErrConflict
			}
		}
	}
	mayHaveWritten = true
	err = s.Store.Commit(ctx, st, &v1.Event{Envelope: envelope, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: req.BusinessLine, EndUser: req.EndUser, Agent: def, Parent: req.Parent, DeleteAt: deadline, TimeZone: req.TimeZone,
		HiddenFromList: req.HiddenFromList,
	}}})
	if errors.Is(err, eventlog.ErrConflict) && (keyed || req.SessionID != "") {
		// 冲突已确定本次没有追加。即使读回失败或参数不一致，也不能在屏障读故障时撤回胜者。
		existing, loadErr := s.Store.Load(ctx, st.SessionID)
		if loadErr == nil {
			if existing.Created != nil && !createOwnerMatches(req, existing.Created) {
				mayHaveWritten = false
			}
			return replayCreate(req, existing)
		}
		if keyed {
			return "", false, loadErr
		}
		return "", false, fmt.Errorf("%w: session %s already exists", ErrConflict, req.SessionID)
	}
	if err != nil {
		if keyed {
			// 其余存储错误可能发生在提交之后，st.Created 仍为空，复查失败时也要撤回。
			uncertainCommit = !errors.Is(err, session.ErrInvalid)
			err = gone(st.SessionID, err)
		}
		return "", false, err
	}
	return st.SessionID, false, nil
}

func (s *Service) allowsCreateAgent(req CreateRequest) bool {
	return s.AgentAccess == nil || s.AgentAccess.AllowsAgent(req.BusinessLine, req.Agent)
}

func (s *Service) resolveCreateAgent(req CreateRequest) (*v1.AgentRef, error) {
	if s.Agents == nil || !s.allowsCreateAgent(req) {
		// 拒绝访问与定义缺失返回同一错误，避免暴露其他业务线的定义。
		if req.AgentVersion != "" {
			return nil, fmt.Errorf("%w: agent %s@%s not found", ErrInvalid, req.Agent, req.AgentVersion)
		}
		return nil, fmt.Errorf("%w: agent %q not found", ErrInvalid, req.Agent)
	}
	ref, err := s.Agents.Select(req.Agent, req.AgentVersion, req.EndUser)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return ref, nil
}

func replayCreate(req CreateRequest, existing *session.State) (string, bool, error) {
	created := existing.Created
	owned := createOwnerMatches(req, created)
	if req.IdempotencyKey != "" {
		if owned && created.GetAgent().GetName() == req.Agent && created.GetTimeZone() == req.TimeZone &&
			created.GetHiddenFromList() == req.HiddenFromList &&
			(req.AgentVersion == "" || created.GetAgent().GetVersion() == req.AgentVersion) {
			var deadline time.Time
			if at := created.GetDeleteAt(); at != nil {
				deadline = at.AsTime()
			}
			if sameCreateDeadline(deadline, req.DeleteAt) {
				return existing.SessionID, true, nil
			}
		}
		return "", false, ErrConflict
	}
	// 指定 ID 的 Session 已存在：是同一次委托的重复创建时返回它。
	if owned && created.GetParent().GetCallId() == req.Parent.GetCallId() && created.GetParent().GetSessionId() == req.Parent.GetSessionId() {
		return req.SessionID, true, nil
	}
	return "", false, fmt.Errorf("%w: session %s already exists", ErrConflict, req.SessionID)
}

func createOwnerMatches(req CreateRequest, created *v1.SessionCreated) bool {
	return created != nil && created.GetBusinessLine() == req.BusinessLine && created.GetEndUser() == req.EndUser
}

func sameCreateDeadline(a, b time.Time) bool {
	return a.IsZero() == b.IsZero() && a.Unix() == b.Unix()
}

// withdrawCreatedSession 兜住“索引已列入注销并清理、创建随后才追加日志”的窗口。
// 已完成时当前创建只重新写了日志与索引，立即清掉；未完成时沿原删除路径再交 Janitor 清理。
func (s *Service) withdrawCreatedSession(ctx context.Context, endUser, sessionID string) error {
	t, err := s.Deletions.Get(ctx, sessionID)
	if err != nil {
		return err
	}
	// 先入队，直接撤回失败时仍由 Janitor 重试；已完成的删除不会再出现在 Pending 中。
	enqueueErr := s.enqueueJanitor(ctx, sessionID, t.BusinessLine)
	if !t.CompletedAt.IsZero() {
		if s.InputAcceptances != nil {
			enqueueErr = errors.Join(enqueueErr, s.InputAcceptances.DeleteSession(ctx, sessionID))
		}
		if err := s.Store.Log.Delete(ctx, sessionID); err != nil {
			return errors.Join(enqueueErr, err)
		}
		if s.Store.Snapshots != nil {
			if err := s.Store.Snapshots.Delete(ctx, sessionID); err != nil {
				return errors.Join(enqueueErr, err)
			}
		}
		if s.Index != nil {
			if err := s.Index.Delete(ctx, endUser, sessionID); err != nil {
				return errors.Join(enqueueErr, err)
			}
		}
	}
	return enqueueErr
}

type accessKey struct{}

// WithAccess 使 ctx 中的 Service 调用只作用于 allows 允许的 Session（按业务线与 EndUser），其余一律视为不存在
// （ErrNotFound）。入口（HTTP API、Connection）以此校验归属，而不是先读一遍 Session 再调用：每次读取是快照、
// 日志与删除记录三次查询。
func WithAccess(ctx context.Context, allows func(businessLine, endUser string) bool) context.Context {
	return context.WithValue(ctx, accessKey{}, allows)
}

// Load 返回 Session 的当前投影；ctx 带有 WithAccess 时同时校验归属。
func (s *Service) Load(ctx context.Context, sessionID string) (*session.State, error) {
	st, err := s.Store.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if st.Created == nil {
		return nil, fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	if allows, _ := ctx.Value(accessKey{}).(func(string, string) bool); allows != nil && !allows(st.Created.GetBusinessLine(), st.Created.GetEndUser()) {
		return nil, fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	// 有删除记录的 Session 对外不可见，即使清理尚未完成（ADR-0015）。
	if s.Deletions != nil {
		if gone, err := lifecycle.Deleted(ctx, s.Deletions, sessionID); err != nil || gone {
			if gone {
				return nil, fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
			}
			return nil, err
		}
	}
	return st, nil
}

type SubmitResult struct {
	// Duplicate 为 true 表示同一 InputID 的输入此前已生效：本次没有写入，其余字段是首次的结果。
	Duplicate bool
	RunID     string
	// Steered 为 true 表示输入并入了进行中的 Run，而非开启新 Run。
	Steered bool
	// Answered 非空表示输入作为对该 ask_user 提问的回答（ADR-0025）：Run 正在等用户回答时，
	// 用户直接打字就是在回答，而不是插话。
	Answered string
	// CallToolRejection 非默认值表示已记录通话工具的终态拒绝。
	CallToolRejection v1.StreamToolDisposition
}

// MaxInputIDLen 是客户端输入 ID 的长度上限。
const MaxInputIDLen = 128

// Submit 提交用户输入：有活跃 Run 时作为 Steer，否则开启新 Run。
func (s *Service) Submit(ctx context.Context, sessionID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return s.SubmitWithID(ctx, sessionID, "", input)
}

// SubmitWithID 与 Submit 相同，但带客户端生成的输入 ID：结果未知（连接断开）时以同一 ID 重新提交是安全的，
// 已生效的输入返回首次的结果（Duplicate），不会重复写入。
func (s *Service) SubmitWithID(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return s.submit(ctx, sessionID, inputID, "", input, false, nil)
}

// SubmitDelegated 提交委托给子 Session 的任务（ADR-0031）：语义同 SubmitWithID，但不经 Submit
// 准入——子 Run 是进行中的父 Run 的一部分，不是新的交互请求。配额照常检查。copies 是派发时复制进子 Session 的
// 工件（ADR-0055），与输入同批写入；输入中引用它们的媒体块照常按本 Session 的工件校验。
func (s *Service) SubmitDelegated(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock, copies []*v1.ArtifactCopied) (*SubmitResult, error) {
	return s.submit(ctx, sessionID, inputID, "", input, true, copies)
}

// SubmitFromCall 提交 Call 中语音模型派生的任务（ADR-0027）：语义同 SubmitWithID，
// 输入带上 from_call，Run 据此把结果写成适合朗读的形式。Call 已不在进行中时返回 ErrConflict。
func (s *Service) SubmitFromCall(ctx context.Context, sessionID, callID, inputID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	if callID == "" {
		return nil, fmt.Errorf("%w: call id is required", ErrInvalid)
	}
	return s.submit(ctx, sessionID, inputID, callID, input, false, nil)
}

func (s *Service) submit(ctx context.Context, sessionID, inputID, fromCall string, input []*v1.ContentBlock, delegated bool, copies []*v1.ArtifactCopied) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, inputID, fromCall, input, delegated, copies, nil)
}

func (s *Service) submitInput(ctx context.Context, sessionID, inputID, fromCall string, input []*v1.ContentBlock, delegated bool, copies []*v1.ArtifactCopied, callFact *v1.Event) (*SubmitResult, error) {
	span := s.Tracer.Start(tracing.RunSubmit, tracing.Session(sessionID))
	if len(input) == 0 {
		return nil, fmt.Errorf("%w: empty input", ErrInvalid)
	}
	if err := checkInputID(inputID); err != nil {
		return nil, err
	}
	if err := rejectPlatformOnly(input); err != nil {
		return nil, err
	}
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if span != nil && delegated {
		span.Set(tracing.LinkRun(st.Created.GetParent().GetRunId()))
	}
	// 卡片动作的输入 ID 由平台推导：同一版卡片上的同一动作只生效一次，与客户端是否带 ID 无关。
	cardInputID, cardIndex, err := cardActionID(input)
	if err != nil {
		return nil, err
	}
	cardKey := ""
	if cardIndex >= 0 {
		action := input[cardIndex].GetCardAction()
		cardKey = interaction.CardActionID(action.GetCallId(), action.GetAction())
		inputID = cardInputID
	}
	// 重复提交在任何检查之前返回：首次已经通过了内容安全与配额，结果也已确定。
	var callStartedID string
	if callFact != nil {
		if res, err := s.checkCallTool(ctx, st, callFact); res != nil || err != nil {
			return res, err
		}
		fromCall = st.ActiveCall.ID
	} else if fromCall != "" && st.ActiveCall != nil && st.ActiveCall.ID == fromCall {
		// 冲突重算沿用本次读取绑定的实例，不能跨到复用同一 Call ID 的新通话。
		callStartedID = st.ActiveCall.StartedEventID()
	}
	prior, cardRow, err := s.submitReceipt(ctx, st, inputID, fromCall, cardKey, callStartedID, callFact != nil)
	if prior != nil || err != nil {
		return prior, gone(sessionID, err)
	}
	if fromCall != "" && callFact == nil && callStartedID == "" {
		return nil, fmt.Errorf("%w: call %s is not active", ErrConflict, fromCall)
	}
	// 解析并审核将要追加的输入。决策重算只复查这份输入绑定的持久交互。
	checkedCardSeq := cardRow.OpenedSeq
	input, err = s.cardAction(ctx, st, cardRow, input)
	if err != nil {
		return nil, err
	}
	if err := checkUIContext(input); err != nil {
		return nil, err
	}
	if input, err = s.normalizeMedia(ctx, sessionID, input); err != nil {
		return nil, err
	}
	if s.RecentDevice != nil && fromCall == "" {
		if d := s.RecentDevice(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser()); d != "" {
			input = WithDevice(input, d, false)
		}
	}
	if err := s.checkSubmitInput(ctx, st, input, !delegated); err != nil {
		return nil, err
	}
	var res *SubmitResult
	var prev time.Time
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		// 并发的同 ID 提交可能刚刚生效（冲突后重读到了它）。
		if callFact != nil {
			var err error
			if res, err = s.checkCallTool(ctx, st, callFact); res != nil || err != nil {
				return session.Decision{}, err
			}
		}
		prior, cardRow, err := s.submitReceipt(ctx, st, inputID, fromCall, cardKey, callStartedID, callFact != nil)
		if prior != nil || err != nil {
			res = prior
			return session.Decision{}, err
		}
		if st.Closed != nil {
			return session.Decision{}, fmt.Errorf("%w: session %s is closed", ErrConflict, sessionID)
		}
		if fromCall != "" && (st.ActiveCall == nil || st.ActiveCall.ID != fromCall) {
			return session.Decision{}, fmt.Errorf("%w: call %s is not active", ErrConflict, fromCall)
		}
		if cardKey != "" {
			if cardRow.InvalidatedSeq != 0 {
				return session.Decision{}, fmt.Errorf("%w: card action: superseded_call", ErrConflict)
			}
			if cardRow.OpenedSeq == 0 || cardRow.OpenedSeq != checkedCardSeq {
				return session.Decision{}, interaction.ErrNotReady
			}
		}
		var events []*v1.Event
		for _, c := range copies {
			events = append(events, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
		}
		res = &SubmitResult{}
		if a := st.Active(); a != nil {
			res.RunID, res.Steered = a.ID, true
			c := pendingQuestion(a, "")
			var waiting bool
			if c != nil {
				waiting, err = s.questionPending(ctx, st, a, c)
				if err != nil {
					return session.Decision{}, err
				}
			}
			if waiting {
				ev, err := s.typedAnswer(ctx, st, a, c, input)
				if err != nil {
					return session.Decision{}, err
				}
				ev.GetToolResult().InputId, ev.GetToolResult().FromCall = inputID, fromCall
				if fromCall != "" || delegated {
					ev.GetToolResult().DirectAnswerText = nil
				}
				if err := s.reviewAnswer(ctx, st, ev.GetToolResult()); err != nil {
					return session.Decision{}, err
				}
				res.Answered = c.Call.GetCallId()
				events = append(events, ev)
			} else {
				events = append(events, &v1.Event{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: a.ID, Input: input, InputId: inputID, FromCall: fromCall}}})
			}
		} else {
			request := &v1.RunRequested{Input: input, InputId: inputID, FromCall: fromCall}
			events = append(events, s.newRunEvents(st, request)...)
			res.RunID = request.GetRunId()
		}
		if callFact != nil || s.Policy != nil && s.Policy.Revocations != nil {
			from := v1.Provenance_PROVENANCE_USER_DIRECT
			if fromCall != "" || delegated {
				from = v1.Provenance_PROVENANCE_MODEL_RELAY
			}
			for _, e := range events {
				if e.GetRunRequested() != nil || e.GetSteered() != nil || e.GetToolResult() != nil {
					e.Envelope = &v1.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
						Provenance: from, ArtifactRefs: session.ArtifactRefs(input), CausalEventId: callFact.GetId()}
				}
			}
		}
		prev = lastRunAt(st)
		// 写日志与入队在同一事务中（CommitAndWake）：二者之间没有可以崩溃的窗口，Run 不会停在 queued。
		return session.Decision{Events: events, Wake: true}, nil
	})
	return s.finishSubmit(ctx, st.Created.GetEndUser(), sessionID, prev, res, err, span)
}

// finishSubmit 共用写入后的 touch；丢响应重试只返回首次结果，不重复更新索引。
func (s *Service) finishSubmit(ctx context.Context, endUser, sessionID string, prev time.Time, res *SubmitResult, err error, span *tracing.Span) (*SubmitResult, error) {
	if err != nil {
		return nil, gone(sessionID, err)
	}
	if res.Duplicate {
		return res, nil
	}
	// 此时提交及唤醒已生效，索引更新有独立的失败路径。
	span.Set(tracing.Run(res.RunID))
	span.End(tracing.OK)
	// 按 TouchEvery 分段：输入与上一个 Run 落在不同段时更新。每段的第一个输入都会写入，索引中的时间因此与
	// 最近的输入在同一段内，滞后不到 TouchEvery；只比较间隔的话，间隔始终短于 TouchEvery 的连续对话永远不会更新。
	if err := s.touch(ctx, endUser, sessionID, prev); err != nil {
		return res, err
	}
	return res, nil
}

// Interrupt 中断 Run（用户发起）；Run 已终态时不再写入并返回 nil。
func (s *Service) Interrupt(ctx context.Context, sessionID, runID string) error {
	return s.InterruptBy(ctx, sessionID, runID, "user")
}

// InterruptBy 中断 Run，by 是中断方（RunInterrupted.by，如 "user"、委托级联的 "parent"）。中断之后撤回 Run 中已派发、
// 未完成的路由调用；撤回失败时返回错误，重试同一请求会再撤回一次（Run 已终态，不再写入）：否则被中断的父 Run 的
// 子 Run 会一直跑下去。
func (s *Service) InterruptBy(ctx context.Context, sessionID, runID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	// cancel 是要撤回已派发调用的 Run：本次中断的，或此前已被中断的（重试的请求再撤回一次）；
	// interrupted 表示本次写入了中断。
	var cancel *session.Run
	var interrupted *v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		cancel, interrupted = nil, nil
		r := st.Run(runID)
		if r == nil {
			if _, ok := st.RunSummary(runID); ok {
				return session.Decision{}, nil // 已移出投影的 Run 都是终态
			}
			return session.Decision{}, fmt.Errorf("%w: run %s", ErrNotFound, runID)
		}
		if r.Status.Terminal() {
			if r.Status == session.RunInterrupted {
				cancel = r
			}
			return session.Decision{}, nil
		}
		cancel = r
		interrupted = &v1.Event{Payload: &v1.Event_RunInterrupted{
			RunInterrupted: &v1.RunInterrupted{RunId: runID, By: by},
		}}
		return session.Decision{Events: []*v1.Event{interrupted}, Wake: wakeOnEnding(st)}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if interrupted != nil {
		s.traceInterrupted(st, interrupted)
		metrics.RunsFinished.WithLabelValues("interrupted", agentview.Label(st.Agent)).Inc()
	}
	if cancel != nil {
		return errors.Join(
			s.cancelDispatched(ctx, st.Created.GetEndUser(), cancel),
			s.cancelExecutionEffects(ctx, st, runID, "interrupted"),
		)
	}
	return nil
}

func (s *Service) traceInterrupted(st *session.State, e *v1.Event) {
	if s.Tracer.Enabled() {
		if r := st.Run(e.GetRunInterrupted().GetRunId()); r != nil {
			s.Tracer.Record(tracing.RunEnd, r.RequestedAt, e.GetTime().AsTime(), tracing.Interrupted,
				tracing.Session(st.SessionID), tracing.Run(r.ID), tracing.Attempt(r.Attempt))
		}
	}
}

// wakeOnEnding 报告结束 Run 的写入是否同时唤醒 Session：委托派生的子 Session 需要它的 Worker 把终态写回父调用
// （ADR-0031）；有定时则要重新计算停放，关闭后也需到点记录 closed。
func wakeOnEnding(st *session.State) bool {
	return st.Created.GetParent() != nil || len(st.OpenSchedules()) > 0
}

// afterClose 是关闭之后的步骤：撤回被关闭中断的 Run 中已派发的调用与未了结的后台调用（ADR-0035）、在索引中记下关闭、
// 交给 Janitor 销毁沙箱工作区。每一步都幂等；任一步失败时返回错误，重试 Close 会把它们再做一遍。以前重试遇到"已关闭"
// 直接返回，失败的那一步及其后的步骤就再也不会执行。
func (s *Service) afterClose(ctx context.Context, st *session.State) error {
	if n := len(st.Runs); n > 0 && st.Runs[n-1].Status == session.RunInterrupted {
		if err := s.cancelDispatched(ctx, st.Created.GetEndUser(), st.Runs[n-1]); err != nil {
			return err
		}
	}
	if s.Nodes != nil {
		// 关闭之后后台调用不会再了结（定时仍会记录 closed 跳过）：撤回它们的投递，设备上线后不再执行。投影保留它们，重试时再撤回一次。
		for _, b := range st.Background {
			if err := s.Nodes.Cancel(ctx, st.Created.GetEndUser(), b.NodeID, b.CallID); err != nil {
				return err
			}
		}
	}
	if s.Index != nil {
		if err := s.Index.MarkClosed(ctx, st.Created.GetEndUser(), st.SessionID, s.Store.Clock.Now()); err != nil {
			return err
		}
	}
	return s.enqueueJanitor(ctx, st.SessionID, st.Created.GetBusinessLine())
}

// cancelDispatched 尽力撤回 Run 中已派发、未完成的路由调用。提问不经 Inbox，无需撤回（ADR-0025）。
func (s *Service) cancelDispatched(ctx context.Context, endUser string, r *session.Run) error {
	if s.Nodes == nil {
		return nil
	}
	for _, c := range r.Calls {
		if c.Dispatched() && c.NodeID != capname.UserNodeID {
			if err := s.Nodes.Cancel(ctx, endUser, c.NodeID, c.Call.GetCallId()); err != nil {
				return err
			}
		}
	}
	return nil
}

// lastRunAt 是最近一个 Run 的请求时间，没有时为零值。
func lastRunAt(st *session.State) time.Time {
	if n := len(st.Runs); n > 0 {
		return st.Runs[n-1].RequestedAt
	}
	return time.Time{}
}

// submitReceipt 按接受输入或消费动作的独立键返回首次回执。
func (s *Service) submitReceipt(ctx context.Context, st *session.State, inputID, fromCall, cardKey, callStartedID string, callFact bool) (*SubmitResult, interaction.Row, error) {
	callEnded := callStartedID != "" && (st.ActiveCall == nil || st.ActiveCall.StartedEventID() != callStartedID)
	if cardKey != "" && !callEnded {
		row, err := s.lookupInteraction(ctx, st, cardKey)
		if err != nil || row.RespondedSeq == 0 {
			return nil, row, err
		}
		res, err := s.cardReceipt(ctx, st, row)
		return res, row, err
	}
	if callFact {
		return nil, interaction.Row{}, nil
	}
	if fromCall != "" {
		res, err := s.callInputReceipt(ctx, st, fromCall, inputID, callStartedID)
		if callEnded && res == nil && err == nil {
			err = fmt.Errorf("%w: call %s is not active", ErrConflict, fromCall)
		}
		return res, interaction.Row{}, err
	}
	res, err := s.duplicateInput(ctx, st, inputID)
	return res, interaction.Row{}, err
}

func (s *Service) duplicateInput(ctx context.Context, st *session.State, inputID string) (*SubmitResult, error) {
	if inputID == "" {
		return nil, nil
	}
	hits, err := s.inputAcceptances(ctx, st, inputID)
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, err
	}
	switch len(hits) {
	case 1:
		hit := hits[0]
		return &SubmitResult{Duplicate: true, RunID: hit.RunID, Steered: hit.Kind != "requested", Answered: hit.AnsweredCallID}, nil
	default:
		return nil, inputAcceptedMoreThanOnce()
	}
}

// pendingQuestion 返回 Run 中等待回答的 ask_user 提问；callID 为空时返回第一个。
func pendingQuestion(r *session.Run, callID string) *session.Call {
	for _, c := range r.Calls {
		if c.Dispatched() && c.NodeID == capname.UserNodeID && (callID == "" || c.Call.GetCallId() == callID) {
			return c
		}
	}
	return nil
}

// history 返回调用在本 Session 中的记录（可能已回答、已决定或随 Run 结束）：重复的回答与决定据此返回 conflict 而不是
// not found。Run 已移出投影时读日志，这条路径只在重复请求时走到。
func (s *Service) history(ctx context.Context, st *session.State, callID string) (session.CallHistory, error) {
	return s.Store.HistoryCall(ctx, st, callID, capname.AskUserCapability)
}

// typedAnswer 把用户在对话中直接输入的内容作为对提问的回答：文字为回答文字，其余内容块（图片等）随附。
// 输入中的卡片动作（已由 cardAction 核对、规范化）另记在结果的 card_action 中：这条输入不会写成 RunRequested 或
// Steered，客户端只能从这里得知该动作已执行（ADR-0032）。
func (s *Service) typedAnswer(ctx context.Context, st *session.State, r *session.Run, c *session.Call, input []*v1.ContentBlock) (*v1.Event, error) {
	a := &interactionwire.Answer{Text: strings.TrimSpace(model.Text(input))}
	var extra []*v1.ContentBlock
	var action *v1.CardAction
	for _, b := range input {
		ca := b.GetCardAction()
		if ca != nil {
			action = ca
		}
		if ca != nil && a.Text == "" {
			// 等回答时点了卡片上的动作：动作作为回答文字。
			if s.InteractionView.ActionText == nil {
				return nil, ErrExecutionConfiguration
			}
			a.Text = s.InteractionView.ActionText(proto.CloneOf(ca))
			continue
		}
		if b.GetText() == nil {
			extra = append(extra, b)
		}
	}
	if a.Text == "" {
		a.Text = s.InteractionView.AttachmentAnswer
	}
	text, err := s.renderAnswer(ctx, st, c, a)
	if err != nil {
		return nil, err
	}
	ev := session.ExternalResult(r.ID, c.Call.GetCallId(), append(model.TextBlocks(text), extra...), false)
	ev.GetToolResult().CardAction = action
	if action == nil {
		for _, b := range input {
			if raw := b.GetText().GetText(); strings.TrimSpace(raw) != "" {
				ev.GetToolResult().DirectAnswerText = append(ev.GetToolResult().DirectAnswerText, raw)
			}
		}
	}
	return ev, nil
}

// Answer 记录用户在界面上对 ask_user 提问的回答（点选、填写或文字），作为该调用的结果写入日志并唤醒
// Session（ADR-0025）。回答不合法返回 ErrInvalid；提问已被回答、超时或随 Run 结束时返回 ErrConflict。
func (s *Service) Answer(ctx context.Context, sessionID, callID string, a *interactionwire.Answer) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	// 选项是模型给出的、已在输出时检查；用户输入的文字与填写的值按输入检查（ADR-0021）。
	if text := answerUserText(a); text != "" {
		if err := s.moderateInput(ctx, st, model.TextBlocks(text)); err != nil {
			return err
		}
	}
	return gone(sessionID, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		r := st.Active()
		var c *session.Call
		if r != nil {
			c = pendingQuestion(r, callID)
		}
		if c == nil {
			row, err := s.lookupInteraction(ctx, st, interaction.QuestionID(callID))
			if err != nil {
				return session.Decision{}, err
			}
			if row.OpenedSeq != 0 {
				return session.Decision{}, fmt.Errorf("%w: question %s is no longer waiting for an answer", ErrConflict, callID)
			}
			h, err := s.history(ctx, st, callID)
			if err != nil {
				return session.Decision{}, err
			}
			if h.Asked {
				return session.Decision{}, fmt.Errorf("%w: question %s is no longer waiting for an answer", ErrConflict, callID)
			}
			return session.Decision{}, fmt.Errorf("%w: no question %s", ErrNotFound, callID)
		}
		waiting, err := s.questionPending(ctx, st, r, c)
		if err != nil {
			return session.Decision{}, err
		}
		if !waiting {
			return session.Decision{}, fmt.Errorf("%w: question %s is no longer waiting for an answer", ErrConflict, callID)
		}
		text, err := s.renderAnswer(ctx, st, c, a)
		if err != nil {
			return session.Decision{}, err
		}
		ev := session.ExternalResult(r.ID, c.Call.GetCallId(), model.TextBlocks(text), false)
		if strings.TrimSpace(a.Text) != "" {
			ev.GetToolResult().DirectAnswerText = []string{a.Text}
		}
		if err := s.reviewAnswer(ctx, st, ev.GetToolResult()); err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: []*v1.Event{ev}, Wake: true}, nil
	}))
}

// Decide 记录 EndUser 对一次调用的审批决定，并唤醒 Session。
func (s *Service) Decide(ctx context.Context, sessionID, callID string, approved bool, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if _, ok := st.EffectStates[callID]; ok {
		if by != "end_user:"+st.Created.GetEndUser() {
			return ErrInvalid
		}
		return s.decideEffect(ctx, sessionID, callID, approved, by)
	}
	return gone(sessionID, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		a := st.Active()
		var call *session.Call
		if a != nil {
			for _, c := range a.Calls {
				if c.Call.GetCallId() == callID {
					call = c
				}
			}
		}
		if call == nil {
			// 已结束的 Run 中请求过审批的调用：重复的决定（如响应丢失后的重试）与 Run 进行中时一样返回 conflict，
			// 客户端不会误以为 Session 不存在（node.proto ClientRequest）。
			h, err := s.history(ctx, st, callID)
			if err != nil {
				return session.Decision{}, err
			}
			if h.ApprovalRequested {
				return session.Decision{}, fmt.Errorf("%w: call %s is not awaiting approval", ErrConflict, callID)
			}
			return session.Decision{}, fmt.Errorf("%w: no active call %s", ErrNotFound, callID)
		}
		if !call.AwaitingApproval() {
			return session.Decision{}, fmt.Errorf("%w: call %s is not awaiting approval", ErrConflict, callID)
		}
		return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
			RunId: a.ID, CallId: callID, Approved: approved, By: by,
		}}}}, Wake: true}, nil
	}))
}

// Close 关闭 Session（终态，不可逆）：中断活跃的 Run，追加 SessionClosed，由 Janitor 销毁沙箱工作区。
// 已关闭时无操作。
func (s *Service) Close(ctx context.Context, sessionID, by, reason string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var interrupted *v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		interrupted = nil
		if st.Closed != nil {
			return session.Decision{}, nil // 已关闭（如重试的 Close）：仍做一遍关闭之后的步骤
		}
		// 必须在乐观并发决策中复查，避免 Janitor 读取后新建定时被误关。
		if by == "retention" && reason == "idle" {
			if _, active := st.NextScheduleDue(); active {
				return session.Decision{}, nil
			}
		}
		var events []*v1.Event
		a := st.Active()
		if a != nil {
			interrupted = &v1.Event{Payload: &v1.Event_RunInterrupted{RunInterrupted: &v1.RunInterrupted{RunId: a.ID, By: by}}}
			events = append(events, interrupted)
		}
		// 进行中的 Call 随之结束；中转它的进程下一次写入时发现并挂断。
		if c := st.ActiveCall; c != nil {
			stream, facts, err := s.activeCallFacts(ctx, st)
			if err != nil {
				return session.Decision{}, err
			}
			events = append(events, conservativeCallEnd(st, stream, facts, CallEndSessionClosed)...)

		}
		events = append(events, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: by, Reason: reason}}})
		return session.Decision{Events: events, Wake: wakeOnEnding(st)}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if st.Closed == nil {
		return s.SyncScheduleIndex(ctx, st)
	}
	if interrupted != nil {
		s.traceInterrupted(st, interrupted)
		metrics.RunsFinished.WithLabelValues("interrupted", agentview.Label(st.Agent)).Inc()
	}
	return s.afterClose(ctx, st)
}

// enqueueJanitor 让 Janitor 清理 Session；清理不急，一律为 Background。
func (s *Service) enqueueJanitor(ctx context.Context, sessionID, businessLine string) error {
	if s.Janitor == nil {
		return nil
	}
	return s.Janitor.Enqueue(ctx, sessionID, workqueue.Class{BusinessLine: businessLine, Priority: workqueue.Background})
}

// Delete 删除 Session：写入删除记录（立即对外不可见），由 Janitor 在后台清除全部数据。
// 已删除时无操作。requestID 非空表示属于一次按 EndUser 的删除请求。
func (s *Service) Delete(ctx context.Context, sessionID, reason, requestID string) error {
	if s.Deletions == nil {
		return fmt.Errorf("%w: deletion is not configured", ErrInvalid)
	}
	businessLine := ""
	if st, err := s.Store.Load(ctx, sessionID); err == nil && st.Created != nil {
		businessLine = st.Created.GetBusinessLine()
	} else if s.Index != nil {
		if x, err := s.Index.LookupSession(ctx, sessionID); err == nil {
			businessLine = x.BusinessLine
		}
	}
	if businessLine == "" {
		return fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return s.markDeletion(ctx, sessionID, businessLine, reason, requestID)
}

func (s *Service) markDeletion(ctx context.Context, sessionID, businessLine, reason, requestID string) error {
	if _, err := s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sessionID, BusinessLine: businessLine,
		Reason: reason, RequestID: requestID, RequestedAt: s.Store.Clock.Now()}); err != nil {
		return err
	}
	var blockErr error
	if artifacts, ok := s.Artifacts.(interface {
		BlockSession(context.Context, string) error
	}); ok {
		blockErr = artifacts.BlockSession(ctx, sessionID)
	}
	return errors.Join(blockErr, s.enqueueJanitor(ctx, sessionID, businessLine))
}

// DeleteEndUser 先写删除屏障，再清理该业务线下的 Session 与登记的 EndUser 数据，返回删除请求 ID。
func (s *Service) DeleteEndUser(ctx context.Context, businessLine, endUser string, removers ...UserDataRemover) (string, error) {
	if s.Index == nil || s.Deletions == nil {
		return "", fmt.Errorf("%w: deletion is not configured", ErrInvalid)
	}
	b, err := s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: businessLine, EndUser: endUser,
		RequestID: "del_" + s.Store.IDs(), RequestedAt: s.Store.Clock.Now()})
	if err != nil {
		return "", err
	}
	req := &lifecycle.Request{ID: b.RequestID, BusinessLine: businessLine, CreatedAt: b.RequestedAt}
	if err := s.Deletions.CreateRequest(ctx, req); err != nil {
		return "", err
	}
	if b.Sealed {
		return req.ID, nil
	}
	ids, err := s.Index.IDsOf(ctx, businessLine, endUser)
	if err != nil {
		return "", err
	}
	// 清除之前保存 ID；已单独删除过的 Session 也必须等到其 Janitor 完成。
	if err := s.Deletions.AddEndUserSessions(ctx, b, ids); err != nil {
		return "", err
	}
	for _, id := range ids {
		if err := s.Delete(ctx, id, "account_deletion", req.ID); err != nil && !errors.Is(err, ErrNotFound) {
			return "", err
		}
	}
	if s.EndUserData != nil {
		for _, h := range s.EndUserData() {
			if err := h.Delete(ctx, businessLine, endUser); err != nil {
				return "", fmt.Errorf("delete %s: %w", h.Name, err)
			}
		}
	} else {
		// 保留独立装配 Service 时的固定清理。
		if s.Tiers != nil {
			if err := s.Tiers.Delete(ctx, businessLine, endUser); err != nil {
				return "", err
			}
		}
		for _, r := range []UserDataRemover{s.Consents, s.Revocations, s.Budgets} {
			if r != nil {
				if err := r.DeleteEndUser(ctx, businessLine, endUser); err != nil {
					return "", err
				}
			}
		}
	}
	for _, r := range removers {
		if r != nil {
			if err := r.DeleteEndUser(ctx, businessLine, endUser); err != nil {
				return "", err
			}
		}
	}
	if err := s.Deletions.SealEndUser(ctx, b); err != nil {
		return "", err
	}
	return req.ID, nil
}

// UserDataRemover 删除 EndUser 在业务线下的一类数据（注销账号时调用）。
type UserDataRemover interface {
	DeleteEndUser(ctx context.Context, businessLine, endUser string) error
}

// gone 把"日志已被删除"转换为不存在。
func gone(sessionID string, err error) error {
	if errors.Is(err, session.ErrGone) {
		return fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return err
}

// WithDevice 返回注明了用户所在设备的输入（返回新切片，不修改调用方的输入）：已有界面上下文时写入其 device 字段，
// 否则在输入前加一个只含设备的界面上下文。override 为 false 时不覆盖已注明的设备。
func WithDevice(input []*v1.ContentBlock, device string, override bool) []*v1.ContentBlock {
	out := slices.Clone(input)
	for i, b := range out {
		if u := b.GetUiContext(); u != nil {
			if u.GetDevice() != "" && !override {
				return out
			}
			cp := proto.Clone(u).(*v1.UIContext)
			cp.Device = device
			out[i] = &v1.ContentBlock{Kind: &v1.ContentBlock_UiContext{UiContext: cp}}
			return out
		}
	}
	return append([]*v1.ContentBlock{{Kind: &v1.ContentBlock_UiContext{UiContext: &v1.UIContext{Device: device}}}}, out...)
}

// 界面上下文各字段的长度上限（字符）：它随每条输入进入上下文，过长会挤占窗口、稀释用户的话。
const (
	MaxUIContextScreen    = 100
	MaxUIContextRef       = 500
	MaxUIContextSelection = 2000
	MaxUIContextContent   = 8000
)

// checkUIContext 要求每条输入至多一个界面上下文、各字段不超过上限，且不能只有界面上下文而没有用户的话。
func checkUIContext(input []*v1.ContentBlock) error {
	n := 0
	for _, b := range input {
		u := b.GetUiContext()
		if u == nil {
			continue
		}
		n++
		for _, f := range []struct {
			name  string
			value string
			max   int
		}{{"screen", u.GetScreen(), MaxUIContextScreen}, {"ref", u.GetRef(), MaxUIContextRef}, {"device", u.GetDevice(), MaxUIContextScreen},
			{"selection", u.GetSelection(), MaxUIContextSelection}, {"content", u.GetContent(), MaxUIContextContent}} {
			if utf8.RuneCountInString(f.value) > f.max {
				return fmt.Errorf("%w: ui_context.%s exceeds %d characters", ErrInvalid, f.name, f.max)
			}
		}
	}
	switch {
	case n > 1:
		return fmt.Errorf("%w: at most one ui_context per input", ErrInvalid)
	case n == 1 && len(input) == 1:
		return fmt.Errorf("%w: ui_context must accompany the user's input", ErrInvalid)
	}
	return nil
}

// normalizeMedia 把输入中的 Media 规范为本 Session 工件的引用（ADR-0011）：
//   - 不接受内联的字节：Event 中只放引用，文件内容不进日志；内容安全检查的也是工件，与模型看到的一致；
//   - 不接受其他地址（http 链接等）：模型适配器会把它直接交给模型，绕过内容安全检查；
//   - 类型、大小、名称取自工件的元数据，而不是客户端自报的值。
//
// 返回新的切片，不修改调用方的输入。
func (s *Service) normalizeMedia(ctx context.Context, sessionID string, input []*v1.ContentBlock) ([]*v1.ContentBlock, error) {
	out, cloned := input, false
	for i, b := range input {
		m := b.GetMedia()
		if m == nil {
			continue
		}
		if len(m.GetData()) > 0 {
			return nil, fmt.Errorf("%w: media must reference an uploaded artifact, not carry inline data", ErrInvalid)
		}
		id, ok := artifact.ParseURI(m.GetUri())
		if !ok {
			return nil, fmt.Errorf("%w: media uri must be an artifact:// reference", ErrInvalid)
		}
		if s.Artifacts == nil {
			continue
		}
		meta, err := s.Artifacts.Stat(ctx, sessionID, id)
		if errors.Is(err, artifact.ErrNotFound) || (err == nil && meta.SessionID != sessionID) {
			// 别的 Session 的工件与不存在的同样回答，不透露它是否存在。
			return nil, fmt.Errorf("%w: artifact %s not found in this session", ErrInvalid, id)
		}
		if err != nil {
			return nil, err
		}
		if !cloned {
			out, cloned = slices.Clone(input), true
		}
		out[i] = meta.Block()
	}
	return out, nil
}

// moderateInput 检查用户输入（文本、界面上下文、图片与语音消息工件）。违规返回 ErrRejected，服务不可用返回 ErrUnavailable：都不写日志。
func (s *Service) moderateInput(ctx context.Context, st *session.State, input []*v1.ContentBlock) error {
	return s.moderate(ctx, moderation.ForInput(st.Created.GetBusinessLine(), st.SessionID, input))
}

// ModerateInteractionBlocks 对交互响应（写日志及内联工件写入之前）执行写前输入内容安全检查。
func (s *Service) ModerateInteractionBlocks(ctx context.Context, st *session.State, blocks []*v1.ContentBlock) error {
	if s == nil {
		return ErrExecutionConfiguration
	}
	return s.moderateInput(ctx, st, blocks)
}

// CurrentCapabilityScope 逐层复查当前授权。祖先的历史版本仍由目录的普通交集约束。
func (s *Service) CurrentCapabilityScope(ctx context.Context, st *session.State) ([]*v1.CapabilityVersion, error) {
	if s.CapabilityScope == nil {
		return nil, nil
	}
	var effective []*v1.CapabilityVersion
	seen := map[string]bool{}
	for current := st; ; {
		if current.Created == nil || current.Closed != nil {
			return nil, nil
		}
		if seen[current.SessionID] || current.Created.GetBusinessLine() != st.Created.GetBusinessLine() ||
			current.Created.GetEndUser() != st.Created.GetEndUser() {
			return nil, policy.ErrDenied
		}
		if s.AgentAccess != nil && !s.AgentAccess.AllowsAgent(current.Created.GetBusinessLine(), current.Agent.GetName()) {
			return nil, nil
		}
		scope, err := s.CapabilityScope(ctx, current)
		if err != nil {
			return nil, err
		}
		ceiling := current.SessionTaintContext()
		if ceiling.RestrictCapabilities {
			scope = policy.IntersectCapabilityScope(ceiling.CapabilityScope, scope)
		}
		if len(seen) == 0 {
			effective = scope
		} else {
			effective = policy.IntersectCapabilityScope(effective, scope)
		}
		seen[current.SessionID] = true
		p := current.Created.GetParent()
		if p == nil {
			return effective, nil
		}
		current, err = s.Load(ctx, p.GetSessionId())
		if errors.Is(err, ErrNotFound) || errors.Is(err, session.ErrGone) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
