package service

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type CreateRequest struct {
	// DeleteAt 限制原文副本的寿命；零值不设置绝对期限。
	DeleteAt     time.Time
	BusinessLine string
	EndUser      string
	// TargetID 是执行目标 ID；TargetVersion 为空时取默认版本。
	TargetID      string
	TargetVersion string
	// IdempotencyKey 在业务线与 EndUser 内标识一次创建，与 SessionID 互斥。
	IdempotencyKey string
	// HiddenFromList 为 true 时，该 Session 不出现在默认 GET /v1/sessions 列表中；直达 ID 与服务恢复分页仍可见。
	HiddenFromList bool
	// SessionID 只供内部调用指定（委托派生与测试）；HTTP / WebSocket 不接受指定 ID。
	// Parent 记录委托来处。
	SessionID string
	Parent    *v1.ParentRef
	Envelope  *v1.EventEnvelope
}

var createKeyFormat = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func (s *Service) Create(ctx context.Context, req CreateRequest) (string, error) {
	id, _, err := s.CreateWithReplay(ctx, req)
	return id, err
}

// sessionCreation 只属于一次创建请求。持久化状态与幂等绑定仍以 SessionCreated 为准。
type sessionCreation struct {
	req              CreateRequest
	id               string
	target           *v1.TargetRef
	progress         creationProgress
	uncertainEventID string
}

// CreateWithReplay 另外返回本次是否重放已有的 Session，供 HTTP 区分 201 与 200。
func (s *Service) CreateWithReplay(ctx context.Context, req CreateRequest) (sessionID string, replay bool, err error) {
	c, err := s.prepareCreation(ctx, req)
	if err != nil {
		return "", false, err
	}
	// 写索引、写日志和重放都可能和注销交错。所有出口共用一次复查。
	defer func() {
		if err = s.recheckCreation(ctx, c, replay, err); err != nil {
			sessionID, replay = "", false
		}
	}()
	if c.progress == creationExisting {
		return c.id, true, nil
	}
	if c.req.IdempotencyKey != "" {
		existing, err := s.lookupKeyedCreation(ctx, c)
		if err != nil {
			return "", false, err
		}
		if existing != nil {
			return replayCreate(c.req, existing)
		}
	}
	return s.persistCreation(ctx, c)
}

func (s *Service) normalizeCreation(req *CreateRequest) error {
	keyed := req.IdempotencyKey != ""
	if req.BusinessLine == "" || req.EndUser == "" {
		return fmt.Errorf("%w: business_line and end_user are required", ErrInvalid)
	}
	if req.Envelope != nil {
		req.Envelope = proto.CloneOf(req.Envelope)
		if (req.Envelope.GetBusinessLine() != "" && req.Envelope.GetBusinessLine() != req.BusinessLine) ||
			(req.Envelope.GetEndUser() != "" && req.Envelope.GetEndUser() != req.EndUser) {
			return policy.ErrDenied
		}
		labels, err := policy.NormalizeLabels(req.Envelope.GetDataLabels())
		if err != nil {
			return err
		}
		req.Envelope.BusinessLine, req.Envelope.EndUser, req.Envelope.DataLabels = req.BusinessLine, req.EndUser, labels
		if retention := req.Envelope.GetRetention(); retention != nil {
			if retention.CheckValid() != nil {
				return policy.ErrDenied
			}
			if at := retention.AsTime(); req.DeleteAt.IsZero() || at.Before(req.DeleteAt) {
				req.DeleteAt = at
			}
		}
	}
	if !req.DeleteAt.IsZero() && ((!keyed && !req.DeleteAt.After(s.Store.Clock.Now())) || timestamppb.New(req.DeleteAt).CheckValid() != nil) {
		return fmt.Errorf("%w: delete_at must be a future timestamp", ErrInvalid)
	}
	return nil
}

func (s *Service) prepareCreation(ctx context.Context, req CreateRequest) (*sessionCreation, error) {
	if err := s.normalizeCreation(&req); err != nil {
		return nil, err
	}
	c := &sessionCreation{req: req, id: req.SessionID}
	var err, deniedDelegation error
	if req.IdempotencyKey != "" {
		if req.SessionID != "" {
			return nil, fmt.Errorf("%w: session ID and idempotency key are mutually exclusive", ErrInvalid)
		}
		if !createKeyFormat.MatchString(req.IdempotencyKey) {
			return nil, fmt.Errorf("%w: invalid idempotency_key", ErrInvalid)
		}
		if len(s.SessionKeySecret) == 0 {
			return nil, fmt.Errorf("%w: idempotency keys are not configured", ErrInvalid)
		}
		c.id, err = ids.KeyedSessionID(s.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
	} else {
		c.target, err = s.resolveCreateTarget(req)
		if err != nil && req.Parent != nil && req.SessionID != "" && !s.allowsCreateTarget(req) {
			deniedDelegation, err = err, nil
		}
	}
	if err != nil {
		return nil, err
	}
	if c.id == "" {
		c.id, err = s.Store.IDs.Session(req.EndUser)
		if err != nil {
			return nil, err
		}
	}
	if !ids.ValidSessionID(c.id) {
		if deniedDelegation != nil {
			return nil, deniedDelegation
		}
		return nil, fmt.Errorf("%w: session ID has an invalid format", ErrInvalid)
	}
	if deniedDelegation != nil {
		if err := s.checkDelegationReplay(ctx, req, deniedDelegation); err != nil {
			return nil, err
		}
		c.progress = creationExisting
	}
	return c, nil
}

func (s *Service) checkDelegationReplay(ctx context.Context, req CreateRequest, denied error) error {
	// 重投递可能发生在配置重启之后。只重放同一次委托已经写入日志的 Session。
	existing, err := s.Store.Load(ctx, req.SessionID)
	if err != nil {
		return err
	}
	if existing.Created == nil && s.Deletions != nil {
		// 子 Session 已被删除并清理：与允许的委托一样报告"已删除"，而不是"定义不存在"。
		if deleted, err := lifecycle.Deleted(ctx, s.Deletions, req.SessionID); err != nil {
			return err
		} else if deleted {
			return ErrNotFound
		}
	}
	if _, _, err := replayCreate(req, existing); err != nil ||
		existing.Created.GetTarget().GetTargetId() != req.TargetID {
		return denied
	}
	return nil
}

func (s *Service) lookupKeyedCreation(ctx context.Context, c *sessionCreation) (*session.State, error) {
	req := c.req
	if s.Deletions != nil {
		deleted, err := lifecycle.Deleted(ctx, s.Deletions, c.id)
		if err != nil {
			return nil, err
		}
		if deleted {
			return nil, ErrNotFound
		}
	}
	existing, err := s.Store.Load(ctx, c.id)
	if err != nil {
		return nil, err
	}
	if existing.Created != nil {
		if createOwnerMatches(req, existing.Created) {
			c.progress = creationExisting
		}
		return existing, nil
	}
	// 重放沿用日志里的期限与版本；新建才要求期限在未来且版本可用。
	if !req.DeleteAt.IsZero() && !req.DeleteAt.After(s.Store.Clock.Now()) {
		return nil, fmt.Errorf("%w: delete_at must be a future timestamp", ErrInvalid)
	}
	c.target, err = s.resolveCreateTarget(req)
	return nil, err
}

func (s *Service) persistCreation(ctx context.Context, c *sessionCreation) (string, bool, error) {
	req := c.req
	envelope := req.Envelope
	if req.Parent == nil && s.SelectCreationVersion != nil {
		if envelope == nil {
			envelope = &v1.EventEnvelope{BusinessLine: req.BusinessLine, EndUser: req.EndUser}
		}
		envelope.BizVersion = s.SelectCreationVersion(req.BusinessLine, req.EndUser)
	}
	// 先写索引、再写日志：日志写入失败只会留下一条找不到日志的索引（列表与删除都能处理），
	// 反过来则会出现索引之外的 Session，按 EndUser 删除时会被遗漏。
	if s.Index != nil {
		if err := s.indexCreation(ctx, c); err != nil {
			return "", false, err
		}
	}
	st := &session.State{SessionID: c.id}
	keyed := req.IdempotencyKey != ""
	var deadline *timestamppb.Timestamp
	if !req.DeleteAt.IsZero() {
		deadline = timestamppb.New(req.DeleteAt)
	}

	c.progress = creationWriteAttempted
	created := &v1.Event{Envelope: envelope, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: req.BusinessLine, EndUser: req.EndUser, Target: c.target, Parent: req.Parent, DeleteAt: deadline,
		HiddenFromList: req.HiddenFromList,
	}}}
	err := s.Store.Commit(ctx, st, created)
	if errors.Is(err, eventlog.ErrConflict) && (keyed || req.SessionID != "") {
		// 冲突已确定本次没有追加。即使读回失败或参数不一致，也不能在屏障读故障时撤回胜者。
		existing, loadErr := s.Store.Load(ctx, st.SessionID)
		if loadErr == nil {
			if existing.Created != nil && !createOwnerMatches(req, existing.Created) {
				c.progress = creationUnbound
			}
			return replayCreate(req, existing)
		}
		if keyed {
			return "", false, loadErr
		}
		return "", false, fmt.Errorf("%w: session %s already exists", ErrConflict, req.SessionID)
	}

	if err != nil {
		if errors.Is(err, session.ErrGone) {
			// 存储层因墓碑拦截而未写入事件日志。未写入索引或指定 ID 属于他人时，绝不可撤回他人会话。
			if s.Index == nil {
				c.progress = creationUnbound
			} else if req.SessionID != "" {
				if existing, loadErr := s.Store.Load(ctx, st.SessionID); loadErr == nil &&
					existing.Created != nil && !createOwnerMatches(req, existing.Created) {
					c.progress = creationUnbound
				}
			}
		}
		if keyed {
			// 除明确的冲突与校验失败外，存储报错也可能已经提交。
			if !errors.Is(err, session.ErrInvalid) {
				c.uncertainEventID = created.Id
			}
			err = gone(c.id, err)
		}
		return "", false, err
	}
	c.progress = creationCommitted
	return c.id, false, nil
}

func (s *Service) indexCreation(ctx context.Context, c *sessionCreation) error {
	req := c.req
	now := s.Store.Clock.Now()
	c.progress = creationWriteAttempted
	inserted, err := s.Index.Put(ctx, &lifecycle.Session{ID: c.id, BusinessLine: req.BusinessLine, EndUser: req.EndUser,
		TargetID: c.target.GetTargetId(), CreatedAt: now, LastInputAt: now, DeleteAt: req.DeleteAt, HiddenFromList: req.HiddenFromList})
	if err != nil {
		return err
	}

	if inserted {
		return nil
	}
	// 已有索引可能来自半成品或并发请求。本次没有写入，核对归属前不能将其纳入注销。
	c.progress = creationUnbound
	indexed, err := s.Index.Get(ctx, req.EndUser, c.id)
	if errors.Is(err, lifecycle.ErrNotFound) {
		// 行属于其他 EndUser 或刚被清理。若已删除，出口复查会返回 not_found。
		return ErrConflict
	}
	if err != nil {
		return err
	}
	if indexed.BusinessLine != req.BusinessLine || indexed.EndUser != req.EndUser {
		return ErrConflict
	}
	c.progress = creationExisting
	if req.IdempotencyKey != "" && (indexed.TargetID != req.TargetID || !sameCreateDeadline(indexed.DeleteAt, req.DeleteAt) ||
		indexed.HiddenFromList != req.HiddenFromList) {
		return ErrConflict
	}

	return nil
}

func (s *Service) allowsCreateTarget(req CreateRequest) bool {
	return s.Targets == nil || s.Targets.AllowsTarget(req.BusinessLine, req.TargetID)
}

func (s *Service) resolveCreateTarget(req CreateRequest) (*v1.TargetRef, error) {
	if s.Targets == nil || !s.allowsCreateTarget(req) {
		// 拒绝访问与定义缺失返回同一错误，避免暴露其他业务线的定义。
		if req.TargetVersion != "" {
			return nil, fmt.Errorf("%w: target %s@%s not found", ErrInvalid, req.TargetID, req.TargetVersion)
		}
		return nil, fmt.Errorf("%w: target %q not found", ErrInvalid, req.TargetID)
	}
	ref, err := s.Targets.SelectTarget(req.BusinessLine, req.TargetID, req.TargetVersion)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return ref, nil
}

func replayCreate(req CreateRequest, existing *session.State) (string, bool, error) {
	return core.EvaluateCreationReplay(core.CreationReplaySpec{
		SessionID:      req.SessionID,
		BusinessLine:   req.BusinessLine,
		EndUser:        req.EndUser,
		TargetID:       req.TargetID,
		TargetVersion:  req.TargetVersion,
		IdempotencyKey: req.IdempotencyKey,
		HiddenFromList: req.HiddenFromList,
		DeleteAt:       req.DeleteAt,
		Parent:         req.Parent,
	}, existing)
}

func createOwnerMatches(req CreateRequest, created *v1.SessionCreated) bool {
	return created != nil && created.GetBusinessLine() == req.BusinessLine && created.GetEndUser() == req.EndUser
}

func sameCreateDeadline(a, b time.Time) bool {
	return a.IsZero() == b.IsZero() && a.Unix() == b.Unix()
}

// creationProgress 描述本次请求对指定 ID 能承担的清理责任，不能从返回的 replay 或 err 倒推。
type creationProgress uint8

const (
	creationUnbound        creationProgress = iota // 未确认归属，或已证实记录属于其他人。
	creationExisting                               // 只读重放，有真实注销屏障时才跟踪。
	creationWriteAttempted                         // 索引可能已写入，但尚无本次追加成功的证据。
	creationCommitted                              // 本次追加已成功。
)

// ownsCreation 只用于屏障查询失败时的补偿。相同幂等键会产生相同的会话 ID，
// 追加结果未知时只有首条创建事实的事件 ID 能区分并发写入者。读不到证据就保留原错误，禁止猜测性删除。
func (s *Service) ownsCreation(ctx context.Context, c *sessionCreation) (bool, error) {
	if c.req.IdempotencyKey == "" {
		return c.req.SessionID == "", nil
	}
	if c.uncertainEventID == "" {
		return c.progress == creationCommitted, nil
	}
	rows, err := s.Store.ReadHistoryPage(ctx, c.id, 0, 1)
	if err != nil || len(rows) == 0 {
		return false, err
	}
	return rows[0].GetId() == c.uncertainEventID && createOwnerMatches(c.req, rows[0].GetSessionCreated()), nil
}

func (s *Service) recheckCreation(ctx context.Context, c *sessionCreation, replay bool, createErr error) error {
	req := c.req
	keyed := req.IdempotencyKey != ""
	mayHaveWritten := c.progress == creationWriteAttempted || c.progress == creationCommitted
	checkCtx := ctx
	if keyed && mayHaveWritten {
		// 连接可能在写入之后、回包之前断开；仍须读屏障，断线重试才能取得已写入的 Session。
		checkCtx = context.WithoutCancel(ctx)
	}
	withdraw := func(ctx context.Context, b *lifecycle.EndUserTombstone) error {
		// 首次创建可能在复查前崩溃，重放确认归属后也须把 Session 纳入已发现的注销。
		if c.progress == creationUnbound {
			return nil
		}
		trackErr := s.Deletions.AddEndUserSessions(ctx, b, []string{c.id})
		return errors.Join(trackErr, s.markDeletion(ctx, c.id, req.BusinessLine, "account_deletion", b.RequestID))
	}
	gone, checkErr := lifecycle.RecheckEndUser(checkCtx, s.Deletions, req.BusinessLine, req.EndUser, withdraw)
	if checkErr != nil && !gone {
		if own, err := s.ownsCreation(checkCtx, c); err != nil {
			checkErr = errors.Join(checkErr, err)
		} else if own {
			checkErr = errors.Join(checkErr, s.withdrawUnconfirmed(context.WithoutCancel(ctx), c))
		}
	} else if !gone && keyed && replay && createErr == nil && s.Deletions != nil {
		// 另一进程可能刚完成首次追加、还没读到用户屏障。返回重放成功前先排除它的异常补偿。
		confirmErr := s.Deletions.ConfirmCreationReplay(checkCtx, c.id)
		// 确认可能等候会话锁，期间用户库可独立接受注销。
		gone, checkErr = lifecycle.RecheckEndUser(checkCtx, s.Deletions, req.BusinessLine, req.EndUser, withdraw)
		checkErr = errors.Join(confirmErr, checkErr)
	}
	sessionGone, sessionErr := lifecycle.Recheck(checkCtx, s.Deletions, c.id, func(ctx context.Context) error {
		if !mayHaveWritten {
			return nil
		}
		return s.withdrawCreatedSession(ctx, req.EndUser, c.id)
	})

	checkErr = errors.Join(checkErr, sessionErr)
	if gone || sessionGone || errors.Is(checkErr, lifecycle.ErrGone) {
		return errors.Join(ErrNotFound, checkErr)
	}
	if checkErr != nil {
		return errors.Join(createErr, checkErr)
	}
	return createErr
}

func (s *Service) withdrawUnconfirmed(ctx context.Context, c *sessionCreation) error {
	marked, err := s.Deletions.WithdrawCreation(ctx, &lifecycle.Tombstone{
		SessionID: c.id, BusinessLine: c.req.BusinessLine, Reason: "account_deletion", RequestedAt: s.Store.Clock.Now(),
	})
	if err != nil || !marked {
		return err
	}
	return s.afterDeletionMark(ctx, c.id, c.req.BusinessLine)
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
