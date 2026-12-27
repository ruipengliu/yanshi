package service

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type CreateRequest struct {
	TimeZone string
	// DeleteAt 限制原文副本的寿命；零值不设置绝对期限。
	DeleteAt     time.Time
	BusinessLine string
	EndUser      string
	// TargetID 是执行目标 ID；TargetVersion 为空时取默认版本。
	TargetID      string
	TargetVersion string
	// IdempotencyKey 在业务线与 EndUser 内标识一次创建，与 SessionID 互斥。
	IdempotencyKey string
	// HiddenFromList 为 true 时，该 Session 不出现在默认 GET /v2/sessions 列表中；直达 ID 与服务恢复分页仍可见。
	HiddenFromList bool
	// SessionID 只供内部调用指定（委托派生与测试）；HTTP / Connection 不接受指定 ID。
	// 必须带版本并匹配真实 EndUser 的槽位。Parent 记录委托来处。
	SessionID string
	Parent    *v2.ParentRef
	Envelope  *v2.EventEnvelope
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
	target           *v2.TargetRef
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
	if req.TimeZone != "" {
		if _, err := time.LoadLocation(req.TimeZone); err != nil || req.TimeZone == "Local" {
			return fmt.Errorf("%w: invalid IANA time_zone", ErrInvalid)
		}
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
	if slot, err := ids.EndUserSlotOfSession(c.id); err != nil || slot != shard.Hash(req.EndUser) {
		if deniedDelegation != nil {
			return nil, deniedDelegation
		}
		return nil, fmt.Errorf("%w: session ID does not match EndUser or has an invalid format", ErrInvalid)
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
			envelope = &v2.EventEnvelope{BusinessLine: req.BusinessLine, EndUser: req.EndUser}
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
	created := &v2.Event{Envelope: envelope, Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
		BusinessLine: req.BusinessLine, EndUser: req.EndUser, Target: c.target, Parent: req.Parent, DeleteAt: deadline, TimeZone: req.TimeZone,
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

func (s *Service) resolveCreateTarget(req CreateRequest) (*v2.TargetRef, error) {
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
	created := existing.Created
	owned := createOwnerMatches(req, created)
	if req.IdempotencyKey != "" {
		if owned && created.GetTarget().GetTargetId() == req.TargetID && created.GetTimeZone() == req.TimeZone &&
			created.GetHiddenFromList() == req.HiddenFromList &&
			(req.TargetVersion == "" || created.GetTarget().GetVersion() == req.TargetVersion) {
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
	if owned && created.GetParent().GetEffectId() == req.Parent.GetEffectId() && created.GetParent().GetSessionId() == req.Parent.GetSessionId() {
		return req.SessionID, true, nil
	}
	return "", false, fmt.Errorf("%w: session %s already exists", ErrConflict, req.SessionID)
}

func createOwnerMatches(req CreateRequest, created *v2.SessionCreated) bool {
	return created != nil && created.GetBusinessLine() == req.BusinessLine && created.GetEndUser() == req.EndUser
}

func sameCreateDeadline(a, b time.Time) bool {
	return a.IsZero() == b.IsZero() && a.Unix() == b.Unix()
}
