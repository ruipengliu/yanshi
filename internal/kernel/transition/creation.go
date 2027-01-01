package transition

import (
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// CreationReplaySpec 描述会话创建重放校验所需的纯字段子集。
type CreationReplaySpec struct {
	SessionID      string
	BusinessLine   string
	EndUser        string
	TargetID       string
	TargetVersion  string
	IdempotencyKey string
	HiddenFromList bool
	DeleteAt       time.Time
	Parent         *v1.ParentRef
}

// EvaluateCreationReplay 纯判定已有会话是否等价于本次创建重放。
func EvaluateCreationReplay(req CreationReplaySpec, existing *session.State) (string, bool, error) {
	created := existing.Created
	owned := created != nil && created.GetBusinessLine() == req.BusinessLine && created.GetEndUser() == req.EndUser
	if req.IdempotencyKey != "" {
		if owned && created.GetTarget().GetTargetId() == req.TargetID &&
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
	if owned && created.GetParent().GetEffectId() == req.Parent.GetEffectId() && created.GetParent().GetSessionId() == req.Parent.GetSessionId() {
		return req.SessionID, true, nil
	}
	return "", false, fmt.Errorf("%w: session %s already exists", ErrConflict, req.SessionID)
}

func sameCreateDeadline(a, b time.Time) bool {
	return a.IsZero() == b.IsZero() && a.Unix() == b.Unix()
}
