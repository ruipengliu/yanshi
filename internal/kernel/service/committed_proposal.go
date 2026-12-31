package service

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// CommittedProposal 仅在本次写入了新事件时返回。调用方只在同一步派发使用新建的效果，
// 不把账本行复制到会话投影。投影改变、回执重放或接管时必须回源读取。
type CommittedProposal struct {
	events  []*v1.Event
	seq     uint64
	created []effect.Effect
}

// Events 与投影只读共享。重放命中回执时无新事件。
func (c *CommittedProposal) Events() []*v1.Event {
	if c == nil {
		return nil
	}
	return c.events
}

// TakeReadyEffect 单次消费当前提交的提示，不能代替派发授权和事务内复查。
func (c *CommittedProposal) TakeReadyEffect(st *session.State, id string) (effect.Effect, bool) {
	if c != nil && st != nil && st.Seq == c.seq && id != "" {
		for i := range c.created {
			row := &c.created[i]
			if row.EffectID == id && row.SessionID == st.SessionID && row.DispatchStage == effect.Ready {
				result := *row
				*row = effect.Effect{}
				return result, true
			}
		}
	}
	return effect.Effect{}, false
}
