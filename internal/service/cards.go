package service

import (
	"context"
	"fmt"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/card"
	"yanshi/internal/interaction"
	"yanshi/internal/session"
)

// cardAction 从对应卡片版本取动作标签，并保留旧版动作的字段校验。
func (s *Service) cardAction(ctx context.Context, st *session.State, row interaction.Row, input []*v1.ContentBlock) ([]*v1.ContentBlock, error) {
	_, idx, err := cardActionID(input)
	if err != nil {
		return nil, err
	}
	if idx < 0 {
		return input, nil
	}
	a := input[idx].GetCardAction()
	if row.InvalidatedSeq != 0 {
		return nil, fmt.Errorf("%w: card action: superseded_call", ErrConflict)
	}
	c, err := s.findCard(ctx, st, row.OpenedSeq, a)
	if err != nil {
		return nil, err
	}
	checked, err := card.CheckAction(c, a)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if row.OpenedSeq == 0 {
		return nil, interaction.ErrNotReady
	}
	out := append([]*v1.ContentBlock(nil), input...)
	out[idx] = &v1.ContentBlock{Kind: &v1.ContentBlock_CardAction{CardAction: checked}}
	return out, nil
}

// cardActionID 只解析动作键，先去重再核验卡片：已经接受过的重试不能因卡片后来失效而改变结果。
func cardActionID(input []*v1.ContentBlock) (string, int, error) {
	idx := -1
	for i, b := range input {
		if b.GetCard() != nil {
			return "", -1, fmt.Errorf("%w: cards are written by show_card, not submitted", ErrInvalid)
		}
		if b.GetCardAction() != nil {
			if idx >= 0 {
				return "", -1, fmt.Errorf("%w: at most one card_action per input", ErrInvalid)
			}
			idx = i
		}
	}
	if idx < 0 {
		return "", -1, nil
	}
	return card.InputID(input[idx].GetCardAction()), idx, nil
}

// findCard 直接读取索引中的卡片版本。未知动作沿用旧客户端的卡片校验与状态码。
func (s *Service) findCard(ctx context.Context, st *session.State, openedSeq uint64, a *v1.CardAction) (*v1.Card, error) {
	if openedSeq == 0 && st.SupersededCardCalls[a.GetCallId()] {
		return nil, fmt.Errorf("%w: card action: superseded_call", ErrConflict)
	}
	match := func(e *v1.Event) *v1.Card {
		r := e.GetToolResult()
		if r == nil || r.GetCallId() != a.GetCallId() || r.GetAttempt() == 0 {
			return nil
		}
		if c := card.Find(r.GetContent()); c != nil && c.GetCardId() == a.GetCardId() {
			return c
		}
		return nil
	}
	seq := openedSeq
	if seq == 0 {
		seq = a.GetSeq()
	}
	if seq > 0 && seq <= st.Seq {
		page, err := s.Store.Log.Read(ctx, st.SessionID, seq-1, 1)
		if err != nil {
			return nil, err
		}
		if len(page) == 1 {
			if c := match(page[0]); c != nil {
				return c, nil
			}
		}
	}
	if openedSeq != 0 {
		return nil, fmt.Errorf("%w: card %s does not match call %s", ErrNotFound, a.GetCardId(), a.GetCallId())
	}
	var found *v1.Card
	err := session.ScanLog(ctx, s.Store.Log, st.SessionID, func(e *v1.Event) bool {
		if e.GetSeq() > st.Seq {
			return false
		}
		found = match(e)
		return found == nil && e.GetSeq() < st.Seq
	})
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, fmt.Errorf("%w: card %s (call %s) in session %s", ErrNotFound, a.GetCardId(), a.GetCallId(), st.SessionID)
	}
	return found, nil
}
