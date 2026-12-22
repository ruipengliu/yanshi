package service

import (
	"context"
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/interaction"
	"yanshi/internal/session"
)

var ErrInteractionIndexNotReady = interaction.ErrNotReady

func (s *Service) interactionIndex() interaction.Store {
	if s.Interactions != nil {
		return s.Interactions
	}
	if log, ok := s.Store.Log.(interface{ InteractionIndex() interaction.Store }); ok {
		return log.InteractionIndex()
	}
	return nil
}

func (s *Service) lookupInteraction(ctx context.Context, st *session.State, id string) (interaction.Row, error) {
	index := s.interactionIndex()
	if index == nil {
		return interaction.Row{}, interaction.ErrNotReady
	}
	row, err := index.Lookup(ctx, st.SessionID, id, st.Seq)
	if !errors.Is(err, interaction.ErrNotReady) {
		return row, err
	}
	if err := s.backfillInteractions(ctx, index, st.SessionID, st.Seq); err != nil {
		return interaction.Row{}, err
	}
	return index.Lookup(ctx, st.SessionID, id, st.Seq)
}

func (s *Service) backfillInteractions(ctx context.Context, index interaction.Store, sid string, through uint64) error {
	if index == nil {
		return interaction.ErrNotReady
	}
	after, err := index.Watermark(ctx, sid)
	if err != nil {
		return err
	}
	if err := s.backfillDerived(ctx, index, sid, after, through, interaction.ErrGap); err != nil {
		if errors.Is(err, interaction.ErrGap) {
			return errors.Join(interaction.ErrNotReady, err)
		}
		return err
	}
	return nil
}

func (s *Service) questionPending(ctx context.Context, st *session.State, r *session.Run, call *session.Call) (bool, error) {
	id := call.Call.GetCallId()
	row, err := s.lookupInteraction(ctx, st, interaction.QuestionID(id))
	if err != nil {
		return false, err
	}
	return row.OpenedSeq != 0 && row.SourceRunID == r.ID && row.RespondedSeq == 0 && row.InvalidatedSeq == 0 &&
		(row.Deadline.IsZero() || s.Store.Clock.Now().Before(row.Deadline)), nil
}

func readInteractionEvent(ctx context.Context, log eventlog.Log, sid string, seq uint64) (*v1.Event, error) {
	events, err := log.Read(ctx, sid, seq-1, 1)
	if err != nil {
		return nil, err
	}
	if len(events) != 1 || events[0].GetSessionId() != sid || events[0].GetSeq() != seq {
		return nil, interaction.ErrNotReady
	}
	return events[0], nil
}

func (s *Service) cardReceipt(ctx context.Context, st *session.State, row interaction.Row) (*SubmitResult, error) {
	e, err := readInteractionEvent(ctx, s.Store.Log, st.SessionID, row.RespondedSeq)
	if deleteErr := s.checkExecutionDeletion(ctx, st.SessionID); deleteErr != nil {
		return nil, deleteErr
	}
	if err != nil {
		return nil, err
	}
	res := &SubmitResult{Duplicate: true}
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		res.RunID = p.RunRequested.GetRunId()
	case *v1.Event_Steered:
		res.RunID, res.Steered = p.Steered.GetRunId(), true
	case *v1.Event_ToolResult:
		res.RunID, res.Steered, res.Answered = p.ToolResult.GetRunId(), true, p.ToolResult.GetCallId()
	default:
		return nil, ErrExecutionConfiguration
	}
	return res, nil
}

// updateInteraction 补齐冷索引后重开提交事务，以便回填写后能在事务外复查墓碑。
func (s *Service) updateInteraction(ctx context.Context, sid, id string,
	decide func(context.Context, ExecutionStores, *session.State, interaction.Row) (session.Decision, error)) error {
	var through uint64
	try := func() error {
		return s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
			index := stores.Interactions
			if index == nil {
				index = s.interactionIndex()
			}
			if index == nil {
				return session.Decision{}, ErrExecutionConfiguration
			}
			row, err := index.Lookup(ctx, sid, id, st.Seq)
			if err != nil {
				through = st.Seq
				return session.Decision{}, err
			}
			return decide(ctx, stores, st, row)
		})
	}
	err := try()
	if !errors.Is(err, interaction.ErrNotReady) || errors.Is(err, session.ErrGone) || through == 0 {
		return err
	}
	if err := s.backfillInteractions(ctx, s.interactionIndex(), sid, through); err != nil {
		return err
	}
	return try()
}
