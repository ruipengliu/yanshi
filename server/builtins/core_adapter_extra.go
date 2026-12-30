package builtins

import (
	"context"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// --- SessionIndex adapter ---

type coreSessionIndex struct{ idx lifecycle.Index }

func toSPISessionRecord(s *lifecycle.Session) storage.SessionRecord {
	if s == nil {
		return storage.SessionRecord{}
	}
	return storage.SessionRecord{
		ID:             s.ID,
		BusinessLine:   s.BusinessLine,
		EndUser:        s.EndUser,
		TargetID:       s.TargetID,
		CreatedAt:      s.CreatedAt,
		LastInputAt:    s.LastInputAt,
		ClosedAt:       s.ClosedAt,
		DeleteAt:       s.DeleteAt,
		NextDue:        s.NextDue,
		HiddenFromList: s.HiddenFromList,
	}
}

func fromSPISessionRecord(s storage.SessionRecord) *lifecycle.Session {
	return &lifecycle.Session{
		ID:             s.ID,
		BusinessLine:   s.BusinessLine,
		EndUser:        s.EndUser,
		TargetID:       s.TargetID,
		CreatedAt:      s.CreatedAt,
		LastInputAt:    s.LastInputAt,
		ClosedAt:       s.ClosedAt,
		DeleteAt:       s.DeleteAt,
		NextDue:        s.NextDue,
		HiddenFromList: s.HiddenFromList,
	}
}

func toKernelAgentFilter(f storage.AgentFilter) lifecycle.AgentFilter {
	return lifecycle.AgentFilter{Only: f.Only, Except: slices.Clone(f.Except)}
}

func (c coreSessionIndex) Put(ctx context.Context, s storage.SessionRecord) (bool, error) {
	ok, err := c.idx.Put(ctx, fromSPISessionRecord(s))
	return ok, mapKernelStorageError(err)
}

func (c coreSessionIndex) Touch(ctx context.Context, endUser, id string, at time.Time) error {
	return mapKernelStorageError(c.idx.Touch(ctx, endUser, id, at))
}

func (c coreSessionIndex) SetNextDue(ctx context.Context, endUser, id string, at time.Time) error {
	return mapKernelStorageError(c.idx.SetNextDue(ctx, endUser, id, at))
}

func (c coreSessionIndex) ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error) {
	ids, err := c.idx.ScheduledAfter(ctx, businessLine, afterID, limit)
	return ids, mapKernelStorageError(err)
}

func (c coreSessionIndex) MarkClosed(ctx context.Context, endUser, id string, at time.Time) error {
	return mapKernelStorageError(c.idx.MarkClosed(ctx, endUser, id, at))
}

func (c coreSessionIndex) Get(ctx context.Context, endUser, id string) (storage.SessionRecord, error) {
	s, err := c.idx.Get(ctx, endUser, id)
	return toSPISessionRecord(s), mapKernelStorageError(err)
}

func (c coreSessionIndex) LookupSession(ctx context.Context, id string) (storage.SessionRecord, error) {
	s, err := c.idx.LookupSession(ctx, id)
	return toSPISessionRecord(s), mapKernelStorageError(err)
}

func convertSessionPage(rows []*lifecycle.Session, next string, err error) ([]storage.SessionRecord, string, error) {
	if err != nil {
		return nil, "", mapKernelStorageError(err)
	}
	out := make([]storage.SessionRecord, len(rows))
	for i, r := range rows {
		out[i] = toSPISessionRecord(r)
	}
	return out, next, nil
}

func (c coreSessionIndex) List(ctx context.Context, bl, eu, cursor string, limit int) ([]storage.SessionRecord, string, error) {
	return convertSessionPage(c.idx.List(ctx, bl, eu, cursor, limit))
}

func (c coreSessionIndex) ListStable(ctx context.Context, bl, eu, cursor string, limit int) ([]storage.SessionRecord, string, error) {
	return convertSessionPage(c.idx.ListStable(ctx, bl, eu, cursor, limit))
}

func (c coreSessionIndex) ListStableVisible(ctx context.Context, bl, eu, cursor string, limit int) ([]storage.SessionRecord, string, error) {
	return convertSessionPage(c.idx.ListStableVisible(ctx, bl, eu, cursor, limit))
}

func (c coreSessionIndex) IDsOf(ctx context.Context, bl, eu string) ([]string, error) {
	ids, err := c.idx.IDsOf(ctx, bl, eu)
	return ids, mapKernelStorageError(err)
}

func (c coreSessionIndex) IdleBefore(ctx context.Context, bl string, f storage.AgentFilter, before time.Time, limit int) ([]string, error) {
	ids, err := c.idx.IdleBefore(ctx, bl, toKernelAgentFilter(f), before, limit)
	return ids, mapKernelStorageError(err)
}

func (c coreSessionIndex) ClosedBefore(ctx context.Context, bl string, f storage.AgentFilter, before time.Time, limit int) ([]string, error) {
	ids, err := c.idx.ClosedBefore(ctx, bl, toKernelAgentFilter(f), before, limit)
	return ids, mapKernelStorageError(err)
}

func (c coreSessionIndex) DueBefore(ctx context.Context, bl string, before time.Time, limit int) ([]string, error) {
	ids, err := c.idx.DueBefore(ctx, bl, before, limit)
	return ids, mapKernelStorageError(err)
}

func (c coreSessionIndex) Delete(ctx context.Context, endUser, id string) error {
	return mapKernelStorageError(c.idx.Delete(ctx, endUser, id))
}

// --- ArtifactMetaStore adapter ---

type coreArtifactMeta struct{ meta artifact.MetaStore }

func toSPIArtifactMeta(m *artifact.Meta) storage.ArtifactMeta {
	if m == nil {
		return storage.ArtifactMeta{}
	}
	return storage.ArtifactMeta{
		ID:         m.ID,
		SessionID:  m.SessionID,
		Name:       m.Name,
		MimeType:   m.MimeType,
		Size:       m.Size,
		SHA256:     m.SHA256,
		CreatedAt:  m.CreatedAt,
		BlockedAt:  m.BlockedAt,
		PurgeState: m.PurgeState,
	}
}

func (c coreArtifactMeta) Create(ctx context.Context, m storage.ArtifactMeta) error {
	return mapKernelStorageError(c.meta.Create(ctx, &artifact.Meta{
		ID:         m.ID,
		SessionID:  m.SessionID,
		Name:       m.Name,
		MimeType:   m.MimeType,
		Size:       m.Size,
		SHA256:     m.SHA256,
		CreatedAt:  m.CreatedAt,
		BlockedAt:  m.BlockedAt,
		PurgeState: m.PurgeState,
	}))
}

func (c coreArtifactMeta) Get(ctx context.Context, sessionID, id string) (storage.ArtifactMeta, error) {
	m, err := c.meta.Get(ctx, sessionID, id)
	return toSPIArtifactMeta(m), mapKernelStorageError(err)
}

func (c coreArtifactMeta) Lookup(ctx context.Context, id string) (storage.ArtifactMeta, error) {
	m, err := c.meta.Lookup(ctx, id)
	return toSPIArtifactMeta(m), mapKernelStorageError(err)
}

func (c coreArtifactMeta) List(ctx context.Context, sessionID string) ([]storage.ArtifactMeta, error) {
	rows, err := c.meta.List(ctx, sessionID)
	if err != nil {
		return nil, mapKernelStorageError(err)
	}
	out := make([]storage.ArtifactMeta, len(rows))
	for i, r := range rows {
		out[i] = toSPIArtifactMeta(r)
	}
	return out, nil
}

func (c coreArtifactMeta) BlockSession(ctx context.Context, sessionID string, at time.Time) error {
	return mapKernelStorageError(c.meta.BlockSession(ctx, sessionID, at))
}

func (c coreArtifactMeta) Delete(ctx context.Context, sessionID, id string) error {
	return mapKernelStorageError(c.meta.Delete(ctx, sessionID, id))
}

// --- SnapshotStore adapter ---

type coreSnapshots struct{ snaps session.Snapshots }

func (c coreSnapshots) Get(ctx context.Context, sessionID string) (*v2.SessionSnapshot, error) {
	s, err := c.snaps.Get(ctx, sessionID)
	return s, mapKernelStorageError(err)
}

func (c coreSnapshots) Put(ctx context.Context, snap *v2.SessionSnapshot) error {
	return mapKernelStorageError(c.snaps.Put(ctx, snap))
}

func (c coreSnapshots) Delete(ctx context.Context, sessionID string) error {
	return mapKernelStorageError(c.snaps.Delete(ctx, sessionID))
}

// --- InputIndexStore adapter ---

type coreInputIndex struct{ idx inputindex.Store }

func (c coreInputIndex) IndexAppend(ctx context.Context, sid string, expectedSeq uint64, events []*v2.Event) error {
	return mapKernelStorageError(c.idx.IndexAppend(ctx, sid, expectedSeq, events))
}

func (c coreInputIndex) Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]storage.InputAcceptance, error) {
	rows, err := c.idx.Lookup(ctx, sid, inputID, throughSeq)
	if err != nil {
		return nil, mapKernelStorageError(err)
	}
	out := make([]storage.InputAcceptance, len(rows))
	for i, r := range rows {
		out[i] = storage.InputAcceptance{
			SessionID:      r.SessionID,
			InputID:        r.InputID,
			EventID:        r.EventID,
			ExecID:         r.ExecID,
			Kind:           r.Kind,
			AnsweredCallID: r.AnsweredCallID,
			AcceptedSeq:    r.AcceptedSeq,
			CausalRootSeq:  r.CausalRootSeq,
			CreatedAt:      r.CreatedAt,
		}
	}
	return out, nil
}

func (c coreInputIndex) State(ctx context.Context, sid string) (storage.InputIndexState, error) {
	st, err := c.idx.State(ctx, sid)
	return storage.InputIndexState{
		IndexedThroughSeq: st.IndexedThroughSeq,
		CurrentExecID:     st.CurrentExecID,
		CurrentExecSeq:    st.CurrentExecSeq,
		UpdatedAt:         st.UpdatedAt,
	}, mapKernelStorageError(err)
}

func (c coreInputIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return mapKernelStorageError(c.idx.BackfillPage(ctx, sid, after, events))
}

func (c coreInputIndex) DeleteSession(ctx context.Context, sid string) error {
	return mapKernelStorageError(c.idx.DeleteSession(ctx, sid))
}

func (c coreInputIndex) HasSession(ctx context.Context, sid string) (bool, error) {
	ok, err := c.idx.HasSession(ctx, sid)
	return ok, mapKernelStorageError(err)
}

// --- InteractionIndexStore adapter ---

type coreInteractionIndex struct{ idx interaction.Store }

func (c coreInteractionIndex) Lookup(ctx context.Context, sid, id string, through uint64) (storage.InteractionRecord, error) {
	row, err := c.idx.Lookup(ctx, sid, id, through)
	return storage.InteractionRecord{
		ID:             row.ID,
		ExecID:         row.ExecID,
		Kind:           row.Kind,
		SourceExecID:   row.SourceExecID,
		Version:        row.Version,
		ResponderScope: slices.Clone(row.ResponderScope),
		Deadline:       row.Deadline,
		OpenedSeq:      row.OpenedSeq,
		RespondedSeq:   row.RespondedSeq,
		InvalidatedSeq: row.InvalidatedSeq,
		ResponseID:     row.ResponseID,
		ResponseDigest: row.ResponseDigest,
	}, mapKernelStorageError(err)
}

func (c coreInteractionIndex) Watermark(ctx context.Context, sid string) (uint64, error) {
	w, err := c.idx.Watermark(ctx, sid)
	return w, mapKernelStorageError(err)
}

func (c coreInteractionIndex) IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return mapKernelStorageError(c.idx.IndexAppend(ctx, sid, after, events))
}

func (c coreInteractionIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return mapKernelStorageError(c.idx.BackfillPage(ctx, sid, after, events))
}

func (c coreInteractionIndex) DeleteSession(ctx context.Context, sid string) error {
	return mapKernelStorageError(c.idx.DeleteSession(ctx, sid))
}

func (c coreInteractionIndex) HasSession(ctx context.Context, sid string) (bool, error) {
	ok, err := c.idx.HasSession(ctx, sid)
	return ok, mapKernelStorageError(err)
}

// --- DeletionLifecycle methods on coreDeletions ---

func fromSPITombstone(t storage.SessionTombstone) *lifecycle.Tombstone {
	return &lifecycle.Tombstone{
		SessionID:    t.SessionID,
		BusinessLine: t.BusinessLine,
		Reason:       t.Reason,
		RequestID:    t.RequestID,
		RequestedAt:  t.RequestedAt,
		CompletedAt:  t.CompletedAt,
	}
}

func toSPITombstone(t *lifecycle.Tombstone) storage.SessionTombstone {
	if t == nil {
		return storage.SessionTombstone{}
	}
	return storage.SessionTombstone{
		SessionID:    t.SessionID,
		BusinessLine: t.BusinessLine,
		Reason:       t.Reason,
		RequestID:    t.RequestID,
		RequestedAt:  t.RequestedAt,
		CompletedAt:  t.CompletedAt,
	}
}

func fromSPIEndUserTombstone(b storage.EndUserTombstone) *lifecycle.EndUserTombstone {
	return &lifecycle.EndUserTombstone{
		BusinessLine: b.BusinessLine,
		EndUser:      b.EndUser,
		RequestID:    b.RequestID,
		RequestedAt:  b.RequestedAt,
		Sealed:       b.Sealed,
		Sessions:     slices.Clone(b.Sessions),
		Revision:     b.Revision,
		CompletedAt:  b.CompletedAt,
		ExpiresAt:    b.ExpiresAt,
	}
}

func toSPIEndUserTombstone(b *lifecycle.EndUserTombstone) storage.EndUserTombstone {
	if b == nil {
		return storage.EndUserTombstone{}
	}
	return storage.EndUserTombstone{
		BusinessLine: b.BusinessLine,
		EndUser:      b.EndUser,
		RequestID:    b.RequestID,
		RequestedAt:  b.RequestedAt,
		Sealed:       b.Sealed,
		Sessions:     slices.Clone(b.Sessions),
		Revision:     b.Revision,
		CompletedAt:  b.CompletedAt,
		ExpiresAt:    b.ExpiresAt,
	}
}

func (d coreDeletions) ConfirmCreationReplay(ctx context.Context, sessionID string) error {
	return mapKernelStorageError(d.d.ConfirmCreationReplay(ctx, sessionID))
}

func (d coreDeletions) WithdrawCreation(ctx context.Context, t storage.SessionTombstone) (bool, error) {
	ok, err := d.d.WithdrawCreation(ctx, fromSPITombstone(t))
	return ok, mapKernelStorageError(err)
}

func (d coreDeletions) MarkTombstone(ctx context.Context, t storage.SessionTombstone) (bool, error) {
	ok, err := d.d.Mark(ctx, fromSPITombstone(t))
	return ok, mapKernelStorageError(err)
}

func (d coreDeletions) GetTombstone(ctx context.Context, sessionID string) (storage.SessionTombstone, error) {
	t, err := d.d.Get(ctx, sessionID)
	return toSPITombstone(t), mapKernelStorageError(err)
}

func (d coreDeletions) CompleteDeletion(ctx context.Context, sessionID string, at time.Time) error {
	return mapKernelStorageError(d.d.Complete(ctx, sessionID, at))
}

func (d coreDeletions) PendingDeletions(ctx context.Context, limit int) ([]string, error) {
	ids, err := d.d.Pending(ctx, limit)
	return ids, mapKernelStorageError(err)
}

func (d coreDeletions) CreateDeletionRequest(ctx context.Context, r storage.DeletionRequest) error {
	return mapKernelStorageError(d.d.CreateRequest(ctx, &lifecycle.Request{
		ID:           r.ID,
		BusinessLine: r.BusinessLine,
		CreatedAt:    r.CreatedAt,
		Sessions:     r.Sessions,
		Completed:    r.Completed,
	}))
}

func (d coreDeletions) GetDeletionRequest(ctx context.Context, id string) (storage.DeletionRequest, error) {
	r, err := d.d.Request(ctx, id)
	if err != nil {
		return storage.DeletionRequest{}, mapKernelStorageError(err)
	}
	return storage.DeletionRequest{
		ID:           r.ID,
		BusinessLine: r.BusinessLine,
		CreatedAt:    r.CreatedAt,
		Sessions:     r.Sessions,
		Completed:    r.Completed,
	}, nil
}

func (d coreDeletions) MarkEndUser(ctx context.Context, b storage.EndUserTombstone) (storage.EndUserTombstone, error) {
	out, err := d.d.MarkEndUser(ctx, fromSPIEndUserTombstone(b))
	return toSPIEndUserTombstone(out), mapKernelStorageError(err)
}

func (d coreDeletions) GetEndUser(ctx context.Context, businessLine, endUser string) (storage.EndUserTombstone, error) {
	out, err := d.d.GetEndUser(ctx, businessLine, endUser)
	return toSPIEndUserTombstone(out), mapKernelStorageError(err)
}

func (d coreDeletions) AddEndUserSessions(ctx context.Context, b storage.EndUserTombstone, sids []string) error {
	return mapKernelStorageError(d.d.AddEndUserSessions(ctx, fromSPIEndUserTombstone(b), sids))
}

func (d coreDeletions) SealEndUser(ctx context.Context, b storage.EndUserTombstone) error {
	return mapKernelStorageError(d.d.SealEndUser(ctx, fromSPIEndUserTombstone(b)))
}

func (d coreDeletions) PendingEndUsers(ctx context.Context, limit int) ([]storage.EndUserTombstone, error) {
	rows, err := d.d.PendingEndUsers(ctx, limit)
	if err != nil {
		return nil, mapKernelStorageError(err)
	}
	out := make([]storage.EndUserTombstone, len(rows))
	for i, r := range rows {
		out[i] = toSPIEndUserTombstone(r)
	}
	return out, nil
}

func (d coreDeletions) CompleteEndUser(ctx context.Context, b storage.EndUserTombstone, at, expires time.Time) error {
	return mapKernelStorageError(d.d.CompleteEndUser(ctx, fromSPIEndUserTombstone(b), at, expires))
}

func (d coreDeletions) PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error {
	return mapKernelStorageError(d.d.PruneEndUsers(ctx, now, limit, cleanup))
}

// --- OutboxMaintainer on coreOutbox ---

func (o coreOutbox) Maintain(ctx context.Context, now time.Time, batch int) error {
	return mapKernelStorageError(o.o.Maintain(ctx, funcClock{now: func() time.Time { return now }}, batch))
}

func (o coreOutbox) Stats(ctx context.Context) (storage.OutboxStats, error) {
	st, err := o.o.Stats(ctx)
	return storage.OutboxStats{
		WatermarkLag:      st.WatermarkLag,
		OldestTransaction: st.OldestTransaction,
		Rows:              st.Rows,
		Bytes:             st.Bytes,
	}, mapKernelStorageError(err)
}
