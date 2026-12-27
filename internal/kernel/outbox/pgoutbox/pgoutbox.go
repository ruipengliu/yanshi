// Package pgoutbox 的写入只使用调用方的事务，不自行提交。
package pgoutbox

import (
	"context"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type Store struct {
	Shard    int
	Pool     *pgxpool.Pool
	Notifier *pg.Notifier
}

var _ outbox.Store = Store{}

// BatchArgs 是供单条 CTE 原子提交使用的批量 outbox 与通知参数。
type BatchArgs struct {
	EnvelopeIDs    []string
	BusinessLines  []string
	SessionIDs     []string
	Seqs           []*int64
	Kinds          []string
	EndUsers       []*string
	ExecIDs        []*string
	CallIDs        []*string
	TargetIDs      []*string
	TargetVersions []*string
	Reasons        []*string
	Requests       []*string
	ProposalIDs    []*string
	EffectIDs      []*string
	NotifyChannels []string
	NotifyPayloads []string
}

// PrepareBatchArgs 校验并打包批量信封与去重后的 NOTIFY 频道负载。
func PrepareBatchArgs(envelopes []outbox.Envelope, n *pg.Notifier) (BatchArgs, error) {
	b := BatchArgs{
		EnvelopeIDs:    make([]string, len(envelopes)),
		BusinessLines:  make([]string, len(envelopes)),
		SessionIDs:     make([]string, len(envelopes)),
		Seqs:           make([]*int64, len(envelopes)),
		Kinds:          make([]string, len(envelopes)),
		EndUsers:       make([]*string, len(envelopes)),
		ExecIDs:        make([]*string, len(envelopes)),
		CallIDs:        make([]*string, len(envelopes)),
		TargetIDs:      make([]*string, len(envelopes)),
		TargetVersions: make([]*string, len(envelopes)),
		Reasons:        make([]*string, len(envelopes)),
		Requests:       make([]*string, len(envelopes)),
		ProposalIDs:    make([]*string, len(envelopes)),
		EffectIDs:      make([]*string, len(envelopes)),
	}
	seen := make(map[string]bool, len(envelopes))
	for i, e := range envelopes {
		if err := outbox.Validate(e); err != nil {
			return BatchArgs{}, err
		}
		b.EnvelopeIDs[i] = e.EnvelopeID
		b.BusinessLines[i] = e.BusinessLine
		b.SessionIDs[i] = e.SessionID
		b.Kinds[i] = string(e.Kind)
		if e.Kind == outbox.SessionDeleted {
			reason := e.Reason
			b.Reasons[i] = &reason
			b.Requests[i] = optionalPtr(e.DeletionRequestID)
		} else {
			if e.Seq > math.MaxInt64 {
				return BatchArgs{}, outbox.ErrInvalid
			}
			seq := int64(e.Seq)
			eu := e.EndUser
			b.Seqs[i] = &seq
			b.EndUsers[i] = &eu
			b.ExecIDs[i] = optionalPtr(e.ExecID)
			b.CallIDs[i] = optionalPtr(e.CallID)
			b.TargetIDs[i] = optionalPtr(e.TargetID)
			b.TargetVersions[i] = optionalPtr(e.TargetVersion)
			b.Reasons[i] = optionalPtr(e.Reason)
			b.ProposalIDs[i] = optionalPtr(e.ProposalID)
			b.EffectIDs[i] = optionalPtr(e.EffectID)
		}
		if !seen[e.BusinessLine] {
			seen[e.BusinessLine] = true
			// 固定附加版本值，防止业务线名称末尾的冒号数字被 Notifier 当作版本。
			b.NotifyChannels = append(b.NotifyChannels, n.Channel(pg.TopicOutbox, e.BusinessLine))
			b.NotifyPayloads = append(b.NotifyPayloads, pg.SafeNotifyPayload(e.BusinessLine+":0"))
		}
	}
	return b, nil
}

// SQLArgs 返回按列顺序排列的 unnest 参数（共 16 个）。
func (b BatchArgs) SQLArgs() []any {
	return []any{
		b.EnvelopeIDs, b.BusinessLines, b.SessionIDs, b.Seqs, b.Kinds, b.EndUsers,
		b.ExecIDs, b.CallIDs, b.TargetIDs, b.TargetVersions, b.Reasons, b.Requests,
		b.ProposalIDs, b.EffectIDs, b.NotifyChannels, b.NotifyPayloads,
	}
}

func Insert(ctx context.Context, tx pgx.Tx, envelopes []outbox.Envelope, notifiers ...*pg.Notifier) error {
	if len(envelopes) == 0 {
		return nil
	}
	var n *pg.Notifier
	if len(notifiers) > 0 {
		n = notifiers[0]
	}
	b, err := PrepareBatchArgs(envelopes, n)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `WITH ins AS (
		INSERT INTO outbox
			(envelope_id, business_line, session_id, seq, kind, end_user, exec_id, call_id, target_id, target_version, reason, deletion_request_id, proposal_id, effect_id)
		SELECT * FROM unnest($1::text[],$2::text[],$3::text[],$4::bigint[],$5::text[],$6::text[],$7::text[],$8::text[],$9::text[],$10::text[],$11::text[],$12::text[],$13::text[],$14::text[])
		RETURNING 1
	)
	SELECT count(*) FROM (
		SELECT pg_notify(t.ch, t.p) FROM unnest($15::text[], $16::text[]) AS t(ch, p)
	) _`, b.SQLArgs()...)
	return err
}

func optionalPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (s Store) List(ctx context.Context, businessLine string) ([]outbox.Envelope, error) {
	rows, err := s.Pool.Query(ctx, `SELECT envelope_id, business_line, session_id, coalesce(seq,0), kind,
		coalesce(end_user,''), coalesce(exec_id,''), coalesce(call_id,''), coalesce(target_id,''), coalesce(target_version,''),
		coalesce(reason,''), coalesce(deletion_request_id,''), coalesce(proposal_id,''), coalesce(effect_id,'') FROM outbox WHERE business_line=$1 ORDER BY id`, businessLine)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (outbox.Envelope, error) {
		var e outbox.Envelope
		err := r.Scan(&e.EnvelopeID, &e.BusinessLine, &e.SessionID, &e.Seq, &e.Kind, &e.EndUser,
			&e.ExecID, &e.CallID, &e.TargetID, &e.TargetVersion, &e.Reason, &e.DeletionRequestID, &e.ProposalID, &e.EffectID)
		return e, err
	})
}

func (s Store) DeleteSession(ctx context.Context, sessionID string) error {
	_, err := pg.Exec(ctx, s.Pool, `DELETE FROM outbox WHERE session_id=$1 AND kind <> 'session_deleted'`, sessionID)
	return err
}
