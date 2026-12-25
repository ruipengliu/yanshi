package service

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type evidenceFaults struct {
	ArtifactStore
	stat, open, read error
}

func (f evidenceFaults) Stat(_ context.Context, sid, id string) (*artifact.Meta, error) {
	return &artifact.Meta{SessionID: sid, ID: id}, f.stat
}

func (f evidenceFaults) Open(context.Context, string, string) (*artifact.Meta, io.ReadCloser, error) {
	if f.open != nil {
		return nil, nil, f.open
	}
	return nil, io.NopCloser(iotest.ErrReader(f.read)), nil
}

func TestEffectResultInfrastructureErrors(t *testing.T) {
	st := &session.State{SessionID: "s", Created: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user"}}
	facts := []*v2.Event{{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
		EffectId: "effect", EvidenceRef: artifact.URI("proof"), EvidenceMediaType: EffectResultMediaType,
	}}}}
	for _, tc := range []struct {
		name   string
		faults evidenceFaults
		want   error
	}{
		{"metadata", evidenceFaults{stat: shard.ErrUnavailable}, shard.ErrUnavailable},
		{"open", evidenceFaults{open: context.DeadlineExceeded}, context.DeadlineExceeded},
		{"read", evidenceFaults{read: io.ErrUnexpectedEOF}, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Service{Artifacts: tc.faults}
			if views, err := s.populateEffectResultViews(t.Context(), st, facts); views != nil || !errors.Is(err, tc.want) {
				t.Fatalf("views=%v err=%v, want %v", views, err, tc.want)
			}
		})
	}
	s := &Service{Artifacts: evidenceFaults{stat: shard.ErrUnavailable}, RevocationChecker: revocation.Checker{Store: revocation.NewMem()}}
	ctx := pg.WithTx(t.Context(), &pgxpool.Pool{}, nil)
	if views, err := s.populateEffectResultViews(ctx, st, facts); views != nil || err == nil || err.Error() != pg.CheckPool(ctx, nil).Error() {
		t.Fatalf("cross-pool check: views=%v err=%v", views, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if views, err := s.populateEffectResultViews(canceled, st, facts); views != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled before check: views=%v err=%v", views, err)
	}
}
