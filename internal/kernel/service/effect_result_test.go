package service

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

var errEvidenceUnavailable = errors.New("evidence store unavailable")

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
	st := &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user"}}
	facts := []*v1.Event{{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
		EffectId: "effect", EvidenceRef: artifact.URI("proof"), EvidenceMediaType: EffectResultMediaType,
	}}}}
	for _, tc := range []struct {
		name   string
		faults evidenceFaults
		want   error
	}{
		{"metadata", evidenceFaults{stat: errEvidenceUnavailable}, errEvidenceUnavailable},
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
	s := &Service{Artifacts: evidenceFaults{stat: errEvidenceUnavailable}}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if views, err := s.populateEffectResultViews(canceled, st, facts); views != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled before check: views=%v err=%v", views, err)
	}
}
