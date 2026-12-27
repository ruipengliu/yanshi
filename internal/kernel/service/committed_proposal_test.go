package service

import (
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"testing"
)

func TestReadyEffectMustNotOutliveCommitProjection(t *testing.T) {
	st := &session.State{SessionID: "own", Seq: 7}
	row := effect.Effect{Key: effect.Key{SessionID: "own", EffectID: "e"}, DispatchStage: effect.Ready}
	approval := row
	approval.EffectID = "a"
	approval.DispatchStage = effect.AwaitingApproval
	c := &CommittedProposal{seq: st.Seq, created: []effect.Effect{approval, row}}
	for _, tc := range []struct {
		sid, id string
		seq     uint64
	}{
		{"other", "e", 7}, {"own", "a", 7}, {"own", "x", 7}, {"own", "e", 8},
	} {
		if _, ok := c.TakeReadyEffect(&session.State{SessionID: tc.sid, Seq: tc.seq}, tc.id); ok {
			t.Fatalf("reused unconfirmed effect %+v", tc)
		}
	}
	if got, ok := c.TakeReadyEffect(st, "e"); !ok || got != row {
		t.Fatal("no ready effect on fresh commit")
	}
	if _, ok := c.TakeReadyEffect(st.Clone(), "e"); ok {
		t.Fatal("effect reused after consumption")
	}
	var replay *CommittedProposal
	if _, ok := replay.TakeReadyEffect(st, "e"); ok || len(replay.Events()) != 0 {
		t.Fatal("replay produced a new effect")
	}
}
