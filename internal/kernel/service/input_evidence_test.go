package service

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestEvidenceRequiresMatchingSuspend(t *testing.T) {
	scan := inputEvidenceScan{execID: "x"}
	start := func(epoch uint64) {
		scan.observe(&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "x", ExecEpoch: epoch}}})
	}
	suspend := func(id string, epoch uint64) {
		scan.observe(&v1.Event{Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{ExecId: id, ExecEpoch: epoch}}})
	}
	start(1)
	for attempt := uint64(1); attempt <= 2; attempt++ {
		scan.observe(&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "effect", DeliveryNo: attempt}}})
	}
	suspend("x", 1)
	start(2)
	if scan.facts.AttemptsWithoutPriorSuspend != 0 || scan.facts.Effects.DispatchedPending != 1 || scan.facts.Effects.ResumesWithPendingEffects != 1 {
		t.Fatal(scan.facts)
	}
	suspend("other", 2)
	suspend("x", 1)
	start(3)
	start(4)
	if scan.facts.AttemptsWithoutPriorSuspend != 2 {
		t.Fatal(scan.facts)
	}
}

func TestEvidenceTracksUnknownReconciliationAndOutputBlock(t *testing.T) {
	scan := inputEvidenceScan{execID: "x"}
	scan.observe(&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "x", ExecEpoch: 1}}})
	// 会话级定时声明不计入当前执行的效果统计。
	scan.observe(&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "sched:s1", Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE,
		Disclosure: &v1.EffectDispatched_Schedule{Schedule: &v1.ScheduleDisclosure{ScheduleId: "s1"}},
	}}})
	scan.observe(&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "eff_1"}}})
	scan.observe(&v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: "eff_out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "x", Reason: "moderation_blocked",
	}}})
	if got := scan.facts.Effects; got != (InputEffectEvidence{DispatchedPending: 1, FailedConfirmed: 1}) {
		t.Fatalf("after dispatch+block = %+v", got)
	}
	scan.observe(&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
		EffectId: "eff_1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
	}}})
	if got := scan.facts.Effects; got != (InputEffectEvidence{FailedConfirmed: 1, OutcomeUnknown: 1}) {
		t.Fatalf("after unknown = %+v", got)
	}
	// UNKNOWN 不再属于 pending，因此下一次启动不计入 ResumesWithPendingEffects。
	scan.observe(&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "x", ExecEpoch: 2}}})
	if scan.facts.Effects.ResumesWithPendingEffects != 0 {
		t.Fatalf("unknown effect counted as pending resume: %+v", scan.facts.Effects)
	}
	// 迟到证据收敛为 SUCCEEDED。
	scan.observe(&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
		EffectId: "eff_1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
	}}})
	if got := scan.facts.Effects; got != (InputEffectEvidence{Succeeded: 1, FailedConfirmed: 1}) {
		t.Fatalf("after reconcile = %+v", got)
	}
	// 迟到冲突证据将 SUCCEEDED 转为 CONFLICTED_REVIEW：Succeeded 减 1、ConflictedReview 加 1、不折叠进 OutcomeUnknown。
	scan.observe(&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
		EffectId: "eff_1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW,
	}}})
	if got := scan.facts.Effects; got != (InputEffectEvidence{FailedConfirmed: 1, ConflictedReview: 1}) {
		t.Fatalf("after conflicted_review = %+v", got)
	}
	// 同状态重复上报保持幂等，总账恒等无漂移。
	scan.observe(&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
		EffectId: "eff_1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW,
	}}})
	if got := scan.facts.Effects; got != (InputEffectEvidence{FailedConfirmed: 1, ConflictedReview: 1}) {
		t.Fatalf("after duplicate conflicted_review = %+v", got)
	}
	// CONFLICTED_REVIEW 不是 pending，下一次启动不计入 ResumesWithPendingEffects。
	scan.observe(&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "x", ExecEpoch: 3}}})
	if scan.facts.Effects.ResumesWithPendingEffects != 0 {
		t.Fatalf("conflicted_review counted as pending resume: %+v", scan.facts.Effects)
	}
}
