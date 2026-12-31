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
	if scan.facts.AttemptsWithoutPriorSuspend != 0 || scan.facts.Calls.WritesWithoutResult != 1 || scan.facts.Calls.ResumesWithPendingWrites != 1 {
		t.Fatal(scan.facts)
	}
	suspend("other", 2)
	suspend("x", 1)
	start(3)
	start(4)
	if scan.facts.AttemptsWithoutPriorSuspend != 2 || scan.facts.Calls.WritesBackgrounded != 0 {
		t.Fatal(scan.facts)
	}
}
