package httpapi

import (
	"net/http"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func inputEffectEvidence(e service.InputEffectEvidence) *v1.InputEffectEvidence {
	return &v1.InputEffectEvidence{
		DispatchedPending:         proto.Uint32(clampUint32(e.DispatchedPending)),
		Succeeded:                 proto.Uint32(clampUint32(e.Succeeded)),
		FailedConfirmed:           proto.Uint32(clampUint32(e.FailedConfirmed)),
		OutcomeUnknown:            proto.Uint32(clampUint32(e.OutcomeUnknown)),
		ConflictedReview:          proto.Uint32(clampUint32(e.ConflictedReview)),
		ResumesWithPendingEffects: proto.Uint32(clampUint32(e.ResumesWithPendingEffects)),
	}
}

func (s *Server) inputStatus(w http.ResponseWriter, r *http.Request) {
	status, err := s.Service.InputStatus(owned(r), r.PathValue("id"), r.URL.Query().Get("input_id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	out := &v1.InputStatusResponse{
		Found:   proto.Bool(status.Found),
		AsOfSeq: proto.Uint64(status.AsOfSeq),
	}
	if status.Found {
		out.InputId = proto.String(status.InputID)
		out.ExecId = proto.String(status.ExecID)
		out.EventId = proto.String(status.EventID)
		out.AcceptedSeq = proto.Uint64(status.AcceptedSeq)
		out.AcceptanceKind = proto.String(status.AcceptanceKind)
		out.ExecStatus = proto.String(string(status.ExecStatus))
		out.ExecEpoch = proto.Uint64(status.ExecEpoch)
		out.Effects = inputEffectEvidence(status.Effects)
		if status.SinceAcceptance != nil {
			out.SinceAcceptance = &v1.InputAcceptanceEvidence{
				AttemptsWithoutPriorSuspend: proto.Uint32(status.SinceAcceptance.AttemptsWithoutPriorSuspend),
				Effects:                     inputEffectEvidence(status.SinceAcceptance.Effects),
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}
