package httpapi

import (
	"net/http"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func (s *Server) inputStatus(w http.ResponseWriter, r *http.Request) {
	status, err := s.Service.InputStatus(owned(r), r.PathValue("id"), r.URL.Query().Get("input_id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	out := &v1.InputStatusResponse{
		Found:   status.Found,
		AsOfSeq: status.AsOfSeq,
	}
	if status.Found {
		out.InputId = status.InputID
		out.ExecId = status.ExecID
		out.EventId = status.EventID
		out.AcceptedSeq = status.AcceptedSeq
		out.AcceptanceKind = status.AcceptanceKind
		out.ExecStatus = string(status.ExecStatus)
		out.ExecEpoch = status.ExecEpoch
		out.Calls = &v1.InputCallEvidence{
			WritesWithoutResult:      clampUint32(status.Calls.WritesWithoutResult),
			WritesWithError:          clampUint32(status.Calls.WritesWithError),
			WritesBackgrounded:       clampUint32(status.Calls.WritesBackgrounded), //nolint:staticcheck // SA1019: wire compatibility with v1 clients
			ResumesWithPendingWrites: clampUint32(status.Calls.ResumesWithPendingWrites),
		}
		if status.SinceAcceptance != nil {
			out.SinceAcceptance = &v1.InputAcceptanceEvidence{
				AttemptsWithoutPriorSuspend: status.SinceAcceptance.AttemptsWithoutPriorSuspend,
				Calls: &v1.InputCallEvidence{
					WritesWithoutResult:      clampUint32(status.SinceAcceptance.Calls.WritesWithoutResult),
					WritesWithError:          clampUint32(status.SinceAcceptance.Calls.WritesWithError),
					WritesBackgrounded:       clampUint32(status.SinceAcceptance.Calls.WritesBackgrounded), //nolint:staticcheck // SA1019: wire compatibility with v1 clients
					ResumesWithPendingWrites: clampUint32(status.SinceAcceptance.Calls.ResumesWithPendingWrites),
				},
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}
