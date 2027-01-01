package httpapi

import (
	"net/http"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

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
		out.Calls = &v1.InputCallEvidence{
			WritesWithoutResult:      proto.Uint32(clampUint32(status.Calls.WritesWithoutResult)),
			WritesWithError:          proto.Uint32(clampUint32(status.Calls.WritesWithError)),
			ResumesWithPendingWrites: proto.Uint32(clampUint32(status.Calls.ResumesWithPendingWrites)),
		}
		if status.SinceAcceptance != nil {
			out.SinceAcceptance = &v1.InputAcceptanceEvidence{
				AttemptsWithoutPriorSuspend: proto.Uint32(status.SinceAcceptance.AttemptsWithoutPriorSuspend),
				Calls: &v1.InputCallEvidence{
					WritesWithoutResult:      proto.Uint32(clampUint32(status.SinceAcceptance.Calls.WritesWithoutResult)),
					WritesWithError:          proto.Uint32(clampUint32(status.SinceAcceptance.Calls.WritesWithError)),
					ResumesWithPendingWrites: proto.Uint32(clampUint32(status.SinceAcceptance.Calls.ResumesWithPendingWrites)),
				},
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}
