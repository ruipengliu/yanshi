package httpapi

import (
	"net/http"

	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func (s *Server) inputStatus(w http.ResponseWriter, r *http.Request) {
	status, err := s.Service.InputStatus(owned(r), r.PathValue("id"), r.URL.Query().Get("input_id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	out := struct {
		Found   bool   `json:"found"`
		AsOfSeq uint64 `json:"as_of_seq,string"`
		*inputStatusHit
	}{Found: status.Found, AsOfSeq: status.AsOfSeq}
	if status.Found {
		out.inputStatusHit = &inputStatusHit{
			InputID:         status.InputID,
			ExecID:          status.ExecID,
			EventID:         status.EventID,
			AcceptedSeq:     status.AcceptedSeq,
			AcceptanceKind:  status.AcceptanceKind,
			ExecStatus:      string(status.ExecStatus),
			ExecEpoch:       status.ExecEpoch,
			Calls:           status.Calls,
			SinceAcceptance: status.SinceAcceptance,
		}
	}
	writeJSON(w, http.StatusOK, out)
}

type inputStatusHit struct {
	InputID         string                           `json:"input_id"`
	ExecID          string                           `json:"exec_id"`
	EventID         string                           `json:"event_id"`
	AcceptedSeq     uint64                           `json:"accepted_seq,string"`
	AcceptanceKind  string                           `json:"acceptance_kind"`
	ExecStatus      string                           `json:"exec_status"`
	ExecEpoch       uint64                           `json:"exec_epoch"`
	Calls           service.InputCallEvidence        `json:"calls"`
	SinceAcceptance *service.InputAcceptanceEvidence `json:"since_acceptance,omitempty"`
}
