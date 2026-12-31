package httpapi

import (
	"net/http"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

func (s *Server) listTargets(w http.ResponseWriter, r *http.Request) {
	if s.Targets == nil {
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("target registry is not configured", codeNotImplemented, ""))
		return
	}
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return
	}
	items := s.Targets.List(bl)
	out := make([]*v1.TargetView, 0, len(items))
	for _, t := range items {
		out = append(out, targetView(t))
	}
	writeJSON(w, http.StatusOK, &v1.ListTargetsResponse{Targets: out})
}

func targetView(t *target.Target) *v1.TargetView {
	return &v1.TargetView{
		BusinessLine: t.BusinessLine,
		Id:           t.ID,
		Version:      t.Version,
		Default:      t.Default,
		Capabilities: t.Capabilities,
		MaxRevisions: t.MaxRevisions,
	}
}
