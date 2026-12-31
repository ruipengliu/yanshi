package httpapi

import (
	"net/http"

	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

type targetSummary struct {
	BusinessLine string   `json:"business_line"`
	ID           string   `json:"id"`
	Version      string   `json:"version"`
	Default      bool     `json:"default,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	MaxRevisions uint64   `json:"max_revisions,omitempty"`
}

func (s *Server) listTargets(w http.ResponseWriter, r *http.Request) {
	if s.Targets == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "target registry is not configured", Code: codeNotImplemented})
		return
	}
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return
	}
	items := s.Targets.List(bl)
	out := make([]targetSummary, 0, len(items))
	for _, t := range items {
		out = append(out, targetView(t))
	}
	writeJSON(w, http.StatusOK, map[string]any{"targets": out})
}

func targetView(t *target.Target) targetSummary {
	return targetSummary{
		BusinessLine: t.BusinessLine,
		ID:           t.ID,
		Version:      t.Version,
		Default:      t.Default,
		Capabilities: t.Capabilities,
		MaxRevisions: t.MaxRevisions,
	}
}
