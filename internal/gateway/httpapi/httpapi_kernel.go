package httpapi

import (
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

type targetSummary struct {
	BusinessLine          string   `json:"business_line"`
	ID                    string   `json:"id"`
	Version               string   `json:"version"`
	Default               bool     `json:"default,omitempty"`
	AllowedModels         []string `json:"allowed_models,omitempty"`
	AllowedRealtimeModels []string `json:"allowed_realtime_models,omitempty"`
	Capabilities          []string `json:"capabilities,omitempty"`
	MaxRevisions          uint64   `json:"max_revisions,omitempty"`
	CallSupported         bool     `json:"call_supported"`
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
		BusinessLine:          t.BusinessLine,
		ID:                    t.ID,
		Version:               t.Version,
		Default:               t.Default,
		AllowedModels:         t.AllowedModels,
		AllowedRealtimeModels: t.AllowedRealtimeModels,
		Capabilities:          t.Capabilities,
		MaxRevisions:          t.MaxRevisions,
		CallSupported:         t.Call != nil && t.Call.PrepareURL != "",
	}
}

type dataGrantView struct {
	ID        string     `json:"id"`
	FromLine  string     `json:"from_line"`
	ToLine    string     `json:"to_line"`
	EndUser   string     `json:"end_user"`
	Scopes    []string   `json:"scopes"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

func viewDataGrant(g *grant.Grant) dataGrantView {
	scopes := make([]string, len(g.Scopes))
	for i, sc := range g.Scopes {
		scopes[i] = string(sc)
	}
	v := dataGrantView{
		ID:        g.ID,
		FromLine:  g.From,
		ToLine:    g.To,
		EndUser:   g.EndUser,
		Scopes:    scopes,
		CreatedAt: g.CreatedAt,
	}
	if !g.ExpiresAt.IsZero() {
		t := g.ExpiresAt
		v.ExpiresAt = &t
	}
	if !g.RevokedAt.IsZero() {
		t := g.RevokedAt
		v.RevokedAt = &t
	}
	return v
}

func (s *Server) listDataGrants(w http.ResponseWriter, r *http.Request) {
	if s.Grants == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "grants are not configured", Code: codeNotImplemented})
		return
	}
	q := r.URL.Query()
	bl, eu, err := claim(principal(r), q.Get("business_line"), q.Get("end_user"))
	if err != nil {
		s.fail(w, err)
		return
	}
	items, err := s.Grants.List(r.Context(), bl, eu)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]dataGrantView, 0, len(items))
	for _, g := range items {
		out = append(out, viewDataGrant(g))
	}
	writeJSON(w, http.StatusOK, map[string]any{"grants": out})
}

func (s *Server) createDataGrant(w http.ResponseWriter, r *http.Request) {
	if s.Grants == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "grants are not configured", Code: codeNotImplemented})
		return
	}
	var req struct {
		BusinessLine string     `json:"business_line"`
		EndUser      string     `json:"end_user"`
		ToLine       string     `json:"to_line"`
		Scopes       []string   `json:"scopes"`
		ExpiresAt    *time.Time `json:"expires_at"`
	}
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	bl, eu, err := claim(principal(r), req.BusinessLine, req.EndUser)
	if err != nil {
		s.fail(w, err)
		return
	}
	var exp time.Time
	if req.ExpiresAt != nil {
		exp = *req.ExpiresAt
	}
	scopes := make([]grant.Scope, len(req.Scopes))
	for i, sc := range req.Scopes {
		scopes[i] = grant.Scope(sc)
	}
	g, err := s.Grants.Create(r.Context(), eu, bl, req.ToLine, scopes, exp)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, viewDataGrant(g))
}

func (s *Server) revokeDataGrant(w http.ResponseWriter, r *http.Request) {
	if s.Grants == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "grants are not configured", Code: codeNotImplemented})
		return
	}
	q := r.URL.Query()
	bl, eu, err := claim(principal(r), q.Get("business_line"), q.Get("end_user"))
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := s.Grants.Revoke(r.Context(), bl, eu, r.PathValue("id")); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
