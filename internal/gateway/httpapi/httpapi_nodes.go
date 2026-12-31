package httpapi

import (
	"net/http"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
)

func (s *Server) listNodes(w http.ResponseWriter, r *http.Request) {
	if s.Nodes == nil {
		writeJSON(w, http.StatusOK, &v1.ListNodesResponse{})
		return
	}
	q := r.URL.Query()
	bl, eu, err := claim(principal(r), q.Get("business_line"), q.Get("end_user"))
	if err != nil {
		s.fail(w, err)
		return
	}
	nodes, err := s.Nodes.List(r.Context(), node.Scope{BusinessLine: bl, EndUser: eu})
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]*v1.NodeView, 0, len(nodes))
	for _, n := range nodes {
		caps := make([]string, 0, len(n.Capabilities))
		for _, c := range n.Capabilities {
			caps = append(caps, c.GetName())
		}
		out = append(out, &v1.NodeView{
			NodeId:       n.NodeID,
			Label:        n.Label,
			Kind:         n.Kind,
			HostApp:      n.HostApp,
			Online:       n.Online,
			Capabilities: caps,
		})
	}
	writeJSON(w, http.StatusOK, &v1.ListNodesResponse{Nodes: out})
}
