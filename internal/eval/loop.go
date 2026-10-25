package eval

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"

	"google.golang.org/protobuf/encoding/protojson"
	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/loop"
	"yanshi/internal/model"
)

// startLoop 是评测用的参考外部循环：不保存上下文副本，状态仅由平台在下一步带回。
// 使用与内置循环相同的模型与指令，效果断言因而可以直接比较。
func startLoop(provider model.Provider, agents *agentdef.Registry) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
		var q v1.LoopStepRequest
		if err != nil || protojson.Unmarshal(body, &q) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		def, err := agents.Get(q.GetAgent())
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if q.GetTurn() > 1 && string(q.GetState()) != fmt.Sprint(q.GetTurn()-1) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		req, err := loop.ModelRequest(&q, def.Model)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		resp, err := provider.Generate(r.Context(), req, nil)
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		b, err := protojson.Marshal(&v1.LoopStepResponse{Content: resp.Content, ToolCalls: resp.ToolCalls, State: []byte(fmt.Sprint(q.GetTurn()))})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	}))
}
