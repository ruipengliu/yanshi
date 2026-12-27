package deploytest

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func (r *moveReport) setPhase(phase string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.phase = phase
	r.timings.SetPhase(phase)
}

func (r *moveReport) requestPhase() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.phase
}

// 响应体只在内存中用于错误分类。保留开始时的阶段，避免把切换前发出的请求归到恢复期。
func (r *moveReport) recordHTTP(phase, method string, status int, raw []byte, duration time.Duration) {
	switch method {
	case "GET", "POST", "DELETE":
	default:
		method = "other"
	}
	key := phase + "/" + method + "/" + strconv.Itoa(status)
	if status == 503 {
		var body struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(raw, &body)
		switch body.Code {
		case "shard_unavailable", "interaction_index_not_ready", "input_index_not_ready", "overloaded", "unavailable":
			key += "/" + body.Code
		default:
			key += "/other"
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.HTTP == nil {
		r.HTTP = make(map[string]pgtest.Timing)
	}
	row := r.HTTP[key]
	row.Count++
	row.MaxUS = max(row.MaxUS, duration.Microseconds())
	r.HTTP[key] = row
}

func TestMoveDiagnosticsRespectPhaseAndPrivacy(t *testing.T) {
	const marker = "private-drill-fixture"
	r := new(moveReport)
	r.setPhase("copy")
	phase := r.requestPhase()
	r.setPhase("freeze")
	r.recordHTTP(phase, "GET", 503, []byte(`{"code":"shard_unavailable","error":"`+marker+`"}`), 30*time.Millisecond)
	r.recordHTTP(r.requestPhase(), "POST", 503, []byte(`{"code":"`+marker+`"}`), time.Second)
	if r.HTTP["copy/GET/503/shard_unavailable"] != (pgtest.Timing{Count: 1, MaxUS: 30000}) || r.HTTP["freeze/POST/503/other"].Count != 1 {
		t.Fatal("request diagnostics did not preserve the start phase and status")
	}
	raw, err := json.Marshal(r)
	if err != nil || strings.Contains(string(raw), marker) {
		t.Fatal("unsafe drill diagnostics")
	}
}
