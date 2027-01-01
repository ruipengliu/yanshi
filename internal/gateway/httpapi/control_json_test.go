package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func TestControlContract(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/control/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fixtures); err != nil {
		t.Fatal(err)
	}
	for key, msg := range map[string]proto.Message{
		"audit": &v1.ListEventsResponse{}, "targets": &v1.ListTargetsResponse{},
		"session": &v1.GetSessionResponse{}, "events": &v1.ListEventsResponse{},
		"miss": &v1.InputStatusResponse{}, "hit": &v1.InputStatusResponse{}, "error": &v1.ErrorResponse{},
	} {
		t.Run(key, func(t *testing.T) {
			if err := protojson.Unmarshal(fixtures[key], msg); err != nil {
				t.Fatal(err)
			}
			if key == "miss" {
				// 即便上游误填命中证据，也不允许在未命中响应里泄漏。
				msg.(*v1.InputStatusResponse).ExecId = proto.String("stale")
			}
			w := httptest.NewRecorder()
			writeJSON(w, http.StatusOK, msg)
			if w.Code != http.StatusOK || !reflect.DeepEqual(jsonValue(t, w.Body.Bytes()), jsonValue(t, fixtures[key])) {
				t.Fatalf("wire shape mismatch for %s", key)
			}
		})
	}
}

func jsonValue(t *testing.T, data []byte) any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil || !json.Valid(data) {
		t.Fatalf("invalid JSON: %v", err)
	}
	return v
}

func TestControlEncodingFailsClosed(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(old)
	for _, msg := range []proto.Message{
		&v1.GetSessionResponse{SessionId: "sentinel\xff"},
		&v1.ScheduleView{Input: "sentinel", DueAt: &timestamppb.Timestamp{Seconds: math.MaxInt64}},
		&v1.ListEventsResponse{Events: []*v1.Event{{SessionId: "sentinel\xff"}}},
		(*v1.ErrorResponse)(nil),
	} {
		logs.Reset()
		w := httptest.NewRecorder()
		writeJSON(w, http.StatusCreated, msg)
		if w.Code != 500 || strings.TrimSpace(w.Body.String()) != `{"error":"request failed","code":"internal"}` ||
			!strings.Contains(logs.String(), `"err_code":"control_json_encode"`) || strings.Contains(logs.String(), "sentinel") {
			t.Fatal("encoding failure must return a sanitized 500 and log only a controlled classification")
		}
	}
}

func TestStrictControlRequests(t *testing.T) {
	for _, tc := range []struct {
		body  string
		valid bool
	}{
		{`{}`, true}, {`null`, true}, {"", true}, {"{\"reason\":\"ok\"} \n\t", true},
		{`{} null`, false}, {`{}x`, false}, {`null {}`, false}, {`{"extra":1}`, false},
		{`{"Reason":"x"}`, false}, {`{"reason":"a","reason":"b"}`, false}, {"{}\u00a0", false},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
		r.ContentLength = -1
		err := decode(r, &v1.CloseSessionRequest{})
		if tc.valid && err != nil || !tc.valid && !errors.Is(err, service.ErrInvalid) {
			t.Errorf("unexpected decode result for %q: %v", tc.body, err)
		}
	}
	for _, body := range []string{`null`, `{"version":"1"}x`, `{"version":"18446744073709551616"}`, `{"version":1.5}`, `{"version":-1}`, `{"version":"1","unknown":1}`, `{"response":{"k":1}}`, `{"response_id":"r1"}`} {
		if err := decodeObject([]byte(body), &v1.RespondInteractionRequest{}); !errors.Is(err, service.ErrInvalid) {
			t.Errorf("unexpected interaction decode result for %q", body)
		}
	}
	const inline = `eyAiYW5zd2VyIiA6IFt0cnVlLCAxXSB9`
	const wantInline = `{ "answer" : [true, 1] }`
	for _, version := range []string{`18446744073709551615`, `"18446744073709551615"`} {
		body := `{"version":` + version + `,"response":"` + inline + `"}`
		var req v1.RespondInteractionRequest
		if err := decodeObject([]byte(body), &req); err != nil || req.GetVersion() != math.MaxUint64 || string(req.Response) != wantInline {
			t.Fatalf("inline bytes or version changed: err=%v version=%d response=%q", err, req.GetVersion(), req.Response)
		}
	}
}
