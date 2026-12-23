package httpapi

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

const (
	executionCheckRoute = "POST /v2/internal/effects/check-execution"
	checkProtobuf       = "application/x-protobuf"
	checkJSON           = "application/json"
)

// 明确指定的媒体类型优先于通配符。未指定响应偏好时沿用请求编码。
func wantsCheckProtobuf(accept []string, content string) bool {
	weights := map[string]float64{}
	for _, line := range accept {
		for part := range strings.SplitSeq(line, ",") {
			media, params, err := mime.ParseMediaType(part)
			if err != nil {
				continue
			}
			q := 1.0
			if raw, ok := params["q"]; ok {
				q, err = strconv.ParseFloat(raw, 64)
				if err != nil || !(q >= 0 && q <= 1) {
					continue
				}
			}
			weights[media] = max(q, weights[media])
		}
	}
	weight := func(media string) float64 {
		if q, ok := weights[media]; ok {
			return q
		}
		if q, ok := weights["application/*"]; ok {
			return q
		}
		return weights["*/*"]
	}
	pb, js := weight(checkProtobuf), weight(checkJSON)
	if pb != js {
		return pb > js
	}
	if q, ok := weights[checkProtobuf]; ok {
		return q > 0
	}
	return content == checkProtobuf
}

func (s *Server) checkExecution(w http.ResponseWriter, r *http.Request) {
	p := principal(r)
	if !p.Unrestricted && !p.Service() {
		s.fail(w, errForbidden)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		s.fail(w, service.ErrInvalid)
		return
	}
	content := r.Header.Get("Content-Type")
	if content != "" {
		content, _, err = mime.ParseMediaType(content)
		if err != nil {
			s.fail(w, service.ErrInvalid)
			return
		}
	}
	decodeCheck := v2.DecodeExecutionCheckRequestJSON
	if content == checkProtobuf {
		decodeCheck = v2.DecodeExecutionCheckRequestProto
	}
	req, err := decodeCheck(raw)
	if err != nil {
		s.fail(w, service.ErrInvalid)
		return
	}
	// v1 HTTP 以业务线服务令牌或无限制内部主体为身份边界。
	// 适配器级隔离须由 mTLS 或认证令牌声明提供 ReceiverID。
	resp, err := s.Service.CheckExecution(r.Context(), req, service.ExecutionCaller{
		Kind: service.CallerAdapter, BusinessLine: p.BusinessLine, Unrestricted: p.Unrestricted,
	})
	if err != nil {
		// 服务层仅将无法作出权威裁决的故障作为错误返回。避免混合策略错误被映射成 403。
		s.fail(w, errors.Join(shard.ErrUnavailable, err))
		return
	}
	responseType, marshal := checkJSON, protojson.Marshal
	if wantsCheckProtobuf(r.Header.Values("Accept"), content) {
		responseType, marshal = checkProtobuf, proto.Marshal
	}
	body, err := marshal(resp)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", responseType)
	_, _ = w.Write(body)
}
