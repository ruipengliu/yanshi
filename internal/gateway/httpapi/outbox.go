package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
)

func (s *Server) outboxRequest(w http.ResponseWriter, r *http.Request) (outbox.Request, bool) {
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return outbox.Request{}, false
	}
	q := r.URL.Query()
	if requested := q.Get("business_line"); requested != "" && requested != bl {
		s.fail(w, errForbidden)
		return outbox.Request{}, false
	}
	req := outbox.Request{BusinessLine: bl, After: q.Get("after")}
	var err error
	if q.Has("shard") {
		req.Shard, err = strconv.Atoi(q.Get("shard"))
		if err != nil {
			s.outboxError(w, outbox.ErrInvalid)
			return req, false
		}
	}
	if q.Has("limit") {
		req.Limit, err = strconv.Atoi(q.Get("limit"))
		if err != nil || req.Limit < 1 {
			s.outboxError(w, outbox.ErrInvalid)
			return req, false
		}
	}
	if q.Has("kinds") {
		for _, value := range q["kinds"] {
			for _, kind := range strings.Split(value, ",") {
				req.Kinds = append(req.Kinds, outbox.Kind(kind))
			}
		}
	}
	req, err = req.Normalize()
	if err != nil {
		s.outboxError(w, err)
		return req, false
	}
	if s.Outbox == nil {
		s.outboxError(w, errors.New("outbox_unavailable"))
		return req, false
	}
	return req, true
}

func (s *Server) outboxError(w http.ResponseWriter, err error) {
	var status int
	var body errorResponse
	switch {
	case errors.Is(err, outbox.ErrInvalid), errors.Is(err, outbox.ErrCursor):
		status, body.Code = http.StatusBadRequest, codeInvalidArgument
	case errors.Is(err, outbox.ErrScope):
		status, body.Code = http.StatusForbidden, codeForbidden
	case errors.Is(err, outbox.ErrShard):
		status, body.Code = http.StatusNotFound, codeNotFound
	case errors.Is(err, outbox.ErrFilter):
		status, body.Code, body.Reason = http.StatusConflict, codeConflict, reasonOutboxFilterChanged
	case errors.Is(err, outbox.ErrEpoch):
		status, body.Code, body.Reason = http.StatusGone, codeGone, reasonOutboxEpochChanged
	case errors.Is(err, outbox.ErrExpired):
		status, body.Code, body.Reason = http.StatusGone, codeGone, reasonOutboxCursorExpired
	default:
		// 数据库错误不回传 SQL 或参数，消费者只需知道本分片不可用。
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "outbox_unavailable", Code: codeOutboxUnavailable})
		return
	}
	body.Error = err.Error()
	writeJSON(w, status, body)
}
