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

var outboxErrors = []errorRule{
	{outbox.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{outbox.ErrCursor, http.StatusBadRequest, codeInvalidArgument, ""},
	{outbox.ErrScope, http.StatusForbidden, codeForbidden, ""},
	{outbox.ErrShard, http.StatusNotFound, codeNotFound, ""},
	{outbox.ErrFilter, http.StatusConflict, codeConflict, reasonOutboxFilterChanged},
	{outbox.ErrEpoch, http.StatusGone, codeGone, reasonOutboxEpochChanged},
	{outbox.ErrExpired, http.StatusGone, codeGone, reasonOutboxCursorExpired},
}

func (s *Server) outboxError(w http.ResponseWriter, err error) {
	status, body := classifyError(err, outboxErrors)
	if status == http.StatusInternalServerError {
		w.Header().Set("Retry-After", "1")
		status, body = http.StatusServiceUnavailable, errorResponse{Error: "outbox_unavailable", Code: codeOutboxUnavailable}
	}
	writeJSON(w, status, body)
}
