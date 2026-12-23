package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

var pj = protojson.MarshalOptions{UseProtoNames: true}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	excludeSuperseded := false
	switch r.URL.Query().Get("exclude_superseded") {
	case "", "false", "0":
	case "true", "1":
		excludeSuperseded = true
	default:
		s.fail(w, fmt.Errorf("%w: invalid exclude_superseded", service.ErrInvalid))
		return
	}
	after, err := parseUint(r.URL.Query().Get("after"))
	if err != nil {
		s.fail(w, err)
		return
	}
	limit, err := parseUint(r.URL.Query().Get("limit"))
	if err != nil {
		s.fail(w, err)
		return
	}
	const maxBatchSize = 256
	out := []json.RawMessage{}
	cursor := after
	for {
		// 页大小按公开事件计算，单批日志读取有界。limit 为 0 时沿用全量读取。
		batchSize := int(min(limit-uint64(len(out)), maxBatchSize))
		events, err := s.Service.Store.Log.Read(r.Context(), id, cursor, batchSize)
		if err != nil {
			s.fail(w, err)
			return
		}
		for _, e := range events {
			if excludeSuperseded && st.EventSuperseded(e) {
				continue
			}
			pub := feed.Public(e)
			if pub == nil {
				continue
			}
			b, err := pj.Marshal(pub)
			if err != nil {
				s.fail(w, err)
				return
			}
			out = append(out, b)
		}
		if limit == 0 || uint64(len(out)) == limit || len(events) < batchSize {
			break
		}
		cursor = events[len(events)-1].GetSeq()
	}
	res := map[string]any{"events": out}
	if len(st.SupersededExecs) > 0 {
		res["superseded_execs"] = slices.Sorted(maps.Keys(st.SupersededExecs))
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	view := query.Get("event_view")
	if view != "" && view != "interactions.v1" {
		s.fail(w, fmt.Errorf("%w: unknown event_view", service.ErrInvalid))
		return
	}
	cursor := query.Get("after")
	if h := r.Header.Get("Last-Event-ID"); h != "" {
		cursor = h
	}
	after, err := parseUint(cursor)
	if err != nil {
		s.fail(w, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		s.fail(w, errors.New("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	ctx := r.Context()
	// 令牌到期时断开，客户端带新令牌与 Last-Event-ID 重连（docs/guides/api.md）。
	if exp := principal(r).Expires; !exp.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, exp)
		defer cancel()
	}
	src := feed.Source{Log: s.Service.Store.Log, Live: s.Live, Deletions: s.Service.Deletions, Hub: s.Feeds}
	sink := sseSink{w: w, f: flusher}
	if view == "interactions.v1" {
		err = src.StreamInteractions(ctx, st, after, sink)
	} else {
		err = src.Stream(ctx, st, after, sink)
	}
	switch {
	case errors.Is(err, feed.ErrDeleted):
		fmt.Fprint(w, "event: session_deleted\ndata: {}\n\n")
	case errors.Is(err, context.DeadlineExceeded) && r.Context().Err() == nil:
		fmt.Fprint(w, "event: token_expired\ndata: {}\n\n")
	}
}

// sseSink 把事件流写成 SSE：已提交事件带 id（seq），供 Last-Event-ID 续传。
type sseSink struct {
	w io.Writer
	f http.Flusher
}

func (k sseSink) Event(e *v2.Event) error {
	b, err := pj.Marshal(e)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(k.w, "id: %d\nevent: event\ndata: %s\n\n", e.GetSeq(), b)
	return err
}

func (k sseSink) Delta(d live.Delta) error {
	if cancelled := d.Cancellation(); cancelled != nil {
		b, err := pj.Marshal(cancelled)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(k.w, "event: stream_cancelled\ndata: %s\n\n", b)
		return err
	}
	b, err := json.Marshal(d)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(k.w, "event: delta\ndata: %s\n\n", b)
	return err
}

func (k sseSink) Ping() error {
	_, err := fmt.Fprint(k.w, ": ping\n\n")
	return err
}

func (k sseSink) Flush() error {
	k.f.Flush()
	return nil
}
