package kernel

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// Only clients that explicitly accept NDJSON receive drafts; wildcards, invalid q-values, and similar media types do not enable streaming.
func acceptsDrafts(headers []string) bool {
	for _, header := range headers {
		for entry := range strings.SplitSeq(header, ",") {
			kind, params, err := mime.ParseMediaType(entry)
			if err != nil || kind != ContentTypeNDJSON {
				continue
			}
			if quality, ok := params["q"]; ok {
				q, err := strconv.ParseFloat(quality, 64)
				if err != nil || !(q > 0 && q <= 1) {
					continue
				}
			}
			return true
		}
	}
	return false
}

// All deltas and the single final frame share the response byte budget. The first failure is irreversible;
// even if the callback ignores a SendDelta error, it cannot publish success afterward. The mutex protects
// both write boundaries and callback exit.
type draftWriter struct {
	mu        sync.Mutex
	ctx       context.Context
	out       http.ResponseWriter
	enabled   bool
	started   bool
	closed    bool
	remaining int
	err       error
}

var errResponseLimit = errors.New("decision exceeds response limit")

func (d *draftWriter) SendDelta(text, reasoning string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case d.closed:
		return errors.New("draft stream closed")
	case d.err != nil:
		return d.err
	case !d.enabled || (text == "" && reasoning == ""):
		return nil
	case len(text) > d.remaining || len(reasoning) > d.remaining-len(text):
		d.err = errResponseLimit
	default:
		d.err = d.write(&v1.DecideStreamLine{Line: &v1.DecideStreamLine_Delta{Delta: &v1.DraftDelta{Text: text, Reasoning: reasoning}}})
	}
	return d.err
}

func (d *draftWriter) write(frame *v1.DecideStreamLine) error {
	if err := d.ctx.Err(); err != nil {
		return err
	}
	b, err := protojson.Marshal(frame)
	if err != nil {
		return errors.New("invalid draft")
	}
	if len(b) >= d.remaining {
		return errResponseLimit
	}
	d.remaining -= len(b) + 1
	if !d.started {
		d.out.Header().Set("Content-Type", ContentTypeNDJSON)
		d.out.WriteHeader(http.StatusOK)
		d.started = true
	}
	n, err := d.out.Write(append(b, '\n'))
	if err != nil {
		return err
	}
	if n != len(b)+1 {
		return io.ErrShortWrite
	}
	err = http.NewResponseController(d.out).Flush()
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func (d *draftWriter) invoke(decide StreamingDeciderFunc, req *v1.DecideRequest) (*v1.Proposal, error) {
	defer func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
	}()
	return decide(d.ctx, req, d)
}
