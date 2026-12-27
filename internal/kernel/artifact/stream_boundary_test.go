package artifact_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
)

// 到达上限后仍需确认 EOF。暂时读不到数据、传输失败和确知超限是三种不同结果。
func TestUploadRequiresConfirmedEnd(t *testing.T) {
	lost := errors.New("stream lost")
	for _, tc := range []struct {
		name string
		tail io.Reader
		want error
	}{
		{"complete", strings.NewReader(""), nil},
		{"failed", iotest.ErrReader(lost), lost},
		{"delayed_overflow", &pauseReader{next: strings.NewReader("4")}, artifact.ErrTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const sid = "ses_v1_000_000_stream"
			s := service(t, 3)
			meta, err := s.Put(t.Context(), sid, "a", "text/plain", io.MultiReader(strings.NewReader("123"), tc.tail))
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			entries, err := s.List(t.Context(), sid)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == nil && (meta == nil || meta.Size != 3 || len(entries) != 1) {
				t.Fatal("lost complete upload")
			}
			if tc.want != nil && (meta != nil || len(entries) != 0) {
				t.Fatal("incomplete upload became visible")
			}
		})
	}
}

type pauseReader struct {
	next   io.Reader
	paused bool
}

func (r *pauseReader) Read(b []byte) (int, error) {
	if !r.paused {
		r.paused = true
		return 0, nil
	}
	return r.next.Read(b)
}
