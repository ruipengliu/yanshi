package pg_test

import (
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

func FuzzSafeNotifyPayload(f *testing.F) {
	f.Add("ses_1", uint64(0), false)
	f.Add("ses_1", uint64(42), true)
	f.Add("", uint64(123), true)
	f.Add(strings.Repeat("a", 8500), uint64(1), true)
	f.Add(strings.Repeat("a", 8500), uint64(1), false)
	f.Add(strings.Repeat("中", 3000), uint64(9999999999999999999), true)
	f.Add("prefix:"+strings.Repeat("😀", 2100), uint64(7), true)
	f.Add(strings.Repeat("k", 7875)+":123", uint64(88), true)
	f.Add(string([]byte{0xff, 0xfe, 'a', ':'})+"12", uint64(5), false)
	f.Add(strings.Repeat(string([]byte{0xff}), 8000), uint64(18446744073709551615), true)

	f.Fuzz(func(t *testing.T, key string, seq uint64, withSeq bool) {
		sk := pg.SafeNotifyKey(key)
		if len(sk) >= pg.MaxNotifyPayloadBytes {
			t.Fatalf("SafeNotifyKey exceeded MaxNotifyPayloadBytes: len=%d", len(sk))
		}
		if utf8.ValidString(key) && !utf8.ValidString(sk) {
			t.Fatalf("SafeNotifyKey produced invalid UTF-8 for valid UTF-8 input")
		}

		payload := key
		if withSeq {
			seqStr := strconv.FormatUint(seq, 10)
			payload = key + ":" + seqStr
			sp := pg.SafeNotifyPayload(payload)
			if len(sp) >= pg.MaxNotifyPayloadBytes {
				t.Fatalf("SafeNotifyPayload exceeded MaxNotifyPayloadBytes: len=%d", len(sp))
			}
			if utf8.ValidString(payload) && !utf8.ValidString(sp) {
				t.Fatalf("SafeNotifyPayload produced invalid UTF-8 for valid UTF-8 input")
			}
			want := sk + ":" + seqStr
			if sp != want {
				t.Fatalf("SafeNotifyPayload key prefix mismatch: got len=%d, want len=%d", len(sp), len(want))
			}
			return
		}

		sp := pg.SafeNotifyPayload(payload)
		if len(sp) >= pg.MaxNotifyPayloadBytes {
			t.Fatalf("SafeNotifyPayload exceeded MaxNotifyPayloadBytes: len=%d", len(sp))
		}
		if utf8.ValidString(payload) && !utf8.ValidString(sp) {
			t.Fatalf("SafeNotifyPayload produced invalid UTF-8 for valid UTF-8 input")
		}
	})
}
