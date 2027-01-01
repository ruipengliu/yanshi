package outbox_test

import (
	"crypto/rand"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
)

func FuzzTokenCodecAndCursor(f *testing.F) {
	key := make([]byte, 32)
	partKey := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		f.Fatal(err)
	}
	if _, err := rand.Read(partKey); err != nil {
		f.Fatal(err)
	}
	codec, err := outbox.NewTokenCodec(outbox.TokenConfig{
		ActiveKID:    "k1",
		Keys:         map[string][]byte{"k1": key},
		PartitionKey: partKey,
	})
	if err != nil {
		f.Fatal(err)
	}
	st := outbox.NewStreamState()
	req, err := (outbox.Request{BusinessLine: "bl", Limit: 50}).Normalize()
	if err != nil {
		f.Fatal(err)
	}
	handle := codec.Handle(req.BusinessLine, 0)
	validCursor := st.Encode(req, outbox.Position{Watermark: 10, Ordinal: 2})
	validToken := codec.Seal(handle, req, validCursor)

	seeds := []struct {
		token   string
		cursor  string
		altLine string
	}{
		{validToken, validCursor, "other"},
		{validToken[:len(validToken)-1], validCursor[:len(validCursor)-1], "bl"},
		{"k1.!!!", "bad.sig", "x"},
		{"unknown." + strings.SplitN(validToken, ".", 2)[1], "a.b", ""},
		{strings.Repeat("a", 9000), strings.Repeat("b", 5000), "line2"},
		{"", "", ""},
	}
	for _, s := range seeds {
		f.Add(s.token, s.cursor, s.altLine)
	}

	f.Fuzz(func(t *testing.T, token, cursorStr, altLine string) {
		if got, err := codec.Open(handle, req, token); err == nil {
			if got == "" {
				t.Fatalf("TokenCodec.Open returned empty cursor with nil error")
			}
			// 合法密文不得在篡改后的业务线或句柄下解开。
			if altLine != "" && altLine != req.BusinessLine {
				altReq, normErr := (outbox.Request{BusinessLine: altLine, Kinds: req.Kinds, Limit: req.Limit}).Normalize()
				if normErr == nil {
					if _, openErr := codec.Open(handle, altReq, token); openErr == nil {
						t.Fatalf("TokenCodec.Open accepted token under different business line %q", altLine)
					}
					altHandle := codec.Handle(altLine, 0)
					if altHandle != handle {
						if _, openErr := codec.Open(altHandle, req, token); openErr == nil {
							t.Fatalf("TokenCodec.Open accepted token under different handle")
						}
					}
				}
			}
		}

		checkReq := outbox.Request{
			BusinessLine: req.BusinessLine,
			Kinds:        req.Kinds,
			Limit:        req.Limit,
			After:        cursorStr,
		}
		_, _ = st.Start(checkReq)

		if altLine != "" && altLine != req.BusinessLine {
			if _, err := st.Start(outbox.Request{
				BusinessLine: altLine,
				Kinds:        req.Kinds,
				Limit:        req.Limit,
				After:        validCursor,
			}); err == nil {
				t.Fatalf("StreamState.Start accepted valid cursor for different business line %q", altLine)
			}
		}
	})
}
