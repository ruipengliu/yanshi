package jcs_test

import (
	"bytes"
	"testing"

	"github.com/ruipengliu/yanshi/api/jcs"
)

func FuzzCanonicalize(f *testing.F) {
	seeds := [][]byte{
		[]byte(`{}`),
		[]byte(`{"b":1,"a":[true,null,-0.0,"x\u0000"]}`),
		[]byte(`{"z":1e21,"a":-0,"b":"\u0041\n\t\"\\"}`),
		[]byte(`[1,2,3]`),
		[]byte(`"hello"`),
		[]byte(`{"dup":1,"dup":2}`),
		[]byte(`{"bad":"\ud800"}`),
		[]byte(`{trailing}`),
		[]byte(`{"num":9007199254740993}`),
		[]byte(``),
		{0xff, 0xfe},
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, raw []byte) {
		canon, err := jcs.Canonicalize(raw)
		if err != nil {
			if _, sumErr := jcs.ParamsSHA256(raw); sumErr == nil {
				t.Fatalf("ParamsSHA256 succeeded while Canonicalize failed: %v", err)
			}
			return
		}

		// 规范化输出必须满足幂等性。
		canon2, err := jcs.Canonicalize(canon)
		if err != nil {
			t.Fatalf("Canonicalize failed on canonical output %q: %v", canon, err)
		}
		if !bytes.Equal(canon, canon2) {
			t.Fatalf("Canonicalize is not idempotent: %q != %q", canon, canon2)
		}

		// 原始输入与规范化输入的摘要必须完全一致，且为 64 位小写十六进制。
		sum1, err := jcs.ParamsSHA256(raw)
		if err != nil {
			t.Fatalf("ParamsSHA256(raw) failed after Canonicalize succeeded: %v", err)
		}
		sum2, err := jcs.ParamsSHA256(canon)
		if err != nil {
			t.Fatalf("ParamsSHA256(canon) failed: %v", err)
		}
		if sum1 != sum2 {
			t.Fatalf("ParamsSHA256 mismatch: raw=%s canon=%s", sum1, sum2)
		}
		if len(sum1) != 64 {
			t.Fatalf("unexpected sha256 hex length %d: %q", len(sum1), sum1)
		}
		for i := range len(sum1) {
			c := sum1[i]
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				t.Fatalf("non-lowercase-hex char %q in digest %q", c, sum1)
			}
		}
	})
}
