// Package jcs 为参数绑定校验原始 JSON，并生成 RFC 8785 规范化字节。
package jcs

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// Canonicalize 拒绝重复键、非法 Unicode 和会在双精度转换时丢失十进制精度的裸数。
func Canonicalize(raw []byte) ([]byte, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("invalid UTF-8")
	}
	p := parser{raw: raw, dec: json.NewDecoder(bytes.NewReader(raw))}
	p.dec.UseNumber()
	v, err := p.value()
	if err != nil {
		return nil, err
	}
	if _, err := p.dec.Token(); err != io.EOF {
		return nil, errors.New("trailing JSON data")
	}
	return appendValue(nil, v), nil
}

// ParamsSHA256 返回规范化 JSON 的 SHA-256（小写十六进制）。
func ParamsSHA256(raw []byte) (string, error) {
	canonical, err := Canonicalize(raw)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(canonical)
	return hex.EncodeToString(digest[:]), nil
}

type parser struct {
	raw []byte
	dec *json.Decoder
}

type canonicalNumber string

type member struct {
	key   string
	units []uint16
	value any
}

func (p parser) token() (json.Token, error) {
	start := p.dec.InputOffset()
	token, err := p.dec.Token()
	if _, ok := token.(string); ok && err == nil {
		raw := p.raw[start:p.dec.InputOffset()]
		raw = raw[bytes.IndexByte(raw, '"'):]
		if !validSurrogates(raw) {
			return nil, errors.New("unpaired Unicode surrogate")
		}
	}
	return token, err
}

func (p parser) value() (any, error) {
	tok, err := p.token()
	if err != nil {
		return nil, err
	}
	switch tok {
	case json.Delim('{'):
		return p.object()
	case json.Delim('['):
		var array []any
		for p.dec.More() {
			value, err := p.value()
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		_, err := p.dec.Token()
		return array, err
	}
	if n, ok := tok.(json.Number); ok {
		return normalizeNumber(string(n))
	}
	return tok, nil
}

func (p parser) object() ([]member, error) {
	var object []member
	seen := map[string]bool{}
	for p.dec.More() {
		tok, err := p.token()
		if err != nil {
			return nil, err
		}
		key := tok.(string)
		if seen[key] {
			return nil, errors.New("duplicate object key")
		}
		seen[key] = true
		value, err := p.value()
		if err != nil {
			return nil, err
		}
		object = append(object, member{key, utf16.Encode([]rune(key)), value})
	}
	if _, err := p.dec.Token(); err != nil {
		return nil, err
	}
	slices.SortFunc(object, func(a, b member) int { return slices.Compare(a.units, b.units) })
	return object, nil
}

// encoding/json 已校验转义语法，但会把未配对的代理码元替换为 U+FFFD。
func validSurrogates(raw []byte) bool {
	for i := 1; i < len(raw)-1; i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		unit, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		switch {
		case 0xDC00 <= unit && unit <= 0xDFFF:
			return false
		case 0xD800 <= unit && unit <= 0xDBFF:
			if i+6 >= len(raw)-1 || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, _ := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if low < 0xDC00 || low > 0xDFFF {
				return false
			}
			i += 6
		}
	}
	return true
}

func normalizeNumber(raw string) (canonicalNumber, error) {
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.Abs(f) > 9007199254740991 {
		return "", errors.New("number outside safe range")
	}
	if f == 0 {
		f = 0 // ECMAScript 将负零序列化为 0。
	}
	// encoding/json 使用 Ryu 最短往返表示及 ECMAScript 的指数格式。
	b, err := json.Marshal(f)
	if err != nil {
		return "", err
	}
	canonical := canonicalNumber(b)
	gotDigits, gotScale, err := decimalParts(raw)
	wantDigits, wantScale, _ := decimalParts(string(canonical))
	if err != nil || gotDigits != wantDigits || gotScale != wantScale {
		return "", errors.New("number loses decimal precision")
	}
	return canonical, nil
}

// decimalParts 去除不改变十进制值的前后缀，使 1.00e-3 与 0.001 可直接比较。
func decimalParts(token string) (digits string, scale int, err error) {
	mantissa, exponent, _ := strings.Cut(strings.ToLower(token), "e")
	unsigned := strings.TrimPrefix(mantissa, "-")
	whole, fraction, _ := strings.Cut(unsigned, ".")
	digits = strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return "", 0, nil
	}
	trimmed := strings.TrimRight(digits, "0")
	if exponent != "" {
		scale, err = strconv.Atoi(exponent)
	}
	scale += len(digits) - len(trimmed) - len(fraction)
	if strings.HasPrefix(mantissa, "-") {
		trimmed = "-" + trimmed
	}
	return trimmed, scale, err
}

func appendValue(dst []byte, v any) []byte {
	switch x := v.(type) {
	case string:
		return appendQuoted(dst, x)
	case canonicalNumber:
		return append(dst, x...)
	case bool:
		return strconv.AppendBool(dst, x)
	case []any:
		dst = append(dst, '[')
		for i, child := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendValue(dst, child)
		}
		return append(dst, ']')
	case []member:
		dst = append(dst, '{')
		for i, m := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendQuoted(dst, m.key)
			dst = appendValue(append(dst, ':'), m.value)
		}
		return append(dst, '}')
	default:
		return append(dst, "null"...)
	}
}

func appendQuoted(dst []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	dst = append(dst, '"')
	for i := range len(s) {
		c := s[i]
		switch c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\r':
			dst = append(dst, '\\', 'r')
		default:
			if c < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			} else {
				dst = append(dst, c)
			}
		}
	}
	return append(dst, '"')
}
