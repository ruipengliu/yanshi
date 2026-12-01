package commandconfig

import (
	"fmt"
	"strings"
)

// Pairs 收集可重复的 K=V 参数。
type Pairs map[string]string

func (h *Pairs) String() string {
	if h == nil {
		return ""
	}
	parts := make([]string, 0, len(*h))
	for k, v := range *h {
		parts = append(parts, k+"="+v)
	}
	return strings.Join(parts, ",")
}

func (h *Pairs) Set(s string) error {
	k, v, ok := strings.Cut(s, "=")
	k = strings.TrimSpace(k)
	if !ok || k == "" {
		return fmt.Errorf("want K=V, got %q", s)
	}
	if *h == nil {
		*h = map[string]string{}
	}
	(*h)[k] = v
	return nil
}
