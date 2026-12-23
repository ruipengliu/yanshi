// Package configenv 提供配置文件的环境变量展开。
package configenv

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

var namePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ExpandURL 展开原始 URL 中的 ${NAME}；替换值不再展开，错误也不包含它们。
func ExpandURL(raw string, getenv func(string) string) (string, error) {
	if !strings.Contains(raw, "${") {
		return raw, nil
	}
	var expanded strings.Builder
	var names []string
	for {
		prefix, rest, found := strings.Cut(raw, "${")
		expanded.WriteString(prefix)
		if !found {
			break
		}
		name, tail, closed := strings.Cut(rest, "}")
		if !closed || !namePattern.MatchString(name) {
			return "", fmt.Errorf("invalid URL environment reference: want ${NAME}")
		}
		value := getenv(name)
		if value == "" {
			return "", fmt.Errorf("URL environment variable %s is unset or empty", name)
		}
		expanded.WriteString(value)
		names = append(names, name)
		raw = tail
	}
	result := expanded.String()
	u, err := url.Parse(result)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return "", fmt.Errorf("http(s) url required after expanding URL environment variables %s", strings.Join(names, ", "))
	}
	return result, nil
}
