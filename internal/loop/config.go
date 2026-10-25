package loop

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,23}$`)
var varRE = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// LoadDir 加载显式登记；不存在的目录表示没有外部循环。凭证只从环境变量注入，不写进配置。
func LoadDir(dir string) ([]Server, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	var out []Server
	seen := map[string]bool{}
	for _, file := range files {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		var server Server
		d := yaml.NewDecoder(bytes.NewReader(b))
		d.KnownFields(true)
		if err := d.Decode(&server); err != nil {
			return nil, fmt.Errorf("%s: invalid loop registration", file)
		}
		if err := server.validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		if seen[server.Name] {
			return nil, fmt.Errorf("%s: loop registered twice", file)
		}
		seen[server.Name] = true
		out = append(out, server)
	}
	return out, nil
}

func (s *Server) validate() error {
	u, err := url.Parse(s.URL)
	if !nameRE.MatchString(s.Name) || s.BusinessLine == "" || err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" {
		return fmt.Errorf("name, business_line and an http(s) url without embedded credentials are required")
	}
	if !s.DataPolicyAccepted {
		return fmt.Errorf("data_policy_accepted must confirm context retention and deletion obligations")
	}
	if s.Timeout < 0 {
		return fmt.Errorf("timeout must be positive")
	}
	if s.Timeout == 0 {
		s.Timeout = 30 * time.Second
	}
	for key, value := range s.Headers {
		missing := false
		s.Headers[key] = varRE.ReplaceAllStringFunc(value, func(v string) string {
			v = os.Getenv(varRE.FindStringSubmatch(v)[1])
			missing = missing || v == ""
			return v
		})
		if missing || http.CanonicalHeaderKey(key) == "" || strings.ContainsAny(key, "\r\n:") || strings.ContainsAny(s.Headers[key], "\r\n") {
			return fmt.Errorf("invalid header or missing environment variable")
		}
	}
	return nil
}
