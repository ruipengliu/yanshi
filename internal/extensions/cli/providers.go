package cli

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/openaicompat"
)

var builtinGuardedProviders = []string{"bench", "openai", "anthropic", "gemini", "ollama", "local"}

// Providers 是 -providers 加载的额外 OpenAI 兼容提供商；零值只使用内置提供商。
type Providers struct {
	path    string
	entries []providerConfig
}

type providerConfig struct {
	Name           string            `yaml:"name"`
	BaseURL        string            `yaml:"base_url"`
	RealtimeURL    string            `yaml:"realtime_url"`
	APIKeyEnv      *string           `yaml:"api_key_env"`
	Headers        map[string]string `yaml:"headers"`
	EffortSuffixes map[string]string `yaml:"effort_suffixes"`
	Concurrency    *int              `yaml:"concurrency"`
	MinBackground  *int              `yaml:"min_background"`
	RPS            *float64          `yaml:"rps"`
	Timeout        *time.Duration    `yaml:"timeout"`

	key string
}

// LoadProviders 严格读取单份 YAML。path 为空时沿用内置提供商的环境变量配置。
func LoadProviders(path string) (Providers, error) {
	if path == "" {
		return Providers{}, nil
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return Providers{}, err
	}
	providers, err := decodeProviders(content)
	if err != nil {
		return Providers{}, fmt.Errorf("%s: %w", path, err)
	}
	return Providers{path: path, entries: providers}, nil
}

// ParseProviders 严格解码内存中的 YAML 提供商定义，供通用 ConfigSource 与热更新使用。
func ParseProviders(content []byte) (Providers, error) {
	if len(bytes.TrimSpace(content)) == 0 {
		return Providers{}, nil
	}
	providers, err := decodeProviders(content)
	if err != nil {
		return Providers{}, err
	}
	return Providers{entries: providers}, nil
}

func decodeProviders(content []byte) ([]providerConfig, error) {
	// 先分出每条登记，使严格解码的错误可以带上提供商名。
	var file struct {
		Providers []yaml.Node `yaml:"providers"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(content))
	dec.KnownFields(true)
	if err := dec.Decode(&file); err != nil {
		return nil, safeProvidersYAMLError(err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, safeProvidersYAMLError(err)
		}
		return nil, errors.New("expected one YAML document")
	}
	seen := make(map[string]bool, len(file.Providers))
	var providers []providerConfig
	for i, entry := range file.Providers {
		p, err := decodeProvider(&entry)
		if err != nil {
			if p.Name == "" {
				return nil, fmt.Errorf("provider #%d: %w", i+1, err)
			}
			return nil, fmt.Errorf("provider %q: %w", p.Name, err)
		}
		if err := p.validate(); err != nil {
			return nil, fmt.Errorf("provider %q: %w", p.Name, err)
		}
		if seen[p.Name] {
			return nil, fmt.Errorf("provider %q: duplicate name", p.Name)
		}
		seen[p.Name] = true
		providers = append(providers, p)
	}
	return providers, nil
}

var (
	yamlLine         = regexp.MustCompile(`^(?:yaml: )?line ([0-9]+):`)
	yamlUnknownField = regexp.MustCompile(`^line [0-9]+: field ([a-zA-Z_][a-zA-Z_0-9-]*) not found in type `)
	yamlFieldName    = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9-]*$`)
)

func safeProvidersYAMLError(err error) error {
	detail := err.Error()
	var types *yaml.TypeError
	if errors.As(err, &types) && len(types.Errors) > 0 {
		detail = types.Errors[0]
	}
	line := "1"
	if match := yamlLine.FindStringSubmatch(detail); match != nil {
		line = match[1]
	}
	if match := yamlUnknownField.FindStringSubmatch(detail); match != nil {
		return fmt.Errorf("line %s: unknown field %s", line, match[1])
	}
	return fmt.Errorf("line %s: invalid YAML for field providers", line)
}

func decodeProvider(entry *yaml.Node) (providerConfig, error) {
	var p providerConfig
	if entry.Kind != yaml.MappingNode {
		return p, fmt.Errorf("line %d: providers entry must be a mapping", entry.Line)
	}
	// 按字段解码以使用原始行号。yaml.v3 的错误可以回显标量，所以只报告字段与位置。
	fields := map[string]any{
		"name": &p.Name, "base_url": &p.BaseURL, "realtime_url": &p.RealtimeURL, "api_key_env": &p.APIKeyEnv,
		"headers": &p.Headers, "effort_suffixes": &p.EffortSuffixes,
		"concurrency": &p.Concurrency, "min_background": &p.MinBackground, "rps": &p.RPS, "timeout": &p.Timeout,
	}
	seen := make(map[string]bool, len(fields))
	for i := 0; i < len(entry.Content); i += 2 {
		key, value := entry.Content[i], entry.Content[i+1]
		if key.Tag != "!!str" || !yamlFieldName.MatchString(key.Value) {
			return p, fmt.Errorf("line %d: invalid provider field name", key.Line)
		}
		dest, known := fields[key.Value]
		if !known {
			return p, fmt.Errorf("line %d: unknown field %s", key.Line, key.Value)
		}
		if seen[key.Value] {
			return p, fmt.Errorf("line %d: duplicate field %s", key.Line, key.Value)
		}
		seen[key.Value] = true
		if err := value.Decode(dest); err != nil {
			return p, fmt.Errorf("line %d: invalid value for field %s", value.Line, key.Value)
		}
		if key.Value == "api_key_env" && (p.APIKeyEnv == nil || *p.APIKeyEnv == "") {
			return p, fmt.Errorf("line %d: api_key_env must be a nonempty environment variable name", key.Line)
		}
	}
	return p, nil
}

func (p *providerConfig) validate() error {
	if p.Name == "" || strings.ContainsAny(p.Name, "/:") || strings.ContainsFunc(p.Name, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return errors.New("name must be nonempty and contain no whitespace, control characters, '/' or ':'")
	}
	if isBuiltinProvider(p.Name) {
		return errors.New("name is reserved for a built-in provider")
	}
	u, err := url.Parse(p.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return errors.New("base_url must be a valid http(s) URL")
	}
	if p.RealtimeURL != "" {
		ru, err := url.Parse(p.RealtimeURL)
		if err != nil || (ru.Scheme != "ws" && ru.Scheme != "wss" && ru.Scheme != "http" && ru.Scheme != "https") || ru.Hostname() == "" {
			return errors.New("realtime_url must be a valid ws(s) or http(s) URL")
		}
	}
	if p.APIKeyEnv != nil {
		p.key = os.Getenv(*p.APIKeyEnv)
		if p.key == "" {
			return fmt.Errorf("api_key_env %q is unset or empty", *p.APIKeyEnv)
		}
	}
	seenHeaders := make(map[string]bool, len(p.Headers))
	for name := range p.Headers {
		folded := strings.ToLower(name)
		switch folded {
		case "authorization", "content-type", "accept", "content-length", "host":
			return fmt.Errorf("headers: reserved header %q", name)
		}
		if seenHeaders[folded] {
			return fmt.Errorf("headers: duplicate header %q (case-insensitive)", folded)
		}
		seenHeaders[folded] = true
	}
	switch {
	case p.Concurrency != nil && *p.Concurrency < 0:
		return errors.New("concurrency must be a non-negative integer")
	case p.MinBackground != nil && *p.MinBackground < 0:
		return errors.New("min_background must be a non-negative integer")
	case p.RPS != nil && (*p.RPS < 0 || math.IsNaN(*p.RPS) || math.IsInf(*p.RPS, 0)):
		return errors.New("rps must be a finite non-negative number")
	case p.Timeout != nil && *p.Timeout < 0:
		return errors.New("timeout must be non-negative")
	}
	return nil
}

func isBuiltinProvider(name string) bool {
	return slices.Contains(builtinGuardedProviders, name) || name == "echo" || name == "script" || name == "codex"
}

// IsBuiltinModelRef 报告模型引用是否使用内置提供商。
func IsBuiltinModelRef(ref string) bool {
	name, _, err := model.SplitRef(ref)
	return err == nil && isBuiltinProvider(name)
}

// GuardedNames 包含所有可使用 -model-limit 的名字，即使内置提供商未配置凭据。
func (p Providers) GuardedNames() []string {
	names := slices.Clone(builtinGuardedProviders)
	for _, entry := range p.entries {
		names = append(names, entry.Name)
	}
	return names
}

// HasCustomModel 报告引用是否指向配置文件声明的提供商。
func (p Providers) HasCustomModel(ref string) bool {
	_, ok := p.CustomModelBase(ref)
	return ok
}

// CustomModelBase 返回自定义引用的计价回退键。未识别的后缀仍是模型 ID 的一部分。
func (p Providers) CustomModelBase(ref string) (string, bool) {
	name, id, err := model.SplitRef(ref)
	if err != nil {
		return "", false
	}
	for _, entry := range p.entries {
		if entry.Name == name {
			base, _ := openaicompat.SplitEffortWithSuffixes(id, entry.EffortSuffixes)
			if base == id {
				return ref, true
			}
			return name + "/" + base, true
		}
	}
	return "", false
}
