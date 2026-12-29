package server

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/spi"
)

// RawYAML captures an arbitrary YAML configuration subtree for deferred,
// strict provider-specific decoding.
type RawYAML struct {
	node *yaml.Node
}

// RawYAMLFromMap builds a RawYAML from a Go value (used for programmatic Profile defaults and tests).
func RawYAMLFromValue(v any) RawYAML {
	if v == nil {
		return RawYAML{}
	}
	data, err := yaml.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("server: invalid default config value: %v", err))
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		panic(fmt.Sprintf("server: invalid default YAML: %v", err))
	}
	if doc.Kind == yaml.DocumentNode && len(doc.Content) == 1 {
		return RawYAML{node: doc.Content[0]}
	}
	return RawYAML{node: &doc}
}

// UnmarshalYAML implements yaml.Unmarshaler.
func (r *RawYAML) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Kind == 0 || (value.Kind == yaml.ScalarNode && value.Tag == "!!null") {
		r.node = nil
		return nil
	}
	r.node = cloneYAMLNode(value)
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (r RawYAML) MarshalYAML() (any, error) {
	if r.IsZero() {
		return nil, nil
	}
	return cloneYAMLNode(r.node), nil
}

// IsZero reports whether the configuration block was omitted or null.
func (r RawYAML) IsZero() bool {
	return r.node == nil || r.node.Kind == 0 || (r.node.Kind == yaml.ScalarNode && r.node.Tag == "!!null")
}

// AsRawConfig wraps the YAML node as an spi.RawConfig that enforces strict
// KnownFields decoding, sanitized error formatting, and fail-closed ${ENV_VAR} expansion.
func (r RawYAML) AsRawConfig() spi.RawConfig {
	if r.IsZero() {
		return spi.EmptyRawConfig()
	}
	snapshot := cloneYAMLNode(r.node)
	return spi.NewRawConfig(func(dst any) error {
		expanded := cloneYAMLNode(snapshot)
		if err := expandYAMLNodeEnv(expanded); err != nil {
			return err
		}
		var buf bytes.Buffer
		enc := yaml.NewEncoder(&buf)
		if err := enc.Encode(expanded); err != nil {
			return errors.New("invalid strategy config YAML")
		}
		if err := enc.Close(); err != nil {
			return errors.New("invalid strategy config YAML")
		}
		dec := yaml.NewDecoder(bytes.NewReader(buf.Bytes()))
		dec.KnownFields(true)
		if err := dec.Decode(dst); err != nil && !errors.Is(err, io.EOF) {
			return formatSanitizedYAMLError(err)
		}
		return nil
	}, false)
}

func cloneYAMLNode(n *yaml.Node) *yaml.Node {
	if n == nil {
		return nil
	}
	cp := *n
	if len(n.Content) > 0 {
		cp.Content = make([]*yaml.Node, len(n.Content))
		for i, child := range n.Content {
			cp.Content[i] = cloneYAMLNode(child)
		}
	}
	return &cp
}

func expandYAMLNodeEnv(n *yaml.Node) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.ScalarNode && (n.Tag == "" || n.Tag == "!!str") {
		expanded, err := expandStrictEnv(n.Value)
		if err != nil {
			return err
		}
		n.Value = expanded
		return nil
	}
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			// Only expand values, never mapping keys.
			if err := expandYAMLNodeEnv(n.Content[i+1]); err != nil {
				return err
			}
		}
		return nil
	}
	for _, child := range n.Content {
		if err := expandYAMLNodeEnv(child); err != nil {
			return err
		}
	}
	return nil
}

var (
	yamlFieldNotFoundRe = regexp.MustCompile(`^line (\d+): field ([^ ]+) not found in type `)
	yamlTypeMismatchRe  = regexp.MustCompile(`^line (\d+): cannot unmarshal .+ into (.+)$`)
	yamlSyntaxLineRe    = regexp.MustCompile(`line (\d+):`)
	strictEnvNameRe     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// formatSanitizedYAMLError returns structured line/field errors without echoing
// raw values, filesystem paths, or secret material.
func formatSanitizedYAMLError(err error) error {
	var typeErr *yaml.TypeError
	if errors.As(err, &typeErr) && len(typeErr.Errors) > 0 {
		parts := make([]string, 0, min(len(typeErr.Errors), 4))
		for _, msg := range typeErr.Errors {
			if len(parts) == 4 {
				parts = append(parts, "...")
				break
			}
			switch {
			case yamlFieldNotFoundRe.MatchString(msg):
				m := yamlFieldNotFoundRe.FindStringSubmatch(msg)
				parts = append(parts, fmt.Sprintf("line %s: unknown field %q", m[1], m[2]))
			case yamlTypeMismatchRe.MatchString(msg):
				m := yamlTypeMismatchRe.FindStringSubmatch(msg)
				parts = append(parts, fmt.Sprintf("line %s: type mismatch (expected %s)", m[1], strings.TrimSpace(m[2])))
			default:
				if m := yamlSyntaxLineRe.FindStringSubmatch(msg); len(m) == 2 {
					parts = append(parts, fmt.Sprintf("line %s: invalid value", m[1]))
				} else {
					parts = append(parts, "invalid field or type")
				}
			}
		}
		return fmt.Errorf("invalid config YAML: %s", strings.Join(parts, "; "))
	}
	if m := yamlSyntaxLineRe.FindStringSubmatch(err.Error()); len(m) == 2 {
		return fmt.Errorf("invalid config YAML at line %s: syntax error", m[1])
	}
	return errors.New("invalid config YAML; check syntax, field names and types")
}

// expandStrictEnv expands ${ENV_VAR} references ($$ escapes a literal $).
// Unset or invalid variable names fail closed without leaking variable values.
func expandStrictEnv(raw string) (string, error) {
	if !strings.ContainsRune(raw, '$') {
		return raw, nil
	}
	var out strings.Builder
	out.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '$' {
			out.WriteByte(raw[i])
			continue
		}
		if i+1 < len(raw) && raw[i+1] == '$' {
			out.WriteByte('$')
			i++
			continue
		}
		if i+1 >= len(raw) || raw[i+1] != '{' {
			out.WriteByte('$')
			continue
		}
		end := strings.IndexByte(raw[i+2:], '}')
		if end < 0 {
			return "", errors.New("unclosed ${ENV_VAR} placeholder")
		}
		name := raw[i+2 : i+2+end]
		if !strictEnvNameRe.MatchString(name) {
			return "", fmt.Errorf("invalid environment variable name %q", name)
		}
		val, ok := os.LookupEnv(name)
		if !ok {
			return "", fmt.Errorf("environment variable %s is not set", name)
		}
		out.WriteString(val)
		i += 2 + end
	}
	return out.String(), nil
}
