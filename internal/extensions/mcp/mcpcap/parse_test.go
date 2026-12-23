package mcpcap

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseServer(t *testing.T) {
	t.Setenv("YANSHI_PARSE_TEST_TOKEN", "secret")
	for _, input := range []string{
		"name: transcript\nbusiness_line: eval\nurl: http://localhost/mcp\nheaders:\n  Authorization: ${YANSHI_PARSE_TEST_TOKEN}\nacks: false\ncite_captures: true\ntools:\n  no_approval: [file_changes]\n",
		`{"name":"transcript","business_line":"eval","url":"http://localhost/mcp","headers":{"Authorization":"${YANSHI_PARSE_TEST_TOKEN}"},"acks":true,"cite_captures":true,"tools":{"no_approval":["file_changes"]}}`,
	} {
		got, err := ParseServer([]byte(input))
		if err != nil {
			t.Fatal(err)
		}
		if got.Name != "transcript" || got.BusinessLine != "eval" || got.Timeout != 30*time.Second || got.Headers["Authorization"] != "secret" || !got.CiteCaptures || len(got.Tools.NoApproval) != 1 || got.Tools.NoApproval[0] != "file_changes" {
			t.Fatalf("registration: %+v", got)
		}
	}
	for _, input := range []string{
		"[", "name: Bad", "name: x\nbusiness_line: eval\nurl: file:///tmp/x",
		"name: x\nbusiness_line: eval\nurl: http://localhost\ntools:\n  allow: ['[']",
		"name: x\nbusiness_line: eval\nurl: http://localhost\nheaders:\n  Token: ${YANSHI_PARSE_TEST_MISSING}",
	} {
		t.Setenv("YANSHI_PARSE_TEST_MISSING", "")
		if _, err := ParseServer([]byte(input)); err == nil {
			t.Fatalf("accepted %q", input)
		}
	}
	got, err := ParseServer([]byte(`{"name":"transcript","business_line":"eval","url":"http://localhost/mcp","timeout":"12s"}`))
	if err != nil || got.Timeout != 12*time.Second {
		t.Fatalf("timeout: %v %v", got.Timeout, err)
	}
}

func TestParseTaintGatedGlobs(t *testing.T) {
	const registration = "name: crm\nbusiness_line: eval\nurl: http://localhost/mcp\ntools:\n  taint_gated: "
	got, err := ParseServer([]byte(registration + "\n    - \"create_*\"\n    - \"update_?\""))
	if err != nil {
		t.Fatal(err)
	}
	if globs := got.Tools.TaintGated; len(globs) != 2 || globs[0] != "create_*" || globs[1] != "update_?" {
		t.Fatalf("taint_gated = %v", globs)
	}
	if _, err := ParseServer([]byte(registration + "\n    - \"[\"")); err == nil || !strings.Contains(err.Error(), "bad tool pattern") {
		t.Fatalf("invalid taint_gated glob: %v", err)
	}
}

func TestLoadDirExpandsMCPURL(t *testing.T) {
	t.Setenv("YANSHI_TEST_MCP_ORIGIN", "https://internal.example")
	t.Setenv("YANSHI_TEST_MCP_BAD_ORIGIN", "https://bad host/x")
	t.Setenv("YANSHI_TEST_MCP_EMPTY", "")
	for _, tc := range []struct {
		name, input, want, problem string
	}{
		{name: "expanded", input: "${YANSHI_TEST_MCP_ORIGIN}/mcp", want: "https://internal.example/mcp"},
		{name: "missing", input: "${YANSHI_TEST_MCP_ORIGIN}/${YANSHI_TEST_MCP_UNSET}", problem: "YANSHI_TEST_MCP_UNSET"},
		{name: "empty", input: "${YANSHI_TEST_MCP_ORIGIN}/${YANSHI_TEST_MCP_EMPTY}", problem: "YANSHI_TEST_MCP_EMPTY"},
		{name: "invalid expanded host", input: "${YANSHI_TEST_MCP_BAD_ORIGIN}", problem: "YANSHI_TEST_MCP_BAD_ORIGIN"},
		{name: "unchanged static host validation", input: "https://bad host/x", want: "https://bad host/x"},
		{name: "literal", input: "https://literal.example/mcp", want: "https://literal.example/mcp"},
		{name: "original URL validation", input: "${YANSHI_TEST_MCP_ORIGIN}/mcp", problem: "http(s) url"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "original URL validation" {
				t.Setenv("YANSHI_TEST_MCP_ORIGIN", "file:///private")
			}
			dir := t.TempDir()
			file := filepath.Join(dir, "mcp.yaml")
			input := "name: crm\nbusiness_line: demo\nurl: '" + tc.input + "'\n"
			if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := LoadDir(dir)
			if tc.problem != "" {
				if err == nil || !strings.Contains(err.Error(), tc.problem) || !strings.Contains(err.Error(), file) || (strings.Contains(err.Error(), "internal.example") || strings.Contains(err.Error(), "bad host")) {
					t.Fatalf("LoadDir error = %v, want %q and the file path without expanded values", err, tc.problem)
				}
				return
			}
			if err != nil || len(got) != 1 || got[0].URL != tc.want {
				t.Fatalf("LoadDir = %+v, %v, want URL %q", got, err, tc.want)
			}
		})
	}
}
