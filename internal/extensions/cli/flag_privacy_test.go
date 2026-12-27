package cli_test

import (
	"bytes"
	"flag"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
)

func TestCredentialsStayPrivateWithExplicitOverrides(t *testing.T) {
	t.Setenv("YANSHI_KEY", "")
	t.Setenv("YANSHI_TOKEN", "private-token")
	t.Setenv("YANSHI_SANDBOX_HTTP_URL", "https://example.invalid/private-endpoint")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "private-token"},
		{[]string{"-token", "explicit"}, "explicit"},
		{[]string{"-token="}, ""},
	} {
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		var help bytes.Buffer
		fs.SetOutput(&help)
		tf := cli.AddTokenFlags(fs)
		cli.AddSandboxFlags(fs)
		if err := fs.Parse(tc.args); err != nil {
			t.Fatal(err)
		}
		fs.PrintDefaults()
		if strings.Contains(help.String(), "private-") {
			t.Errorf("PrintDefaults exposed an inherited setting")
		}
		source, _, err := tf.Source("line", "user")
		if err != nil || (source == nil) != (tc.want == "") {
			t.Fatalf("unexpected token source, err=%v", err)
		}
		if source != nil {
			got, err := source(t.Context())
			if got != tc.want || err != nil {
				t.Fatal("token precedence changed")
			}
		}
	}
}
