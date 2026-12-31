package cli_test

import (
	"bytes"
	"flag"
	"os"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
)

func TestPrivateStringHidesEnvDefaultAndAllowsOverrides(t *testing.T) {
	t.Setenv("YANSHI_SECRET_TEST", "private-token")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "private-token"},
		{[]string{"-secret", "explicit"}, "explicit"},
		{[]string{"-secret="}, ""},
	} {
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		var help bytes.Buffer
		fs.SetOutput(&help)
		val := cli.PrivateString(fs, "secret", os.Getenv("YANSHI_SECRET_TEST"), "sensitive setting")
		if err := fs.Parse(tc.args); err != nil {
			t.Fatal(err)
		}
		fs.PrintDefaults()
		if strings.Contains(help.String(), "private-") {
			t.Errorf("PrintDefaults exposed an inherited setting")
		}
		if *val != tc.want {
			t.Fatalf("got %q, want %q", *val, tc.want)
		}
	}
}
