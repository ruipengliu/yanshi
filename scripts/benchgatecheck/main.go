// benchgatecheck 运行 go test -json 并按 (package, test) 显式校验门禁执行结果：
// 任何必需测试零命中、被 Skip、未 Pass 或子测被 Skip 一律失败，防止静默绿灯。
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

type testEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

type requiredTarget struct {
	pkg  string
	test string
}

type requiredFlags []requiredTarget

func (r *requiredFlags) String() string { return "" }

func (r *requiredFlags) Set(v string) error {
	pkg, test, ok := strings.Cut(v, "=")
	if !ok || strings.TrimSpace(pkg) == "" || strings.TrimSpace(test) == "" {
		return fmt.Errorf("invalid -require %q (want pkg=TestName)", v)
	}
	*r = append(*r, requiredTarget{pkg: strings.TrimSpace(pkg), test: strings.TrimSpace(test)})
	return nil
}

type testState struct {
	ran     bool
	passed  bool
	failed  bool
	skipped bool
}

func verifyJSONStream(r io.Reader, out io.Writer, required []requiredTarget) error {
	return verifyJSONStreamWithBench(r, out, required, false)
}

func verifyJSONStreamWithBench(r io.Reader, out io.Writer, required []requiredTarget, requireBench bool) error {
	states := make(map[requiredTarget]*testState)
	var skippedSubtests []string
	benchMatched := false

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for sc.Scan() {
		line := sc.Bytes()
		var ev testEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			if out != nil {
				_, _ = fmt.Fprintln(out, string(line))
			}
			continue
		}
		if ev.Action == "output" {
			if out != nil {
				_, _ = io.WriteString(out, ev.Output)
			}
			if strings.HasPrefix(strings.TrimSpace(ev.Output), "Benchmark") {
				benchMatched = true
			}
		}
		if ev.Package == "" || ev.Test == "" {
			continue
		}
		key := requiredTarget{pkg: ev.Package, test: ev.Test}
		st := states[key]
		if st == nil {
			st = &testState{}
			states[key] = st
		}
		switch ev.Action {
		case "run":
			st.ran = true
		case "pass":
			st.passed = true
		case "fail":
			st.failed = true
		case "skip":
			st.skipped = true
			for _, req := range required {
				if req.pkg == ev.Package && strings.HasPrefix(ev.Test, req.test+"/") {
					skippedSubtests = append(skippedSubtests, fmt.Sprintf("%s %s", ev.Package, ev.Test))
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("scan go test -json: %w", err)
	}

	var errs []string
	for _, req := range required {
		st := states[req]
		switch {
		case st == nil || !st.ran:
			errs = append(errs, fmt.Sprintf("missing required test: %s %s (0 runs)", req.pkg, req.test))
		case st.skipped:
			errs = append(errs, fmt.Sprintf("required test was skipped: %s %s", req.pkg, req.test))
		case st.failed || !st.passed:
			errs = append(errs, fmt.Sprintf("required test did not pass: %s %s", req.pkg, req.test))
		}
	}
	for _, sub := range skippedSubtests {
		errs = append(errs, fmt.Sprintf("subtest of required gate was skipped: %s", sub))
	}
	if requireBench && !benchMatched {
		errs = append(errs, "benchmark flag set but zero benchmarks ran")
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func hasFlag(args []string, name string) bool {
	for _, a := range args {
		if a == name || strings.HasPrefix(a, name+"=") {
			return true
		}
	}
	return false
}

func main() {
	var required requiredFlags
	flag.Var(&required, "require", "required package=TestName (repeatable)")
	flag.Parse()
	args := flag.Args()
	if len(required) == 0 || len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: benchgatecheck -require pkg=TestName [--] <go test args...>")
		os.Exit(2)
	}
	cmdArgs := []string{"test", "-json"}
	if !hasFlag(args, "-count") {
		cmdArgs = append(cmdArgs, "-count=1")
	}
	cmdArgs = append(cmdArgs, args...)
	requireBench := hasFlag(args, "-bench")
	cmd := exec.Command("go", cmdArgs...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchgatecheck:", err)
		os.Exit(2)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "benchgatecheck:", err)
		os.Exit(2)
	}
	verifyErr := verifyJSONStreamWithBench(stdout, os.Stdout, required, requireBench)
	waitErr := cmd.Wait()
	if verifyErr != nil {
		fmt.Fprintln(os.Stderr, "benchgatecheck:", verifyErr)
	}
	if waitErr != nil {
		fmt.Fprintln(os.Stderr, "benchgatecheck: go test failed:", waitErr)
		os.Exit(1)
	}
	if verifyErr != nil {
		os.Exit(1)
	}
}
