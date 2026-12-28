package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func executePlan(root string, p plan, dryRun bool) error {
	run := func(env []string, name string, args ...string) error {
		fmt.Printf("→ %s %s\n", name, strings.Join(args, " "))
		if dryRun {
			return nil
		}
		cmd := exec.Command(name, args...) //nolint:gosec // G204: internal fixed commands with arg slice
		cmd.Dir = root
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if len(env) > 0 {
			cmd.Env = append(os.Environ(), env...)
		}
		return cmd.Run()
	}

	if p.docsOnly {
		return run(nil, "go", "run", "./scripts/docrefs")
	}
	if p.needLintGo {
		if err := run(nil, "make", "lint-go"); err != nil {
			return err
		}
	}
	if p.needBufLint {
		gopathBytes, err := exec.Command("go", "env", "GOPATH").Output()
		if err != nil {
			return err
		}
		gobin := filepath.Join(strings.TrimSpace(string(gopathBytes)), "bin")
		if err := run([]string{"PATH=" + gobin + string(os.PathListSeparator) + os.Getenv("PATH")}, "buf", "lint"); err != nil {
			return err
		}
	}
	if p.needWeb {
		if err := run(nil, "make", "web"); err != nil {
			return err
		}
		if err := run(nil, "sh", "-c", "cd sdk/web && pnpm lint"); err != nil {
			return err
		}
	}
	if p.needPython {
		if err := run(nil, "sh", "-c", "cd sdk/python && uv run pytest"); err != nil {
			return err
		}
	}
	if p.needObservability {
		if err := run(nil, "make", "check-observability"); err != nil {
			return err
		}
	}

	if p.needPG || p.needS3 || p.needDocker {
		wasRunning := false
		if !dryRun {
			out, err := exec.Command("docker", "compose", "ps", "--status", "running", "-q").Output()
			wasRunning = err == nil && strings.TrimSpace(string(out)) != ""
		}
		if !wasRunning && os.Getenv("KEEP_DEPS") != "1" {
			defer func() {
				fmt.Println("→ docker compose down")
				if dryRun {
					return
				}
				cmd := exec.Command("docker", "compose", "down")
				cmd.Dir = root
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				_ = cmd.Run()
			}()
		}
		if err := run(nil, "docker", "compose", "up", "-d", "--wait"); err != nil {
			return err
		}
		if p.needDocker {
			if err := run(nil, "sh", "-c", "docker image inspect python:3.12-slim >/dev/null 2>&1 || docker pull -q python:3.12-slim"); err != nil {
				return err
			}
		}
	}

	testEnv := []string{
		"YANSHI_TEST_PG=" + boolValue(p.needPG, defaultPGDSN),
		"YANSHI_TEST_S3=" + boolValue(p.needS3, defaultS3Addr),
		"YANSHI_TEST_DOCKER=" + boolValue(p.needDocker, "1"),
		"YANSHI_TEST_NODE=" + boolValue(p.needNode, "1"),
	}
	overlapSim := p.needSim && !p.simPGOnly && len(p.racePkgs) >= 4 && !dryRun
	var simBuf bytes.Buffer
	var simCmd *exec.Cmd
	if overlapSim {
		fmt.Printf("→ GOMAXPROCS=2 GOGC=400 go test -skip %s ./internal/testkit/sim (parallel with race)\n", simPGRegex)
		simCmd = exec.Command("go", "test", "-skip", simPGRegex, "./internal/testkit/sim")
		simCmd.Dir = root
		simCmd.Env = append(os.Environ(), "YANSHI_TEST_PG=", "GOMAXPROCS=2", "GOGC=400")
		simCmd.Stdout = &simBuf
		simCmd.Stderr = &simBuf
		if err := simCmd.Start(); err != nil {
			return err
		}
	}
	var raceErr error
	if len(p.racePkgs) > 0 {
		args := append([]string{"test", "-p", "6", "-race"}, p.racePkgs...)
		raceErr = run(testEnv, "go", args...)
	}
	if overlapSim {
		simErr := simCmd.Wait()
		_, _ = os.Stdout.Write(simBuf.Bytes())
		if err := errors.Join(raceErr, simErr); err != nil {
			return err
		}
	} else if raceErr != nil {
		return raceErr
	}
	if p.e2eWebOnly && !p.e2eFull {
		webEnv := []string{
			"YANSHI_TEST_PG=",
			"YANSHI_TEST_S3=",
			"YANSHI_TEST_DOCKER=",
			"YANSHI_TEST_NODE=1",
		}
		if err := run(webEnv, "go", "test", "-race", "./internal/testkit/e2e", "-run", "^Test(WebSDK|Console)"); err != nil {
			return err
		}
	}
	if p.needSim {
		simEnv := append([]string{"GOGC=400"}, testEnv...)
		if p.simPGOnly {
			if err := run(simEnv, "go", "test", "-parallel", "28", "./internal/testkit/sim", "-run", simPGRegex); err != nil {
				return err
			}
		} else if overlapSim {
			if err := run(simEnv, "go", "test", "-parallel", "16", "./internal/testkit/sim", "-run", simPGRegex); err != nil {
				return err
			}
			if err := run(testEnv, "go", "test", "-race", "./internal/testkit/sim", "-run", simDetRegex); err != nil {
				return err
			}
		} else {
			if err := run(simEnv, "go", "test", "-parallel", "28", "./internal/testkit/sim"); err != nil {
				return err
			}
			if err := run(testEnv, "go", "test", "-race", "./internal/testkit/sim", "-run", simDetRegex); err != nil {
				return err
			}
		}
	}
	return nil
}

func boolValue(ok bool, v string) string {
	if ok {
		return v
	}
	return ""
}
