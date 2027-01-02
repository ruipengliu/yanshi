package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

func TestDoctorLocalProfileLiveOfflineAndJSON(t *testing.T) {
	reg := newDefaultServerRegistry()
	app := server.NewApp(reg)

	// 1. Default local profile (live): memory storage + fs blob.
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "yanshi.yaml")
	cfgYAML := `
version: 1
profile: local
strategies:
  blob:
    provider: fs
    config:
      dir: "` + filepath.ToSlash(filepath.Join(tmpDir, "blobs")) + `"
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	app.SetOutput(&stdout, &stderr)
	if err := app.Run(t.Context(), []string{"doctor", "-config", cfgPath, "-json"}); err != nil {
		t.Fatalf("doctor live -json failed: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
	}
	var report server.DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal doctor JSON: %v\nraw=%s", err, stdout.String())
	}
	if !report.OK || report.Failed != 0 || report.Offline || report.Profile != "local" {
		t.Fatalf("unexpected live doctor report: %+v", report)
	}

	// 2. Offline mode skips storage live checks and produces human-readable summary.
	stdout.Reset()
	stderr.Reset()
	if err := app.Run(t.Context(), []string{"doctor", "-config", cfgPath, "-offline"}); err != nil {
		t.Fatalf("doctor -offline failed: %v\nstdout=%s", err, stdout.String())
	}
	if !strings.Contains(stdout.String(), "[SKIP]") || !strings.Contains(stdout.String(), "storage.backend") {
		t.Fatalf("expected skipped storage check in offline output:\n%s", stdout.String())
	}
}

func TestDoctorFailsClosedOnBadBlobPathAndPreflight(t *testing.T) {
	reg := newDefaultServerRegistry()
	app := server.NewApp(reg)
	tmpDir := t.TempDir()

	// Blob dir points to a regular file -> live blob probe fails closed.
	badFile := filepath.Join(tmpDir, "blob-file")
	if err := os.WriteFile(badFile, []byte("not-a-dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(tmpDir, "bad-blob.yaml")
	if err := os.WriteFile(cfgPath, []byte(`
version: 1
profile: local
strategies:
  blob:
    provider: fs
    config:
      dir: "`+filepath.ToSlash(badFile)+`"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	app.SetOutput(&stdout, &stderr)
	err := app.Run(t.Context(), []string{"doctor", "-config", cfgPath, "-json"})
	if err == nil {
		t.Fatalf("expected doctor failure on non-directory blob path, stdout=%s", stdout.String())
	}
	if code := server.ExitCode(app, err); code != 1 {
		t.Fatalf("ExitCode = %d, want 1", code)
	}
	var report server.DoctorReport
	if uerr := json.Unmarshal(stdout.Bytes(), &report); uerr != nil {
		t.Fatalf("unmarshal report: %v", uerr)
	}
	if report.OK || report.Failed == 0 {
		t.Fatalf("expected failed report, got %+v", report)
	}
	foundBlobFail := false
	for _, c := range report.Checks {
		if c.Name == "blob.store" && c.Status == spistorage.DiagnosticFail {
			foundBlobFail = true
		}
	}
	if !foundBlobFail {
		t.Fatalf("expected blob.store fail check, got %+v", report.Checks)
	}
}

func TestDoctorPostgresMigrationsReadOnlyAndArchiveWarning(t *testing.T) {
	dsn := pgtest.Database(t)
	reg := newDefaultServerRegistry()
	app := server.NewApp(reg)
	tmpDir := t.TempDir()

	t.Setenv("YANSHI_PG_DSN", dsn)
	cfgYAML := []byte(`
version: 1
profile: local
strategies:
  storage:
    provider: postgres
  blob:
    provider: fs
    config:
      dir: "` + filepath.ToSlash(filepath.Join(tmpDir, "blobs")) + `"
`)
	cfg, err := server.LoadConfigBytes(cfgYAML, "", nil, reg)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Fresh unmigrated DB: doctor must FAIL with pending migrations and must NOT auto-migrate!
	rep1 := app.DoctorConfig(t.Context(), cfg, server.DoctorOptions{Timeout: 10 * time.Second})
	if rep1.OK {
		t.Fatalf("expected doctor to fail on unmigrated database, got %+v", rep1)
	}
	var sawConnectPass, sawMigFail bool
	for _, c := range rep1.Checks {
		if c.Name == "storage.postgres.connect" && c.Status == spistorage.DiagnosticPass {
			sawConnectPass = true
		}
		if c.Name == "storage.postgres.migrations" && c.Status == spistorage.DiagnosticFail {
			sawMigFail = true
		}
	}
	if !sawConnectPass || !sawMigFail {
		t.Fatalf("unexpected unmigrated checks: %+v", rep1.Checks)
	}
	// Verify doctor did NOT leak DSN credentials in any check summary.
	rawJSON, _ := json.Marshal(rep1)
	if strings.Contains(string(rawJSON), "yanshi:yanshi") {
		t.Fatal("doctor output leaked database credentials")
	}

	// 2. Apply migrations explicitly -> doctor now passes with archive_objects & outbox checks.
	if err := app.MigrateConfig(t.Context(), cfg); err != nil {
		t.Fatalf("MigrateConfig: %v", err)
	}
	rep2 := app.DoctorConfig(t.Context(), cfg, server.DoctorOptions{Timeout: 10 * time.Second})
	if !rep2.OK || rep2.Failed != 0 || rep2.Warnings != 0 {
		t.Fatalf("expected clean pass after migrate, got %+v", rep2)
	}

	// 3. Seed an obsolete archive object -> doctor reports warning (still OK=true, actionable hint).
	pool, err := pg.Open(t.Context(), dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	log := pglog.New(pool, nil)
	now := time.Now().UTC()
	if err := log.StageArchiveObject(t.Context(), "ses-doc-1", "archives/doc/1-2.yseg", now.Add(-time.Hour), now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := log.ReclaimableArchiveObjects(t.Context(), now, 10); err != nil {
		t.Fatal(err)
	}

	rep3 := app.DoctorConfig(t.Context(), cfg, server.DoctorOptions{Timeout: 10 * time.Second})
	if !rep3.OK || rep3.Warnings == 0 {
		t.Fatalf("expected warning for obsolete archive object, got %+v", rep3)
	}
	foundWarn := false
	for _, c := range rep3.Checks {
		if c.Name == "storage.postgres.archive_objects" && c.Status == spistorage.DiagnosticWarn {
			foundWarn = true
		}
	}
	if !foundWarn {
		t.Fatalf("expected storage.postgres.archive_objects warn check, got %+v", rep3.Checks)
	}
}

type starterSecrets struct {
	events *[]string
	key    []byte
}

func (s *starterSecrets) Start(context.Context) error {
	*s.events = append(*s.events, "secrets:start")
	s.key = bytes.Repeat([]byte("k"), 32)
	return nil
}

func (s *starterSecrets) Ready(context.Context) error {
	if len(s.key) == 0 {
		return errors.New("secrets not started")
	}
	*s.events = append(*s.events, "secrets:ready")
	return nil
}

func (s *starterSecrets) Close(context.Context) error {
	*s.events = append(*s.events, "secrets:close")
	return nil
}

func (s *starterSecrets) Resolve(context.Context, string) ([]byte, error) {
	if len(s.key) == 0 {
		return nil, errors.New("secrets not started")
	}
	return s.key, nil
}

func (s *starterSecrets) SessionKeySecret(context.Context) ([]byte, error) {
	if len(s.key) == 0 {
		return nil, errors.New("secrets not started")
	}
	return s.key, nil
}

func (s *starterSecrets) OutboxKeys(context.Context) (spisecrets.OutboxKeyRing, error) {
	return spisecrets.OutboxKeyRing{}, nil
}

type starterPolicy struct {
	events  *[]string
	started bool
}

func (p *starterPolicy) Start(context.Context) error {
	*p.events = append(*p.events, "policy:start")
	p.started = true
	return nil
}

func (p *starterPolicy) Ready(context.Context) error {
	if !p.started {
		return errors.New("policy not started")
	}
	*p.events = append(*p.events, "policy:ready")
	return nil
}

func (p *starterPolicy) Close(context.Context) error {
	*p.events = append(*p.events, "policy:close")
	return nil
}

func (p *starterPolicy) Evaluate(_ context.Context, _ spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return base, nil
}

func TestDoctorStartsProvidersBeforeUseAndClosesInReverseOrder(t *testing.T) {
	reg := newDefaultServerRegistry()
	var events []string
	server.Secrets.MustRegister(reg, "starter_secrets", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
		return &starterSecrets{events: &events}, nil
	})
	server.Policy.MustRegister(reg, "starter_policy", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
		return &starterPolicy{events: &events}, nil
	})

	app := server.NewApp(reg)
	tmpDir := t.TempDir()
	cfgYAML := []byte(`
version: 1
profile: local
strategies:
  secrets:
    provider: starter_secrets
  policy:
    provider: starter_policy
  blob:
    provider: fs
    config:
      dir: "` + filepath.ToSlash(filepath.Join(tmpDir, "blobs")) + `"
`)
	cfg, err := server.LoadConfigBytes(cfgYAML, "", nil, reg)
	if err != nil {
		t.Fatal(err)
	}
	rep := app.DoctorConfig(t.Context(), cfg, server.DoctorOptions{Timeout: 5 * time.Second})
	if !rep.OK || rep.Failed != 0 {
		t.Fatalf("expected doctor PASS, got %+v", rep)
	}
	var secretsPass bool
	for _, c := range rep.Checks {
		if c.Name == "security.secrets" && c.Status == spistorage.DiagnosticPass {
			secretsPass = true
		}
	}
	if !secretsPass {
		t.Fatalf("expected security.secrets PASS, got %+v", rep.Checks)
	}
	want := []string{"secrets:start", "secrets:ready", "policy:start", "policy:ready", "policy:close", "secrets:close"}
	if !slices.Equal(events, want) {
		t.Fatalf("lifecycle order = %v, want %v", events, want)
	}
}
