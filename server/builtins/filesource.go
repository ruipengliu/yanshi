package builtins

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/spi"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
)

// FileSourceConfig configures the built-in filesystem ByteSource provider.
type FileSourceConfig struct {
	Path         string   `yaml:"path"`
	Dir          string   `yaml:"dir"`
	Dirs         []string `yaml:"dirs"`
	Extensions   []string `yaml:"extensions"`
	Optional     bool     `yaml:"optional"`
	Watch        string   `yaml:"watch"`
	PollInterval string   `yaml:"poll_interval"`
}

// FileSourceFactory constructs a filesystem-backed spi/config.ByteSource.
func FileSourceFactory(_ context.Context, raw spi.RawConfig) (spiconfig.ByteSource, error) {
	var cfg FileSourceConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	var dirs []string
	if strings.TrimSpace(cfg.Dir) != "" {
		dirs = append(dirs, strings.TrimSpace(cfg.Dir))
	}
	for _, d := range cfg.Dirs {
		if d = strings.TrimSpace(d); d != "" {
			dirs = append(dirs, d)
		}
	}
	path := strings.TrimSpace(cfg.Path)
	if path != "" && len(dirs) > 0 {
		return nil, errors.New("file source accepts either path or dir/dirs, not both")
	}
	if path == "" && len(dirs) == 0 {
		return nil, errors.New("file source requires path, dir, or dirs")
	}
	var poll time.Duration
	if strings.TrimSpace(cfg.PollInterval) != "" {
		var err error
		poll, err = time.ParseDuration(strings.TrimSpace(cfg.PollInterval))
		if err != nil || poll < 0 {
			return nil, errors.New("file source: invalid poll_interval")
		}
	}
	watchMode := strings.ToLower(strings.TrimSpace(cfg.Watch))
	switch watchMode {
	case "", "none", "sighup":
	case "poll", "sighup+poll":
		if poll <= 0 {
			return nil, errors.New("file source: watch mode poll requires positive poll_interval")
		}
	default:
		return nil, fmt.Errorf("file source: unknown watch mode %q", cfg.Watch)
	}
	exts := make([]string, 0, len(cfg.Extensions))
	for _, ext := range cfg.Extensions {
		ext = strings.ToLower(strings.TrimSpace(ext))
		if ext != "" {
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			exts = append(exts, ext)
		}
	}
	return &fileByteSource{
		path:       path,
		dirs:       dirs,
		extensions: exts,
		optional:   cfg.Optional,
		watchHUP:   watchMode == "sighup" || watchMode == "sighup+poll",
		poll:       poll,
	}, nil
}

type fileByteSource struct {
	path       string
	dirs       []string
	extensions []string
	optional   bool
	watchHUP   bool
	poll       time.Duration
}

func (f *fileByteSource) Load(_ context.Context) (spiconfig.DocumentSnapshot, error) {
	if f.path != "" {
		clean := filepath.Clean(f.path)
		if resolved, err := filepath.EvalSymlinks(clean); err == nil {
			clean = resolved
		}
		data, err := os.ReadFile(clean) //nolint:gosec // G703: operator-configured local config source path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && f.optional {
				return spiconfig.DocumentSnapshot{}, spiconfig.ErrNotFound
			}
			return spiconfig.DocumentSnapshot{}, err
		}
		doc := spiconfig.DocumentSnapshot{Single: data}
		doc.Version = doc.ComputeDigest()
		return doc, nil
	}

	entries := make(map[string][]byte)
	foundAnyDir := false
	for idx, dir := range f.dirs {
		clean := filepath.Clean(dir)
		if resolved, err := filepath.EvalSymlinks(clean); err == nil {
			clean = resolved
		}
		info, err := os.Stat(clean) //nolint:gosec // G703: operator-configured local config source directory
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && f.optional {
				continue
			}
			return spiconfig.DocumentSnapshot{}, err
		}
		if !info.IsDir() {
			return spiconfig.DocumentSnapshot{}, fmt.Errorf("file source: %q is not a directory", dir)
		}
		foundAnyDir = true
		dirEntries, err := os.ReadDir(clean)
		if err != nil {
			return spiconfig.DocumentSnapshot{}, err
		}
		for _, de := range dirEntries {
			if de.IsDir() {
				continue
			}
			name := de.Name()
			if len(f.extensions) > 0 && !slices.Contains(f.extensions, strings.ToLower(filepath.Ext(name))) {
				continue
			}
			full := filepath.Join(clean, name)
			if resolved, err := filepath.EvalSymlinks(full); err == nil {
				full = resolved
			}
			data, err := os.ReadFile(full) //nolint:gosec // G703: operator-configured local config source file
			if err != nil {
				return spiconfig.DocumentSnapshot{}, err
			}
			key := name
			if len(f.dirs) > 1 {
				key = fmt.Sprintf("%d/%s", idx, name)
			}
			entries[key] = data
		}
	}
	if !foundAnyDir && f.optional {
		return spiconfig.DocumentSnapshot{}, spiconfig.ErrNotFound
	}
	doc := spiconfig.DocumentSnapshot{Entries: entries}
	doc.Version = doc.ComputeDigest()
	return doc, nil
}

func (f *fileByteSource) Watch(ctx context.Context, onChange func(spiconfig.DocumentSnapshot) error) error {
	if !f.watchHUP && f.poll <= 0 {
		<-ctx.Done()
		return nil
	}
	var lastVersion string
	if initial, err := f.Load(ctx); err == nil {
		lastVersion = initial.Version
	}

	var hupCh chan os.Signal
	if f.watchHUP {
		hupCh = make(chan os.Signal, 1)
		signal.Notify(hupCh, syscall.SIGHUP)
		defer signal.Stop(hupCh)
	}
	var tickCh <-chan time.Time
	if f.poll > 0 {
		ticker := time.NewTicker(f.poll)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	trigger := func(force bool) {
		doc, err := f.Load(ctx)
		if err != nil {
			metrics.ReleaseReloadErrors.WithLabelValues().Inc()
			return
		}
		if !force && doc.Version == lastVersion {
			return
		}
		if err := onChange(doc); err == nil {
			lastVersion = doc.Version
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-hupCh:
			trigger(true)
		case <-tickCh:
			trigger(false)
		}
	}
}
