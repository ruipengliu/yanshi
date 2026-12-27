package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

func TestKeygenKeepsOutputsPrivate(t *testing.T) {
	const marker = "private-dev-key"
	for _, kind := range []string{"existing", "missing_parent", "dangling_link", "existing_config", "same_file", "traversal", "empty_line"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			key := filepath.Join(root, marker+".key")
			dir := filepath.Join(root, "lines")
			conf := filepath.Join(dir, "demo.yaml")
			line := "demo"
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			put := func(name string) {
				t.Helper()
				if err := os.WriteFile(name, []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			switch kind {
			case "existing":
				put(key)
			case "missing_parent":
				key = filepath.Join(root, marker, "demo.key")
			case "dangling_link":
				if err := os.Symlink(filepath.Join(root, "unexpected"), key); err != nil {
					t.Fatal(err)
				}
			case "existing_config":
				put(conf)
			case "same_file":
				key = conf
			case "traversal":
				line = "../" + marker
			case "empty_line":
				line = ""
			}
			err := keygen([]string{"-business-line=" + line, "-key-out=" + key, "-businesslines=" + dir})
			if err == nil || strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), root) {
				t.Error("unexpected success or exposed path")
			}
			for _, p := range []string{key, conf, filepath.Join(root, "unexpected"), filepath.Join(root, marker+".yaml")} {
				if kind == "dangling_link" && p == key {
					if _, err := os.Readlink(p); err != nil {
						t.Error("removed symlink")
					}
					continue
				}
				contents, err := os.ReadFile(p)
				if (kind == "existing" && p == key) || (kind == "existing_config" && p == conf) {
					if err != nil || !bytes.Equal(contents, []byte("keep")) {
						t.Error("overwrote existing output")
					}
				} else if !errors.Is(err, os.ErrNotExist) {
					t.Error("unexpected partial file")
				}
			}
		})
	}
}

func TestKeygenConcurrentPair(t *testing.T) {
	root := t.TempDir()
	key, dir := filepath.Join(root, "demo.key"), filepath.Join(root, "lines")
	const clients = 12
	results := make(chan error, clients)
	for range clients {
		go func() {
			results <- keygen([]string{"-key-out=" + key, "-businesslines=" + dir})
		}()
	}
	ok := 0
	for range clients {
		if <-results == nil {
			ok++
		}
	}
	if ok != 1 {
		t.Errorf("%d writers succeeded", ok)
	}
	for _, file := range []string{key, filepath.Join(dir, "demo.yaml")} {
		if info, err := os.Stat(file); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatal("missing or readable by other users")
		}
	}
	signer, err := auth.LoadSigningKey(key)
	if err != nil {
		t.Fatal(err)
	}
	want, err := signer.Public()
	if err != nil {
		t.Fatal(err)
	}
	lines, err := auth.LoadDir(dir)
	if err != nil || len(lines) != 1 || want.Name != lines[0].Name || !slices.Equal(want.Keys, lines[0].Keys) {
		t.Fatal("key pair inconsistent")
	}
}
