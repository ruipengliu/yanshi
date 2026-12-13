package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestPythonContractMatchesProto(t *testing.T) {
	got, err := os.ReadFile(filepath.Join("..", "..", target))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, generate()) {
		t.Fatal("Python 适配器字段与协议不一致，请运行 make gen")
	}
}
