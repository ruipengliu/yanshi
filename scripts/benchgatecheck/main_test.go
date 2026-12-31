package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestVerifyJSONStream(t *testing.T) {
	req := []requiredTarget{
		{pkg: "example/p1", test: "TestA"},
		{pkg: "example/p2", test: "TestB"},
	}

	t.Run("all_passed", func(t *testing.T) {
		stream := strings.Join([]string{
			`{"Action":"run","Package":"example/p1","Test":"TestA"}`,
			`{"Action":"pass","Package":"example/p1","Test":"TestA"}`,
			`{"Action":"run","Package":"example/p2","Test":"TestB"}`,
			`{"Action":"pass","Package":"example/p2","Test":"TestB"}`,
		}, "\n")
		if err := verifyJSONStream(strings.NewReader(stream), &bytes.Buffer{}, req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("missing_test_fails", func(t *testing.T) {
		stream := `{"Action":"run","Package":"example/p1","Test":"TestA"}` + "\n" +
			`{"Action":"pass","Package":"example/p1","Test":"TestA"}`
		err := verifyJSONStream(strings.NewReader(stream), nil, req)
		if err == nil || !strings.Contains(err.Error(), "missing required test: example/p2 TestB") {
			t.Fatalf("err = %v, want missing TestB", err)
		}
	})

	t.Run("skipped_test_fails", func(t *testing.T) {
		stream := strings.Join([]string{
			`{"Action":"run","Package":"example/p1","Test":"TestA"}`,
			`{"Action":"pass","Package":"example/p1","Test":"TestA"}`,
			`{"Action":"run","Package":"example/p2","Test":"TestB"}`,
			`{"Action":"skip","Package":"example/p2","Test":"TestB"}`,
		}, "\n")
		err := verifyJSONStream(strings.NewReader(stream), nil, req)
		if err == nil || !strings.Contains(err.Error(), "required test was skipped: example/p2 TestB") {
			t.Fatalf("err = %v, want skipped TestB", err)
		}
	})

	t.Run("skipped_subtest_fails", func(t *testing.T) {
		stream := strings.Join([]string{
			`{"Action":"run","Package":"example/p1","Test":"TestA"}`,
			`{"Action":"run","Package":"example/p1","Test":"TestA/SubPG"}`,
			`{"Action":"skip","Package":"example/p1","Test":"TestA/SubPG"}`,
			`{"Action":"pass","Package":"example/p1","Test":"TestA"}`,
			`{"Action":"run","Package":"example/p2","Test":"TestB"}`,
			`{"Action":"pass","Package":"example/p2","Test":"TestB"}`,
		}, "\n")
		err := verifyJSONStream(strings.NewReader(stream), nil, req)
		if err == nil || !strings.Contains(err.Error(), "subtest of required gate was skipped: example/p1 TestA/SubPG") {
			t.Fatalf("err = %v, want skipped subtest", err)
		}
	})
}
