package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

// childEnv makes the test binary behave as quorum-server instead of running
// tests. The crash tests use it to start real server processes they can
// SIGKILL, without needing a separately built binary.
const childEnv = "QUORUM_SERVER_TEST_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestFlags(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr error
		wantOut string
	}{
		{"help", []string{"--help"}, nil, "-data-dir"},
		{"unknown flag", []string{"--bogus"}, errUsage, "flag provided but not defined"},
		{"stray argument", []string{"extra"}, errUsage, "unexpected arguments"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			err := run(context.Background(), tc.args, &out)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("run(%q) = %v, want %v", tc.args, err, tc.wantErr)
			}
			if !strings.Contains(out.String(), tc.wantOut) {
				t.Fatalf("output %q does not mention %q", out.String(), tc.wantOut)
			}
		})
	}
}
