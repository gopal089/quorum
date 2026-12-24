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
		{"controller and group", []string{"-controller", "-group", "1", "-controllers", "http://a:1"}, errUsage, "not both"},
		{"controller with controllers", []string{"-controller", "-controllers", "http://a:1"}, errUsage, "not both"},
		{"group without controllers", []string{"-group", "1"}, errUsage, "go together"},
		{"controllers without group", []string{"-controllers", "http://a:1"}, errUsage, "go together"},
		{"group 0", []string{"-group", "0", "-controllers", "http://a:1"}, errUsage, "1 or more"},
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

func TestParseIDMap(t *testing.T) {
	got, err := parseIDMap(" 1=127.0.0.1:9081, 2=127.0.0.1:9082 ")
	if err != nil || len(got) != 2 || got[1] != "127.0.0.1:9081" || got[2] != "127.0.0.1:9082" {
		t.Fatalf("parseIDMap = %v, %v", got, err)
	}
	if got, err := parseIDMap(""); err != nil || len(got) != 0 {
		t.Fatalf("parseIDMap(\"\") = %v, %v; want an empty map", got, err)
	}
	for _, bad := range []string{"1", "1=", "0=a", "x=a", "1=a,1=b", "1=a,,2=b"} {
		if _, err := parseIDMap(bad); err == nil {
			t.Errorf("parseIDMap(%q) succeeded, want an error", bad)
		}
	}
}

func TestBadPeerFlags(t *testing.T) {
	var out bytes.Buffer
	for _, args := range [][]string{
		{"-peers", "1=a,x=b"},
		{"-client-urls", "nope"},
		{"-id", "3", "-peers", "1=127.0.0.1:1,2=127.0.0.1:2", "-data-dir", t.TempDir()},
		{"-group", "1", "-controllers", "localhost:8071", "-data-dir", t.TempDir()},
	} {
		if err := run(context.Background(), args, &out); err == nil {
			t.Errorf("run(%q) succeeded, want an error", args)
		}
	}
}
