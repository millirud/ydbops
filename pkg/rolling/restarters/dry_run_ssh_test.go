package restarters

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
	"go.uber.org/zap"
)

func fakeSSHCommand(t *testing.T, name, body string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return dir
}

func TestDryRunSSHCommand(t *testing.T) {
	for _, command := range []string{sshBin, psshBin, nsshBin} {
		t.Run(command, func(t *testing.T) {
			dir := fakeSSHCommand(t, command, "printf '%s\\n' \"$@\" > \"$YDBOPS_TEST_SSH_ARGS\"\n")
			capture := filepath.Join(dir, "args")
			t.Setenv("YDBOPS_TEST_SSH_ARGS", capture)
			args := []string{command, "-l", "user", "-o", `ProxyCommand="ssh -W %h:%p jump"`}
			node := &Ydb_Maintenance.Node{NodeId: 42, Host: "node.example"}
			r := NewTenantSSHRestarter(zap.NewNop().Sugar(), args, "must-not-restart.service")
			if err := r.CheckNode(context.Background(), node); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(capture)
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"-l", "user", "-o", "ProxyCommand=ssh -W %h:%p jump"}
			if command == sshBin {
				want = append(want, node.Host, "true")
			} else {
				want = append(want, "run", "true", node.Host)
			}
			got := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("args=%q, want %q", got, want)
			}
		})
	}
}

func TestDryRunSSHFailure(t *testing.T) {
	fakeSSHCommand(t, sshBin, "echo 'permission denied' >&2\nexit 23\n")
	r := NewStorageSSHRestarter(zap.NewNop().Sugar(), nil, "must-not-restart.service")
	err := r.CheckNode(context.Background(), &Ydb_Maintenance.Node{Host: "node.example"})
	if err == nil || !strings.Contains(err.Error(), "permission denied") || !strings.Contains(err.Error(), "exit status 23") {
		t.Fatalf("missing SSH failure details: %v", err)
	}
}

func TestDryRunSSHDeadline(t *testing.T) {
	fakeSSHCommand(t, psshBin, "sleep 30\n")
	r := NewTenantSSHRestarter(zap.NewNop().Sugar(), []string{psshBin}, "")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := r.CheckNode(ctx, &Ydb_Maintenance.Node{Host: "node.example"})
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 3*time.Second {
		t.Fatalf("deadline not respected: err=%v elapsed=%s", err, time.Since(start))
	}
}

func TestDryRunSSHQuotesHost(t *testing.T) {
	dir := fakeSSHCommand(t, sshBin, "printf '%s\\n' \"$@\" > \"$YDBOPS_TEST_SSH_ARGS\"\n")
	capture := filepath.Join(dir, "args")
	t.Setenv("YDBOPS_TEST_SSH_ARGS", capture)
	r := NewStorageSSHRestarter(zap.NewNop().Sugar(), nil, "")
	host := "node' ; exit 17; #"
	if err := r.CheckNode(context.Background(), &Ydb_Maintenance.Node{Host: host}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(capture)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != host+"\ntrue\n" {
		t.Fatalf("host was interpreted by shell: %q", data)
	}
}
