package restart

import (
	"testing"

	"github.com/spf13/pflag"
	"github.com/ydb-platform/ydbops/pkg/rolling"
)

func TestDryRunFlag(t *testing.T) {
	opts := &Options{RestartOptions: &rolling.RestartOptions{}}
	fs := pflag.NewFlagSet("restart", pflag.ContinueOnError)
	opts.DefineFlags(fs)
	if opts.DryRun {
		t.Fatal("dry-run enabled by default")
	}
	if err := fs.Parse([]string{"--dry-run"}); err != nil {
		t.Fatal(err)
	}
	if !opts.DryRun {
		t.Fatal("dry-run was not enabled")
	}
	shared := pflag.NewFlagSet("run", pflag.ContinueOnError)
	(&rolling.RestartOptions{}).DefineFlags(shared)
	if shared.Lookup("dry-run") != nil {
		t.Fatal("dry-run exposed to arbitrary run payloads")
	}
}
