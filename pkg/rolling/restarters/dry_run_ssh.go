package restarters

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
)

func (r TenantSSHRestarter) FilterForDryRun(ctx context.Context, spec FilterNodeParams, cluster ClusterNodesInfo) ([]*Ydb_Maintenance.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.Filter(spec, cluster), nil
}

func (r StorageSSHRestarter) FilterForDryRun(ctx context.Context, spec FilterNodeParams, cluster ClusterNodesInfo) ([]*Ydb_Maintenance.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.Filter(spec, cluster), nil
}

func (r TenantSSHRestarter) CheckNode(ctx context.Context, node *Ydb_Maintenance.Node) error {
	return r.checkSSHAccess(ctx, node, r.Opts.sshArgs)
}

func (r StorageSSHRestarter) CheckNode(ctx context.Context, node *Ydb_Maintenance.Node) error {
	return r.checkSSHAccess(ctx, node, r.Opts.sshArgs)
}

func (r sshRestarter) checkSSHAccess(ctx context.Context, node *Ydb_Maintenance.Node, sshArgs []string) error {
	if node.Host == "" || strings.HasPrefix(node.Host, "-") {
		return fmt.Errorf("invalid SSH host %q", node.Host)
	}
	command, args := r.stripCommandFromArgs(sshArgs)
	// Retain the shell quoting supported by --ssh-args, but quote the CMS host.
	host := "'" + strings.ReplaceAll(node.Host, "'", "'\"'\"'") + "'"
	if command == sshBin {
		args = append(args, host, "'true'")
	} else {
		args = append(args, "run", "'true'", host)
	}
	bashPath, err := exec.LookPath("bash")
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, bashPath, "-c", "exec "+command+" "+strings.Join(args, " "))
	// Wrappers may spawn SSH children; cancel the group rather than just bash.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return fmt.Errorf("SSH access check for %s: %w", node.Host, ctx.Err())
	}
	if err != nil {
		return fmt.Errorf("SSH access check for %s: %w: %s", node.Host, err, strings.TrimSpace(string(output)))
	}
	return nil
}
