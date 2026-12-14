package rolling

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
	"go.uber.org/zap"

	"github.com/ydb-platform/ydbops/pkg/client/cms"
	"github.com/ydb-platform/ydbops/pkg/rolling/restarters"
	"github.com/ydb-platform/ydbops/pkg/utils"
)

const dryRunCheckTimeout = 30 * time.Second

type restartCheckTarget struct {
	node    *Ydb_Maintenance.Node
	checker restarters.DryRunRestarter
}

type dryRunReport struct {
	logger *zap.SugaredLogger
	errors []error
	checks int
}

func (r *dryRunReport) record(target, check string, err error) {
	r.checks++
	if err != nil {
		err = fmt.Errorf("%s: %s: %w", target, check, err)
		r.errors = append(r.errors, err)
		r.logger.Errorf("Dry-run FAIL: %v", err)
		return
	}
	r.logger.Infof("Dry-run OK: %s: %s", target, check)
}

// CheckRestart checks current permissions and connectivity without performing maintenance.
// Lock checks are independent for each node; they do not reserve future permissions.
func CheckRestart(ctx context.Context, opts *RestartOptions, logger *zap.SugaredLogger, cl cms.Client, runners ...restarters.Restarter) error {
	report := &dryRunReport{logger: logger}
	logger.Info("Start restart dry-run (no nodes will be restarted)")
	defer func() {
		logger.Infof("Dry-run summary: checks=%d passed=%d failed=%d", report.checks, report.checks-len(report.errors), len(report.errors))
	}()
	if opts.NodesInflight <= 0 {
		report.record("cluster", "options", errors.New("--nodes-inflight must be positive"))
		return errors.Join(report.errors...)
	}
	targets, err := selectRestartCheckTargets(ctx, opts, cl, runners, report)
	if err != nil {
		report.record("cluster", "node selection", err)
		return errors.Join(report.errors...)
	}
	if len(targets) == 0 {
		report.record("cluster", "node selection", errors.New("no nodes match the restart filters"))
		return errors.Join(report.errors...)
	}
	conflicts, scanErr := findDrainTasks(ctx, cl, targets)
	for _, target := range targets {
		if ctx.Err() != nil {
			report.record("cluster", "cancelled", ctx.Err())
			break
		}
		node := target.node
		label := fmt.Sprintf("node %d host %s", node.NodeId, node.Host)
		if node.State != Ydb_Maintenance.ItemState_ITEM_STATE_UP {
			report.record(label, "node state", fmt.Errorf("node is %s", node.State))
		}
		report.record(label, "no drain tasks", errors.Join(scanErr, conflicts[node.NodeId]))
		checkCtx, cancel := context.WithTimeout(ctx, dryRunCheckTimeout)
		err = checkRestartLock(checkCtx, cl, opts, node, len(targets))
		cancel()
		report.record(label, "CMS lock", err)
		checkCtx, cancel = context.WithTimeout(ctx, dryRunCheckTimeout)
		err = target.checker.CheckNode(checkCtx, node)
		cancel()
		report.record(label, "restart access", err)
	}
	return errors.Join(report.errors...)
}

func selectRestartCheckTargets(ctx context.Context, opts *RestartOptions, cl cms.Client, runners []restarters.Restarter, report *dryRunReport) ([]restartCheckTarget, error) {
	queryCtx, cancel := context.WithTimeout(ctx, dryRunCheckTimeout)
	defer cancel()
	nodes, err := cl.WithContext(queryCtx).Nodes()
	if err != nil {
		return nil, err
	}
	if len(opts.TenantList) > 0 {
		tenants, err := cl.WithContext(queryCtx).Tenants()
		if err != nil {
			return nil, err
		}
		for _, tenant := range opts.TenantList {
			if !slices.Contains(tenants, tenant) {
				return nil, fmt.Errorf("tenant %s is not found in cluster", tenant)
			}
		}
	}
	nodeIDs, idsErr := utils.GetNodeIds(opts.Hosts)
	hosts, hostsErr := utils.GetNodeFQDNs(opts.Hosts)
	if idsErr != nil && hostsErr != nil {
		return nil, fmt.Errorf("invalid --hosts: %w", errors.Join(idsErr, hostsErr))
	}
	spec := restarters.FilterNodeParams{
		SelectedTenants: opts.TenantList, SelectedNodeIds: nodeIDs, SelectedHosts: hosts,
		SelectedDatacenters: opts.Datacenters, StartedTime: opts.StartedTime,
		Version: opts.VersionSpec, ExcludeHosts: opts.ExcludeHosts, MaxStaticNodeID: uint32(opts.MaxStaticNodeID),
	}
	cluster := restarters.ClusterNodesInfo{AllNodes: nodes, TenantToNodeIds: utils.PopulateTenantToNodesMapping(nodes)}
	var targets []restartCheckTarget
	for _, runner := range runners {
		checker, ok := runner.(restarters.DryRunRestarter)
		if !ok {
			report.record("cluster", "node selection", fmt.Errorf("dry-run is unsupported for %T", runner))
			continue
		}
		filterCtx, stop := context.WithTimeout(ctx, dryRunCheckTimeout)
		selected, err := checker.FilterForDryRun(filterCtx, spec, cluster)
		stop()
		if err != nil {
			report.record("cluster", "node selection", err)
			continue
		}
		for _, node := range selected {
			targets = append(targets, restartCheckTarget{node: node, checker: checker})
		}
	}
	return targets, nil
}

func findDrainTasks(ctx context.Context, cl cms.Client, targets []restartCheckTarget) (map[uint32]error, error) {
	queryCtx, cancel := context.WithTimeout(ctx, dryRunCheckTimeout)
	ids, err := cl.WithContext(queryCtx).ListMaintenanceTaskUIDs(nil)
	cancel()
	conflicts := make(map[uint32]error)
	if err != nil {
		return conflicts, fmt.Errorf("cannot list tasks for all users: %w", err)
	}
	var scanErrors []error
	for _, id := range ids {
		if ctx.Err() != nil {
			return conflicts, errors.Join(append(scanErrors, ctx.Err())...)
		}
		queryCtx, cancel = context.WithTimeout(ctx, dryRunCheckTimeout)
		task, err := cl.WithContext(queryCtx).GetMaintenanceTask(id)
		cancel()
		if err != nil {
			scanErrors = append(scanErrors, fmt.Errorf("cannot inspect task %s: %w", id, err))
			continue
		}
		if task == nil {
			scanErrors = append(scanErrors, fmt.Errorf("empty response for task %s", id))
			continue
		}
		for _, group := range task.GetActionGroupStates() {
			for _, action := range group.GetActionStates() {
				drain := action.GetAction().GetDrainAction()
				if drain == nil {
					continue
				}
				scope := drain.GetScope()
				if scope.GetNodeId() == 0 && scope.GetHost() == "" {
					scanErrors = append(scanErrors, fmt.Errorf("cannot resolve drain scope in task %s", id))
					continue
				}
				for _, target := range targets {
					node := target.node
					if scope.GetNodeId() == node.NodeId || (scope.GetHost() != "" && scope.GetHost() == node.Host) {
						conflicts[node.NodeId] = errors.Join(conflicts[node.NodeId], fmt.Errorf("drain task %s has status %s", id, action.GetStatus()))
					}
				}
			}
		}
	}
	return conflicts, errors.Join(scanErrors...)
}

func checkRestartLock(ctx context.Context, cl cms.Client, opts *RestartOptions, node *Ydb_Maintenance.Node, total int) error {
	task, err := cl.WithContext(ctx).CreateMaintenanceTask(cms.MaintenanceTaskParams{
		DryRun: true, TaskType: cms.LockTask, TaskUID: "rolling-restart-dry-run-" + uuid.NewString(),
		ScopeType: cms.NodeScope, Nodes: []*Ydb_Maintenance.Node{node},
		AvailabilityMode: opts.GetAvailabilityMode(), Priority: int32(opts.Priority), Duration: opts.GetRestartDuration(total),
	})
	if err != nil {
		return err
	}
	if task == nil {
		return errors.New("CMS returned no lock result")
	}
	found := false
	for _, group := range task.GetActionGroupStates() {
		for _, action := range group.GetActionStates() {
			lock := action.GetAction().GetLockAction()
			if lock == nil || lock.GetScope().GetNodeId() != node.NodeId {
				return errors.New("CMS returned an unexpected action for the lock check")
			}
			if action.GetStatus() != Ydb_Maintenance.ActionState_ACTION_STATUS_PERFORMED {
				return fmt.Errorf("lock unavailable: status=%s reason=%s details=%s", action.GetStatus(), action.GetReason(), action.GetDetails())
			}
			found = true
		}
	}
	if !found {
		return errors.New("CMS returned no lock actions")
	}
	return nil
}
