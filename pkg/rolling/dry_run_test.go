package rolling

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/ydb-platform/ydbops/pkg/client/cms"
	"github.com/ydb-platform/ydbops/pkg/rolling/restarters"
)

type dryRunCMSState struct {
	nodes     []*Ydb_Maintenance.Node
	tasks     map[string]cms.MaintenanceTask
	listErr   error
	getErr    error
	lockState Ydb_Maintenance.ActionState_ActionStatus
	requests  []cms.MaintenanceTaskParams
	listedAll bool
	reads     int
}

type dryRunCMS struct {
	cms.Client // Mutating methods other than the checked Create are deliberately absent.
	*dryRunCMSState
	ctx context.Context
	t   *testing.T
}

func (c *dryRunCMS) WithContext(ctx context.Context) cms.Client {
	clone := *c
	clone.ctx = ctx
	return &clone
}

func (c *dryRunCMS) Nodes() ([]*Ydb_Maintenance.Node, error) { return c.nodes, c.ctx.Err() }
func (c *dryRunCMS) ListMaintenanceTaskUIDs(user *string) ([]string, error) {
	c.listedAll = user == nil
	var ids []string
	for id := range c.tasks {
		ids = append(ids, id)
	}
	return ids, c.listErr
}
func (c *dryRunCMS) GetMaintenanceTask(id string) (cms.MaintenanceTask, error) {
	c.reads++
	return c.tasks[id], c.getErr
}
func (c *dryRunCMS) CreateMaintenanceTask(p cms.MaintenanceTaskParams) (cms.MaintenanceTask, error) {
	if !p.DryRun || p.TaskType != cms.LockTask || len(p.Nodes) != 1 || p.ScopeType != cms.NodeScope {
		c.t.Fatalf("unsafe dry-run request: %+v", p)
	}
	if _, ok := c.ctx.Deadline(); !ok {
		c.t.Fatal("CMS check has no deadline")
	}
	c.requests = append(c.requests, p)
	return &Ydb_Maintenance.MaintenanceTaskResult{ActionGroupStates: []*Ydb_Maintenance.ActionGroupStates{{
		ActionStates: []*Ydb_Maintenance.ActionState{{
			Action: &Ydb_Maintenance.Action{Action: &Ydb_Maintenance.Action_LockAction{LockAction: &Ydb_Maintenance.LockAction{
				Scope: &Ydb_Maintenance.ActionScope{Scope: &Ydb_Maintenance.ActionScope_NodeId{NodeId: p.Nodes[0].NodeId}},
			}}}, Status: c.lockState, Details: "test lock decision",
		}},
	}}}, c.ctx.Err()
}

type dryRunChecker struct {
	restarters.Restarter // RestartNode must never be called.
	checked              []uint32
	err                  error
	selectErr            error
}

func (c *dryRunChecker) FilterForDryRun(_ context.Context, _ restarters.FilterNodeParams, cluster restarters.ClusterNodesInfo) ([]*Ydb_Maintenance.Node, error) {
	return cluster.AllNodes, c.selectErr
}
func (c *dryRunChecker) CheckNode(ctx context.Context, node *Ydb_Maintenance.Node) error {
	c.checked = append(c.checked, node.NodeId)
	return errors.Join(c.err, ctx.Err())
}

func dryRunDrainTask(scope *Ydb_Maintenance.ActionScope) cms.MaintenanceTask {
	return &Ydb_Maintenance.MaintenanceTaskResult{ActionGroupStates: []*Ydb_Maintenance.ActionGroupStates{{
		ActionStates: []*Ydb_Maintenance.ActionState{{
			Action: &Ydb_Maintenance.Action{Action: &Ydb_Maintenance.Action_DrainAction{DrainAction: &Ydb_Maintenance.DrainAction{Scope: scope}}},
			Status: Ydb_Maintenance.ActionState_ACTION_STATUS_PERFORMED,
		}},
	}}}
}

func TestRestartDryRun(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*dryRunCMSState, *dryRunChecker)
		wantError string
	}{
		{name: "success"},
		{name: "drain by node", configure: func(s *dryRunCMSState, _ *dryRunChecker) {
			s.tasks["another-users-task"] = dryRunDrainTask(&Ydb_Maintenance.ActionScope{Scope: &Ydb_Maintenance.ActionScope_NodeId{NodeId: 1}})
		}, wantError: "another-users-task"},
		{name: "drain by host", configure: func(s *dryRunCMSState, _ *dryRunChecker) {
			s.tasks["host-drain"] = dryRunDrainTask(&Ydb_Maintenance.ActionScope{Scope: &Ydb_Maintenance.ActionScope_Host{Host: "host-2"}})
		}, wantError: "host-drain"},
		{name: "unrelated drain", configure: func(s *dryRunCMSState, _ *dryRunChecker) {
			s.tasks["other-node"] = dryRunDrainTask(&Ydb_Maintenance.ActionScope{Scope: &Ydb_Maintenance.ActionScope_NodeId{NodeId: 99}})
		}},
		{name: "cannot list", configure: func(s *dryRunCMSState, _ *dryRunChecker) { s.listErr = errors.New("list denied") }, wantError: "list denied"},
		{name: "cannot inspect", configure: func(s *dryRunCMSState, _ *dryRunChecker) {
			s.tasks["unreadable"] = nil
			s.getErr = errors.New("get failed")
		}, wantError: "get failed"},
		{name: "lock pending", configure: func(s *dryRunCMSState, _ *dryRunChecker) {
			s.lockState = Ydb_Maintenance.ActionState_ACTION_STATUS_PENDING
		}, wantError: "test lock decision"},
		{name: "access denied", configure: func(_ *dryRunCMSState, c *dryRunChecker) { c.err = errors.New("access denied") }, wantError: "access denied"},
		{name: "inactive selected node", configure: func(s *dryRunCMSState, _ *dryRunChecker) {
			s.nodes[0].State = Ydb_Maintenance.ItemState_ITEM_STATE_DOWN
		}, wantError: "ITEM_STATE_DOWN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &dryRunCMSState{tasks: map[string]cms.MaintenanceTask{}, lockState: Ydb_Maintenance.ActionState_ACTION_STATUS_PERFORMED,
				nodes: []*Ydb_Maintenance.Node{{NodeId: 1, Host: "host-1", State: Ydb_Maintenance.ItemState_ITEM_STATE_UP}, {NodeId: 2, Host: "host-2", State: Ydb_Maintenance.ItemState_ITEM_STATE_UP}}}
			checker := &dryRunChecker{}
			if tc.configure != nil {
				tc.configure(s, checker)
			}
			core, logs := observer.New(zap.InfoLevel)
			opts := cleanupTestOptions()
			err := CheckRestart(context.Background(), opts, zap.New(core).Sugar(), &dryRunCMS{dryRunCMSState: s, t: t}, checker)
			if tc.wantError == "" && err != nil {
				t.Fatal(err)
			}
			if tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("error=%v, want %s", err, tc.wantError)
			}
			if !s.listedAll || len(s.requests) != 2 || len(checker.checked) != 2 {
				t.Fatalf("incomplete checks: %+v checked=%v", s, checker.checked)
			}
			if s.requests[0].TaskUID == s.requests[1].TaskUID {
				t.Fatal("lock probes reused a task ID")
			}
			for _, request := range s.requests {
				if request.Duration.AsDuration() != opts.GetRestartDuration(2).AsDuration() || request.AvailabilityMode != opts.GetAvailabilityMode() {
					t.Fatalf("wrong lock options: %+v", request)
				}
			}
			if logs.FilterMessageSnippet("Dry-run summary").Len() != 1 {
				t.Fatal("missing summary")
			}
			if tc.wantError != "" && logs.FilterLevelExact(zap.ErrorLevel).Len() == 0 {
				t.Fatal("missing error log")
			}
		})
	}
}

func TestRestartDryRunSelectionFailure(t *testing.T) {
	for _, selectionErr := range []error{nil, errors.New("Kubernetes list denied")} {
		s := &dryRunCMSState{}
		err := CheckRestart(context.Background(), cleanupTestOptions(), zap.NewNop().Sugar(), &dryRunCMS{dryRunCMSState: s, t: t}, &dryRunChecker{selectErr: selectionErr})
		if err == nil || len(s.requests) != 0 {
			t.Fatalf("error=%v requests=%v", err, s.requests)
		}
		if selectionErr != nil && !errors.Is(err, selectionErr) {
			t.Fatalf("selection error lost: %v", err)
		}
	}
}

func TestRestartDryRunCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := CheckRestart(ctx, cleanupTestOptions(), zap.NewNop().Sugar(), &dryRunCMS{dryRunCMSState: &dryRunCMSState{}, t: t}, &dryRunChecker{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
}
