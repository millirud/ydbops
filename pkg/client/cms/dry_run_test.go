package cms

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/draft/Ydb_Maintenance_V1"
	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	authprovider "github.com/ydb-platform/ydbops/pkg/client/auth/provider"
)

type dryRunWireFactory struct {
	operationTestFactory
	listener *bufconn.Listener
}

func (f dryRunWireFactory) Create() (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///cms-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return f.listener.DialContext(ctx)
		}),
	)
}

type dryRunWireServer struct {
	Ydb_Maintenance_V1.UnimplementedMaintenanceServiceServer
	requests chan *Ydb_Maintenance.CreateMaintenanceTaskRequest
}

func (s *dryRunWireServer) CreateMaintenanceTask(
	_ context.Context, request *Ydb_Maintenance.CreateMaintenanceTaskRequest,
) (*Ydb_Maintenance.MaintenanceTaskResponse, error) {
	s.requests <- request
	result, err := anypb.New(&Ydb_Maintenance.MaintenanceTaskResult{TaskUid: request.TaskOptions.TaskUid})
	if err != nil {
		return nil, err
	}
	return &Ydb_Maintenance.MaintenanceTaskResponse{Operation: &Ydb_Operations.Operation{
		Ready: true, Status: Ydb.StatusIds_SUCCESS, Result: result,
	}}, nil
}

func TestCreateMaintenanceTaskDryRunWire(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	service := &dryRunWireServer{requests: make(chan *Ydb_Maintenance.CreateMaintenanceTaskRequest, 2)}
	Ydb_Maintenance_V1.RegisterMaintenanceServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	t.Cleanup(func() { _ = listener.Close() })
	factory := dryRunWireFactory{listener: listener}
	client := NewCMSClient(factory, zap.NewNop().Sugar(), authprovider.NewProviderFromToken("test-token"))
	for _, dryRun := range []bool{false, true} {
		t.Run(strconv.FormatBool(dryRun), func(t *testing.T) {
			params := MaintenanceTaskParams{
				DryRun: dryRun, TaskUID: "check-node-42", TaskType: LockTask, ScopeType: NodeScope,
				Nodes: []*Ydb_Maintenance.Node{{NodeId: 42}}, Duration: durationpb.New(10 * time.Minute),
				AvailabilityMode: Ydb_Maintenance.AvailabilityMode_AVAILABILITY_MODE_WEAK, Priority: -1,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result, err := client.WithContext(ctx).CreateMaintenanceTask(params)
			if err != nil || result.GetTaskUid() != params.TaskUID {
				t.Fatalf("result=%v error=%v", result, err)
			}
			request := <-service.requests
			if request.TaskOptions.GetDryRun() != dryRun || request.TaskOptions.TaskUid != params.TaskUID ||
				request.TaskOptions.AvailabilityMode != params.AvailabilityMode || request.TaskOptions.Priority != params.Priority {
				t.Fatalf("unexpected task options: %v", request.TaskOptions)
			}
			if !proto.Equal(request.OperationParams, factory.OperationParams()) {
				t.Fatalf("operation params changed: %v", request.OperationParams)
			}
			if len(request.ActionGroups) != 1 || len(request.ActionGroups[0].Actions) != 1 {
				t.Fatalf("unexpected action groups: %v", request.ActionGroups)
			}
			lock := request.ActionGroups[0].Actions[0].GetLockAction()
			if lock == nil || lock.Scope.GetNodeId() != 42 || !proto.Equal(lock.Duration, params.Duration) {
				t.Fatalf("unexpected lock action: %v", lock)
			}
		})
	}
}
