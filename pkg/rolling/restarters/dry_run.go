package restarters

import (
	"context"

	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
)

// DryRunRestarter checks the transport used by a restart without restarting a node.
type DryRunRestarter interface {
	FilterForDryRun(context.Context, FilterNodeParams, ClusterNodesInfo) ([]*Ydb_Maintenance.Node, error)
	CheckNode(context.Context, *Ydb_Maintenance.Node) error
}
