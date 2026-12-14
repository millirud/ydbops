package restarters

import (
	"context"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
	"go.uber.org/zap"
)

type TenantK8sRestarter struct {
	Opts *TenantK8sOpts

	k8sRestarter
}

type K8sRestarterOptions struct {
	RestartDuration time.Duration
	KubeconfigPath  string
	Namespace       string
}

type TenantK8sRestarterOptions struct {
	*K8sRestarterOptions
}

func NewTenantK8sRestarter(logger *zap.SugaredLogger, params *TenantK8sRestarterOptions) *TenantK8sRestarter {
	return &TenantK8sRestarter{
		Opts: &TenantK8sOpts{
			k8sOpts: k8sOpts{
				kubeconfigPath: params.KubeconfigPath,
				namespace:      params.Namespace,
			},
		},
		k8sRestarter: newK8sRestarter(logger, &k8sRestarterOptions{
			restartDuration: params.RestartDuration,
		}),
	}
}

func (r TenantK8sRestarter) RestartNode(node *Ydb_Maintenance.Node) error {
	return r.restartNodeByRestartingPod(node.Host, node.Port, r.Opts.namespace)
}

func applyTenantK8sFilteringRules(
	spec FilterNodeParams,
	cluster ClusterNodesInfo,
	fqdnToPodName map[string]string,
) []*Ydb_Maintenance.Node {
	tenantNodes := FilterTenantNodes(cluster.AllNodes)

	selectedByCMSNodes := PopulateByCommonFields(tenantNodes, spec)
	selectedByK8sNodes := populateWithK8sRules(tenantNodes, spec, fqdnToPodName)
	selectedNodes := MergeAndUnique(selectedByCMSNodes, selectedByK8sNodes)

	filteredByTenantNodes := ExcludeByTenantNames(selectedNodes, spec.SelectedTenants, cluster.TenantToNodeIds)
	filteredNodes := ExcludeByCommonFields(filteredByTenantNodes, spec)

	return filteredNodes
}

func (r *TenantK8sRestarter) Filter(spec FilterNodeParams, cluster ClusterNodesInfo) []*Ydb_Maintenance.Node {
	filteredNodes, err := r.FilterForDryRun(context.Background(), spec, cluster)
	if err != nil {
		panic(err.Error()) // The legacy Restarter.Filter interface cannot return errors.
	}
	r.logger.Debugf("Tenant K8s restarter selected following nodes for restart: %+v", filteredNodes)
	return filteredNodes
}

func (r *TenantK8sRestarter) FilterForDryRun(ctx context.Context, spec FilterNodeParams, cluster ClusterNodesInfo) ([]*Ydb_Maintenance.Node, error) {
	databaseLabelSelector := "app.kubernetes.io/component=dynamic-node"
	if err := r.prepareK8sState(ctx, r.Opts.kubeconfigPath, databaseLabelSelector, r.Opts.namespace); err != nil {
		return nil, err
	}
	return applyTenantK8sFilteringRules(spec, cluster, r.FQDNToPodName), nil
}

func (r *TenantK8sRestarter) CheckNode(ctx context.Context, node *Ydb_Maintenance.Node) error {
	return r.checkPod(ctx, node.Host, node.Port, r.Opts.namespace)
}
