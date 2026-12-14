package restarters

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/draft/protos/Ydb_Maintenance"
	"go.uber.org/zap"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type dryRunK8sTransport func(*http.Request) (*http.Response, error)

func (f dryRunK8sTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func dryRunK8sResponse(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
}

func dryRunK8sClient(t *testing.T, transport dryRunK8sTransport) kubernetes.Interface {
	t.Helper()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: "https://no-network.invalid", Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestK8sCheckNodeUsesServerDryRun(t *testing.T) {
	for _, failDelete := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "forbidden"}[failDelete], func(t *testing.T) {
			var methods []string
			client := dryRunK8sClient(t, func(req *http.Request) (*http.Response, error) {
				methods = append(methods, req.Method)
				if req.URL.Path != "/api/v1/namespaces/test/pods/ydb-0" {
					t.Fatalf("unexpected target %s", req.URL.Path)
				}
				if req.Method == http.MethodGet {
					return dryRunK8sResponse(200, `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"ydb-0","namespace":"test"}}`), nil
				}
				if req.Method != http.MethodDelete {
					t.Fatalf("unexpected method %s", req.Method)
				}
				var opts metav1.DeleteOptions
				if err := json.NewDecoder(req.Body).Decode(&opts); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(opts.DryRun, []string{metav1.DryRunAll}) {
					t.Fatalf("unsafe deletion: dryRun=%v", opts.DryRun)
				}
				if failDelete {
					return dryRunK8sResponse(403, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":"deletion forbidden"}`), nil
				}
				return dryRunK8sResponse(200, `{"apiVersion":"v1","kind":"Status","status":"Success"}`), nil
			})
			r := k8sRestarter{k8sClient: client, FQDNToPodName: map[string]string{"host:19001": "ydb-0"}, logger: zap.NewNop().Sugar()}
			err := r.checkPod(context.Background(), "host", 19001, "test")
			if (err != nil) != failDelete {
				t.Fatalf("error=%v", err)
			}
			if !reflect.DeepEqual(methods, []string{http.MethodGet, http.MethodDelete}) {
				t.Fatalf("unexpected API calls (including possible fallback): %v", methods)
			}
		})
	}
}

func TestK8sCheckNodeRejectsMissingOrAmbiguousPod(t *testing.T) {
	for _, mapping := range []map[string]string{{}, {"host": ""}, {"host:19001": "", "host": "other-pod"}} {
		r := k8sRestarter{FQDNToPodName: mapping}
		if err := r.checkPod(context.Background(), "host", 19001, "test"); err == nil {
			t.Fatalf("accepted missing or ambiguous pod: %v", mapping)
		}
	}
}

func TestK8sDryRunContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := k8sRestarter{}
	if err := r.checkPod(ctx, "host", 1, "test"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation ignored: %v", err)
	}
	if err := r.prepareK8sState(ctx, "unused", "unused", "test"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled preparation: %v", err)
	}
	r.k8sClient = dryRunK8sClient(t, func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	r.FQDNToPodName = map[string]string{"host:1": "ydb-0"}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := r.checkPod(ctx, "host", 1, "test"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline ignored: %v", err)
	}
}

func TestK8sDryRunFilter(t *testing.T) {
	for _, tenant := range []bool{false, true} {
		t.Run(map[bool]string{false: "storage", true: "tenant"}[tenant], func(t *testing.T) {
			label := "app.kubernetes.io/component=storage-node"
			node := &Ydb_Maintenance.Node{NodeId: 1, Host: "worker", Port: 19001,
				Type: &Ydb_Maintenance.Node_Storage{Storage: &Ydb_Maintenance.Node_StorageNode{}}}
			if tenant {
				label = "app.kubernetes.io/component=dynamic-node"
				node.Type = &Ydb_Maintenance.Node_Dynamic{Dynamic: &Ydb_Maintenance.Node_DynamicNode{Tenant: "db"}}
			}
			client := dryRunK8sClient(t, func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet || req.URL.Path != "/api/v1/namespaces/test/pods" || req.URL.Query().Get("labelSelector") != label {
					t.Fatalf("wrong discovery request: %s %s", req.Method, req.URL)
				}
				return dryRunK8sResponse(200, `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"ydb-0","namespace":"test"},"spec":{"hostname":"ydb-0","subdomain":"ydb","nodeName":"worker","containers":[{"name":"ydb-dynamic","ports":[{"name":"interconnect","containerPort":19001}]}]}}]}`), nil
			})
			opts := &K8sRestarterOptions{Namespace: "test"}
			spec := FilterNodeParams{MaxStaticNodeID: DefaultMaxStaticNodeID, SelectedNodeIds: []uint32{1}}
			cluster := ClusterNodesInfo{AllNodes: []*Ydb_Maintenance.Node{node}, TenantToNodeIds: map[string][]uint32{"db": {1}}}
			var got []*Ydb_Maintenance.Node
			var err error
			if tenant {
				r := NewTenantK8sRestarter(zap.NewNop().Sugar(), &TenantK8sRestarterOptions{K8sRestarterOptions: opts})
				r.k8sClient = client
				got, err = r.FilterForDryRun(context.Background(), spec, cluster)
			} else {
				r := NewStorageK8sRestarter(zap.NewNop().Sugar(), &StorageK8sRestarterOptions{K8sRestarterOptions: opts})
				r.k8sClient = client
				got, err = r.FilterForDryRun(context.Background(), spec, cluster)
			}
			if err != nil || len(got) != 1 || got[0].NodeId != 1 {
				t.Fatalf("nodes=%v error=%v", got, err)
			}
		})
	}
}

func TestK8sDryRunPreparationErrors(t *testing.T) {
	r := NewTenantK8sRestarter(zap.NewNop().Sugar(), &TenantK8sRestarterOptions{K8sRestarterOptions: &K8sRestarterOptions{KubeconfigPath: t.TempDir() + "/missing"}})
	if _, err := r.FilterForDryRun(context.Background(), FilterNodeParams{}, ClusterNodesInfo{}); err == nil {
		t.Fatal("missing kubeconfig accepted")
	}
	r.k8sClient = dryRunK8sClient(t, func(*http.Request) (*http.Response, error) {
		return dryRunK8sResponse(403, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`), nil
	})
	if _, err := r.FilterForDryRun(context.Background(), FilterNodeParams{}, ClusterNodesInfo{}); err == nil {
		t.Fatal("pod list failure accepted")
	}
}

func TestK8sPodMappingRejectsSharedHost(t *testing.T) {
	r := k8sRestarter{FQDNToPodName: map[string]string{}}
	r.addPodMapping("worker", "ydb-0")
	r.addPodMapping("worker", "ydb-1")
	r.addPodMapping("worker:19001", "ydb-0")
	if _, err := r.podName("worker", 19002); err == nil {
		t.Fatal("ambiguous hostname accepted")
	}
	if pod, err := r.podName("worker", 19001); err != nil || pod != "ydb-0" {
		t.Fatalf("port mapping failed: pod=%s error=%v", pod, err)
	}
}
