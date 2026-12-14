package restarters

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	ContainerStorageName = "ydb-storage"
	ContainerDynnodeName = "ydb-dynamic"
	PortInterconnectName = "interconnect"
)

type k8sRestarter struct {
	k8sClient     kubernetes.Interface
	FQDNToPodName map[string]string
	logger        *zap.SugaredLogger
	options       *k8sRestarterOptions
}

type k8sRestarterOptions struct {
	restartDuration time.Duration
}

func newK8sRestarter(logger *zap.SugaredLogger, params *k8sRestarterOptions) k8sRestarter {
	return k8sRestarter{
		k8sClient:     nil, // initialized later
		FQDNToPodName: make(map[string]string),
		logger:        logger,
		options:       params,
	}
}

func (r *k8sRestarter) createK8sClient(kubeconfigPath string) (*kubernetes.Clientset, error) {
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	if err != nil {
		return nil, fmt.Errorf("failed to build kubeconfig from %s: %w", kubeconfigPath, err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create a k8s client from config: %w", err)
	}

	return clientset, nil
}

func podInterconnectPort(p *v1.Pod) int32 {
	for _, container := range p.Spec.Containers {
		if container.Name != ContainerStorageName && container.Name != ContainerDynnodeName {
			continue
		}
		for _, port := range container.Ports {
			if port.Name == PortInterconnectName {
				return port.ContainerPort
			}
		}
	}
	return -1
}

func (r *k8sRestarter) prepareK8sState(ctx context.Context, kubeconfigPath, labelSelector, namespace string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.k8sClient == nil {
		client, err := r.createK8sClient(kubeconfigPath)
		if err != nil {
			return err
		}
		r.k8sClient = client
	}

	pods, err := r.k8sClient.CoreV1().Pods(namespace).List(
		ctx,
		metav1.ListOptions{LabelSelector: labelSelector},
	)
	if err != nil {
		return fmt.Errorf("failed to list pods in namespace %s: %w", namespace, err)
	}

	r.FQDNToPodName = make(map[string]string)
	for _, pod := range pods.Items {
		fullPodFQDN := fmt.Sprintf("%s.%s.%s.svc.cluster.local", pod.Spec.Hostname, pod.Spec.Subdomain, pod.Namespace)
		r.addPodMapping(pod.Name, pod.Name)
		r.addPodMapping(fullPodFQDN, pod.Name)
		r.addPodMapping(pod.Spec.NodeName, pod.Name)
		if icPort := podInterconnectPort(&pod); icPort != -1 {
			r.addPodMapping(fmt.Sprintf("%s:%d", pod.Name, icPort), pod.Name)
			r.addPodMapping(fmt.Sprintf("%s:%d", fullPodFQDN, icPort), pod.Name)
			r.addPodMapping(fmt.Sprintf("%s:%d", pod.Spec.NodeName, icPort), pod.Name)
		}
	}
	return nil
}

func (r *k8sRestarter) addPodMapping(key, podName string) {
	if key == "" {
		return
	}
	if previous, exists := r.FQDNToPodName[key]; exists && previous != podName {
		// Several pods may share a host. Never pick an arbitrary one for a restart.
		r.FQDNToPodName[key] = ""
		return
	}
	r.FQDNToPodName[key] = podName
}

func (r *k8sRestarter) podName(nodeFQDN string, icPort uint32) (string, error) {
	podName, present := r.FQDNToPodName[fmt.Sprintf("%s:%d", nodeFQDN, icPort)]
	if !present {
		podName, present = r.FQDNToPodName[nodeFQDN]
	}
	if !present || podName == "" {
		return "", fmt.Errorf(
			"failed to determine which pod corresponds to node fqdn %s port %d\n"+
				"This is most likely a bug, contact the developers.\n"+
				"If possible, attach logs from invocation with --verbose flag", nodeFQDN, icPort)
	}
	return podName, nil
}

func (r *k8sRestarter) checkPod(ctx context.Context, nodeFQDN string, icPort uint32, namespace string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	podName, err := r.podName(nodeFQDN, icPort)
	if err != nil {
		return err
	}
	if _, err := r.k8sClient.CoreV1().Pods(namespace).Get(ctx, podName, metav1.GetOptions{}); err != nil {
		return fmt.Errorf("failed to get pod %s/%s: %w", namespace, podName, err)
	}
	if err := r.k8sClient.CoreV1().Pods(namespace).Delete(ctx, podName, metav1.DeleteOptions{
		DryRun: []string{metav1.DryRunAll},
	}); err != nil {
		return fmt.Errorf("dry-run deletion of pod %s/%s failed: %w", namespace, podName, err)
	}
	r.logger.Infof("Dry-run Kubernetes access OK: pod %s/%s on %s", namespace, podName, nodeFQDN)
	return nil
}

func (r *k8sRestarter) restartNodeByRestartingPod(nodeFQDN string, icPort uint32, namespace string) error {
	podName, err := r.podName(nodeFQDN, icPort)
	if err != nil {
		return err
	}

	r.logger.Infof("Restarting pod %s on the %s node", podName, nodeFQDN)

	pod, err := r.k8sClient.CoreV1().Pods(namespace).Get(context.TODO(), podName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("pod scheduled for deletion %s not found: %w", podName, err)
	}

	oldUID := pod.UID
	r.logger.Debugf("Pod %s id: %v", podName, oldUID)

	err = r.k8sClient.CoreV1().Pods(namespace).Delete(
		context.TODO(),
		podName,
		metav1.DeleteOptions{},
	)

	return err
}
