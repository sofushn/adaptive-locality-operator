package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	sampleInterval = 5 * time.Second
	ewmaHalfLife   = 30 * time.Second
)

type podPeerLister struct {
	client    kubernetes.Interface
	namespace string
}

func (l podPeerLister) ListPeers(ctx context.Context) ([]nodelatency.Peer, error) {
	selector := labels.Set{"app.kubernetes.io/name": nodelatency.AppLabel}.String()
	pods, err := l.client.CoreV1().Pods(l.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}

	// During a DaemonSet rollout two probe pods can briefly represent one node.
	// Choosing the lowest address keeps discovery deterministic until the old pod exits.
	addressByNode := make(map[string]string, len(pods.Items))
	for _, pod := range pods.Items {
		if pod.Spec.NodeName == "" || pod.Status.PodIP == "" || pod.DeletionTimestamp != nil || !podIsReady(pod.Status.Conditions) {
			continue
		}
		current, exists := addressByNode[pod.Spec.NodeName]
		if !exists || pod.Status.PodIP < current {
			addressByNode[pod.Spec.NodeName] = pod.Status.PodIP
		}
	}

	peers := make([]nodelatency.Peer, 0, len(addressByNode))
	for nodeName, address := range addressByNode {
		peers = append(peers, nodelatency.Peer{NodeName: nodeName, Address: address})
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].NodeName < peers[j].NodeName })
	return peers, nil
}

func podIsReady(conditions []corev1.PodCondition) bool {
	for _, condition := range conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func main() {
	nodeName := os.Getenv("NODE_NAME")
	namespace := os.Getenv("POD_NAMESPACE")
	if nodeName == "" || namespace == "" {
		log.Fatal("NODE_NAME and POD_NAMESPACE are required")
	}

	config, err := rest.InClusterConfig()
	if err != nil {
		log.Fatalf("load Kubernetes configuration: %v", err)
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		log.Fatalf("create Kubernetes client: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	store := &nodelatency.Store{}
	collector := nodelatency.Collector{
		SourceNode: nodeName,
		Peers:      podPeerLister{client: client, namespace: namespace},
		Prober: nodelatency.HTTPProber{Client: &http.Client{
			Timeout: time.Second,
		}},
	}
	smoother, err := nodelatency.NewEWMASmoother(ewmaHalfLife)
	if err != nil {
		log.Fatalf("create latency EWMA: %v", err)
	}

	go sample(ctx, collector, smoother, store)
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", nodelatency.Port),
		Handler:           nodelatency.Handler(store),
		ReadHeaderTimeout: 2 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("shut down HTTP server: %v", err)
		}
	}()

	log.Printf("node latency probe listening on node %q", nodeName)
	log.Printf("latency probe configured source=%q namespace=%q sampleInterval=%s ewmaHalfLife=%s requestTimeout=%s",
		nodeName, namespace, sampleInterval, ewmaHalfLife, time.Second)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("serve node latency probe: %v", err)
	}
}

func sample(ctx context.Context, collector nodelatency.Collector, smoother *nodelatency.EWMASmoother, store *nodelatency.Store) {
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	for {
		snapshot, err := collector.Collect(ctx)
		if err != nil {
			log.Printf("collect node latency: %v", err)
		} else {
			snapshot = smoother.Apply(snapshot)
			store.Set(snapshot)
			log.Printf("measured node latency source=%q bestByRTT=%q bestByEWMA=%q destinations=%d",
				snapshot.SourceNode, snapshot.BestNodeByRTT, snapshot.BestNodeByEWMA, len(snapshot.Measurements))
			for _, measurement := range snapshot.Measurements {
				log.Printf("node latency sample source=%q destination=%q reachable=%t rttMillis=%.3f ewmaMillis=%.3f error=%q",
					snapshot.SourceNode, measurement.NodeName, measurement.Reachable,
					measurement.RTTMillis, measurement.EWMAMillis, measurement.Error)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
