package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// NodeLatencyReader obtains the latest directed measurements from node probes.
type NodeLatencyReader interface {
	ReadNodeLatencies(context.Context) ([]nodelatency.Snapshot, error)
}

type probeLatencyReader struct {
	reader     client.Reader
	httpClient *http.Client
	namespace  string
}

// NewProbeLatencyReader reads latency snapshots directly from ready probe pods.
func NewProbeLatencyReader(reader client.Reader, httpClient *http.Client, namespace string) NodeLatencyReader {
	return &probeLatencyReader{reader: reader, httpClient: httpClient, namespace: namespace}
}

func (r *probeLatencyReader) ReadNodeLatencies(ctx context.Context) ([]nodelatency.Snapshot, error) {
	pods := &corev1.PodList{}
	if err := r.reader.List(ctx, pods, client.InNamespace(r.namespace), client.MatchingLabels{
		"app.kubernetes.io/name": nodelatency.AppLabel,
	}); err != nil {
		return nil, err
	}
	sort.Slice(pods.Items, func(i, j int) bool {
		if pods.Items[i].Spec.NodeName != pods.Items[j].Spec.NodeName {
			return pods.Items[i].Spec.NodeName < pods.Items[j].Spec.NodeName
		}
		return pods.Items[i].Name < pods.Items[j].Name
	})
	probePods := make([]*corev1.Pod, 0, len(pods.Items))
	seenNodes := make(map[string]struct{}, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName == "" || pod.Status.PodIP == "" || !podReady(pod.Status.Conditions) {
			continue
		}
		if _, exists := seenNodes[pod.Spec.NodeName]; exists {
			continue
		}
		seenNodes[pod.Spec.NodeName] = struct{}{}
		probePods = append(probePods, pod)
	}
	log.FromContext(ctx).V(1).Info("discovered ready latency probes",
		"listedPods", len(pods.Items), "selectedProbes", len(probePods))

	type result struct {
		snapshot nodelatency.Snapshot
		err      error
	}
	results := make([]result, len(probePods))
	var reads sync.WaitGroup
	for i, pod := range probePods {
		reads.Add(1)
		go func() {
			defer reads.Done()
			results[i].snapshot, results[i].err = r.readSnapshot(ctx, pod.Status.PodIP, pod.Spec.NodeName)
		}()
	}
	reads.Wait()

	snapshots := make([]nodelatency.Snapshot, 0, len(results))
	for _, result := range results {
		if result.err != nil {
			// The node's paths become missing measurements for the planner
			// instead of aborting evaluation for every zone.
			observationFailures.WithLabelValues("latency").Inc()
			log.FromContext(ctx).Error(result.err, "latency probe unavailable; treating its paths as missing measurements")
			continue
		}
		if result.snapshot.SourceNode != "" {
			snapshots = append(snapshots, result.snapshot)
			log.FromContext(ctx).V(1).Info("read node latency snapshot",
				"sourceNode", result.snapshot.SourceNode,
				"observedAt", result.snapshot.ObservedAt,
				"age", time.Since(result.snapshot.ObservedAt).Round(time.Millisecond),
				"measurements", len(result.snapshot.Measurements),
				"bestNodeByEWMA", result.snapshot.BestNodeByEWMA)
		}
	}
	return snapshots, nil
}

func (r *probeLatencyReader) readSnapshot(ctx context.Context, address, nodeName string) (nodelatency.Snapshot, error) {
	endpoint := url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(address, strconv.Itoa(nodelatency.Port)),
		Path:   "/measurements",
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nodelatency.Snapshot{}, err
	}
	response, err := r.httpClient.Do(request)
	if err != nil {
		return nodelatency.Snapshot{}, fmt.Errorf("read latency probe on node %q: %w", nodeName, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, response.Body)
		return nodelatency.Snapshot{}, fmt.Errorf("latency probe on node %q returned HTTP %d", nodeName, response.StatusCode)
	}
	var snapshot nodelatency.Snapshot
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&snapshot); err != nil {
		return nodelatency.Snapshot{}, fmt.Errorf("decode latency probe on node %q: %w", nodeName, err)
	}
	if snapshot.SourceNode != nodeName {
		return nodelatency.Snapshot{}, fmt.Errorf("latency probe on node %q reported source %q", nodeName, snapshot.SourceNode)
	}
	return snapshot, nil
}

type cachedLatency struct {
	latency    policy.NodeLatency
	acceptedAt time.Time
}

// LatencyGrace reuses a node pair's last accepted latency for up to the grace
// period when an evaluation has none, so one late, failed, or timed-out probe
// does not widen routing. Longer gaps still become missing
// observations. It mirrors graceCPUReader.
type LatencyGrace struct {
	grace time.Duration
	mu    sync.Mutex
	last  map[string]cachedLatency
}

// NewLatencyGrace returns a cache with the operator's latency observation grace period.
func NewLatencyGrace() *LatencyGrace {
	return &LatencyGrace{grace: latencyObservationGrace, last: make(map[string]cachedLatency)}
}

// fill records the accepted measurements and appends every pair that has none
// now but had one within the grace period.
func (g *LatencyGrace) fill(now time.Time, accepted []policy.NodeLatency) []policy.NodeLatency {
	if g == nil {
		return accepted
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	current := make(map[string]struct{}, len(accepted))
	for _, latency := range accepted {
		pair := latency.SourceNode + "\x00" + latency.DestinationNode
		current[pair] = struct{}{}
		g.last[pair] = cachedLatency{latency: latency, acceptedAt: now}
	}
	for pair, cached := range g.last {
		if now.Sub(cached.acceptedAt) > g.grace {
			delete(g.last, pair)
		} else if _, observed := current[pair]; !observed {
			accepted = append(accepted, cached.latency)
		}
	}
	return accepted
}

func podReady(conditions []corev1.PodCondition) bool {
	for _, condition := range conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}
