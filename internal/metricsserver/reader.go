// Package metricsserver reads resource observations from Kubernetes Metrics Server.
package metricsserver

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
)

// CPUObservation is a normalized Node CPU observation from Metrics Server.
type CPUObservation struct {
	UsageMilliCPU int64
	Timestamp     time.Time
	Window        time.Duration
}

// Reader fetches Node resource observations from Metrics Server.
type Reader struct {
	client metricsclient.Interface
}

// NewReader creates a Metrics Server reader.
func NewReader(client metricsclient.Interface) *Reader {
	return &Reader{client: client}
}

// ReadNodeCPU fetches the latest CPU observation for nodeName.
func (r *Reader) ReadNodeCPU(ctx context.Context, nodeName string) (CPUObservation, error) {
	metrics, err := r.client.MetricsV1beta1().NodeMetricses().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return CPUObservation{}, err
	}

	return CPUObservation{
		UsageMilliCPU: metrics.Usage.Cpu().MilliValue(),
		Timestamp:     metrics.Timestamp.Time,
		Window:        metrics.Window.Duration,
	}, nil
}
