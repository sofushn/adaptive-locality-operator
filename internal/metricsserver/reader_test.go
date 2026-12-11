package metricsserver

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	metricv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
	metricsfake "k8s.io/metrics/pkg/client/clientset/versioned/fake"
)

func TestReadNodeCPU(t *testing.T) {
	t.Parallel()

	timestamp := time.Date(2026, time.August, 31, 12, 0, 0, 0, time.UTC)
	window := 15 * time.Second
	nodeMetrics := &metricv1beta1.NodeMetrics{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-a"},
		Timestamp:  metav1.NewTime(timestamp),
		Window:     metav1.Duration{Duration: window},
		Usage: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1250m"),
		},
	}
	client := metricsfake.NewSimpleClientset()
	client.PrependReactor("get", "nodes", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nodeMetrics, nil
	})

	observation, err := NewReader(client).ReadNodeCPU(context.Background(), "worker-a")
	if err != nil {
		t.Fatal(err)
	}

	want := CPUObservation{UsageMilliCPU: 1250, Timestamp: timestamp, Window: window}
	if observation != want {
		t.Fatalf("observation = %#v, want %#v", observation, want)
	}
}

func TestReadNodeCPUReturnsNotFound(t *testing.T) {
	t.Parallel()

	_, err := NewReader(metricsfake.NewSimpleClientset()).ReadNodeCPU(context.Background(), "missing")
	if !apierrors.IsNotFound(err) {
		t.Fatalf("error = %v, want NotFound", err)
	}
}

func TestReadNodeCPUPropagatesAPIError(t *testing.T) {
	t.Parallel()

	want := errors.New("metrics API unavailable")
	client := metricsfake.NewSimpleClientset()
	client.PrependReactor("get", "nodes", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, want
	})

	_, err := NewReader(client).ReadNodeCPU(context.Background(), "worker-a")
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}
