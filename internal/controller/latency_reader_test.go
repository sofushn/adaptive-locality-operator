package controller

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestProbeLatencyReaderReadsReadyProbeSnapshots(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "probe-a", Namespace: "thesis-system",
			Labels: map[string]string{"app.kubernetes.io/name": nodelatency.AppLabel},
		},
		Spec: corev1.PodSpec{NodeName: "worker-a"},
		Status: corev1.PodStatus{
			PodIP:      "10.42.0.2",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	duplicate := pod.DeepCopy()
	duplicate.Name = "probe-z"
	duplicate.Status.PodIP = "10.42.0.3"
	httpClient := &http.Client{Transport: readerRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host != "10.42.0.2:8080" || request.URL.Path != "/measurements" {
			t.Fatalf("request URL = %s", request.URL)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"sourceNode":"worker-a","observedAt":"2026-09-04T12:00:00Z","measurements":[]}`)),
		}, nil
	})}
	reader := NewProbeLatencyReader(
		fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, duplicate).Build(), httpClient, "thesis-system",
	)

	snapshots, err := reader.ReadNodeLatencies(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 || snapshots[0].SourceNode != "worker-a" {
		t.Fatalf("snapshots = %#v", snapshots)
	}
}

type readerRoundTripper func(*http.Request) (*http.Response, error)

func (f readerRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestProbeLatencyReaderSkipsUnavailableProbe(t *testing.T) {
	scheme := testScheme(t)
	probe := func(name, node, ip string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "thesis-system", Labels: map[string]string{"app.kubernetes.io/name": nodelatency.AppLabel}},
			Spec:       corev1.PodSpec{NodeName: node},
			Status:     corev1.PodStatus{PodIP: ip, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
	}
	httpClient := &http.Client{Transport: readerRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host == "10.42.0.3:8080" {
			return nil, errors.New("connection refused")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"sourceNode":"worker-a","observedAt":"2026-09-29T12:00:00Z","measurements":[]}`)),
		}, nil
	})}
	reader := NewProbeLatencyReader(fake.NewClientBuilder().WithScheme(scheme).WithObjects(probe("probe-a", "worker-a", "10.42.0.2"), probe("probe-b", "worker-b", "10.42.0.3")).Build(), httpClient, "thesis-system")
	failures := testutil.ToFloat64(observationFailures.WithLabelValues("latency"))

	snapshots, err := reader.ReadNodeLatencies(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 || snapshots[0].SourceNode != "worker-a" {
		t.Fatalf("snapshots = %#v", snapshots)
	}
	if got := testutil.ToFloat64(observationFailures.WithLabelValues("latency")) - failures; got != 1 {
		t.Fatalf("latency failures = %v, want 1", got)
	}
}
