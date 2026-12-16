package main

import (
	"context"
	"reflect"
	"testing"

	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestPodPeerListerReturnsOneReadyProbePerNode(t *testing.T) {
	t.Parallel()

	ready := []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	notReady := []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	probe := func(name, node, address string, conditions []corev1.PodCondition) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "thesis-system",
				Labels: map[string]string{"app.kubernetes.io/name": nodelatency.AppLabel},
			},
			Spec:   corev1.PodSpec{NodeName: node},
			Status: corev1.PodStatus{PodIP: address, Conditions: conditions},
		}
	}
	client := fake.NewSimpleClientset(
		probe("worker-b-probe", "worker-b", "10.0.0.3", ready),
		probe("worker-a-new", "worker-a", "10.0.0.2", ready),
		probe("worker-a-old", "worker-a", "10.0.0.1", ready),
		probe("worker-c-pending", "worker-c", "10.0.0.4", notReady),
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "unrelated", Namespace: "thesis-system",
			Labels: map[string]string{"app.kubernetes.io/name": "other"},
		}},
	)

	got, err := (podPeerLister{client: client, namespace: "thesis-system"}).ListPeers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []nodelatency.Peer{
		{NodeName: "worker-a", Address: "10.0.0.1"},
		{NodeName: "worker-b", Address: "10.0.0.3"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("peers = %#v, want %#v", got, want)
	}
}
