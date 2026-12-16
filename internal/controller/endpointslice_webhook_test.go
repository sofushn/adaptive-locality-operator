package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	api "github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

func TestWebhookWritesOnlySameZoneHintsForOptedInService(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	zoneA := "zone-a"
	zoneB := "zone-b"
	nodeName := "worker-a"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Ports = []discoveryv1.EndpointPort{{Name: stringPointer("http"), Port: int32Pointer(8080)}}
	endpointSlice.Endpoints = []discoveryv1.Endpoint{
		{Addresses: []string{"10.0.0.1"}, Zone: &zoneA, NodeName: &nodeName},
		{Addresses: []string{"10.0.0.2"}, Zone: &zoneB, NodeName: &nodeName},
	}
	before := endpointSlice.DeepCopy()
	defaulter := &endpointSliceHintDefaulter{
		reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(adaptiveService("catalog", "shop")).Build(),
	}

	if err := defaulter.Default(context.Background(), endpointSlice); err != nil {
		t.Fatal(err)
	}

	want := before.DeepCopy()
	want.Endpoints[0].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}
	want.Endpoints[1].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneB}}}
	if !equality.Semantic.DeepEqual(endpointSlice, want) {
		t.Fatalf("mutated EndpointSlice = %#v, want %#v", endpointSlice, want)
	}

	firstResult := endpointSlice.DeepCopy()
	if err := defaulter.Default(context.Background(), endpointSlice); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(endpointSlice, firstResult) {
		t.Fatal("second admission changed an already-correct EndpointSlice")
	}
}

func TestWebhookIgnoresServiceWithoutOptIn(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	zone := "zone-a"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, Zone: &zone}}
	before := endpointSlice.DeepCopy()
	defaulter := &endpointSliceHintDefaulter{
		reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "catalog", Namespace: "shop"}},
		).Build(),
	}

	if err := defaulter.Default(context.Background(), endpointSlice); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(endpointSlice, before) {
		t.Fatalf("non-opted-in EndpointSlice changed from %#v to %#v", before, endpointSlice)
	}
}

func TestWebhookReplacesNativeControllerHints(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	zoneA := "zone-a"
	zoneB := "zone-b"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{{
		Addresses: []string{"10.0.0.1"},
		Zone:      &zoneA,
		Hints:     &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneB}}},
	}}
	defaulter := &endpointSliceHintDefaulter{
		reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(adaptiveService("catalog", "shop")).Build(),
	}
	ctx := admission.NewContextWithRequest(context.Background(), admission.Request{
		AdmissionRequest: admissionv1Request("system:serviceaccount:kube-system:endpointslice-controller"),
	})

	if err := defaulter.Default(ctx, endpointSlice); err != nil {
		t.Fatal(err)
	}
	want := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}
	if !equality.Semantic.DeepEqual(endpointSlice.Endpoints[0].Hints, want) {
		t.Fatalf("native controller hints = %#v, want %#v", endpointSlice.Endpoints[0].Hints, want)
	}
}

func TestWebhookEnforcesAdaptiveExpansionOnNativeControllerWrite(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	workerA := "worker-a"
	workerB := "worker-b"
	zoneA := "zone-a"
	zoneB := "zone-b"
	ready := true
	notReady := false
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{
		{Addresses: []string{"10.0.0.1"}, Zone: &zoneA, NodeName: &workerA, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
		{Addresses: []string{"10.0.0.2"}, Zone: &zoneB, NodeName: &workerB, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
		{Addresses: []string{"10.0.0.3"}, Zone: &zoneA, NodeName: &workerA, Conditions: discoveryv1.EndpointConditions{Ready: &notReady}, Hints: &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}},
	}
	defaulter := &endpointSliceHintDefaulter{
		reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			adaptiveService("catalog", "shop"),
			workerNode(workerA, zoneA, 1000),
			workerNode(workerB, zoneB, 1000),
		).Build(),
		nodeCPUReader: &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{
			workerA: {UsageMilliCPU: 850},
			workerB: {UsageMilliCPU: 200},
		}},
	}
	ctx := admission.NewContextWithRequest(context.Background(), admission.Request{
		AdmissionRequest: admissionv1Request("system:serviceaccount:kube-system:endpointslice-controller"),
	})

	if err := defaulter.Default(ctx, endpointSlice); err != nil {
		t.Fatal(err)
	}
	want := []*discoveryv1.EndpointHints{
		{ForZones: []discoveryv1.ForZone{{Name: zoneA}}},
		{ForZones: []discoveryv1.ForZone{{Name: zoneA}, {Name: zoneB}}},
		nil,
	}
	for i := range want {
		if !equality.Semantic.DeepEqual(endpointSlice.Endpoints[i].Hints, want[i]) {
			t.Fatalf("endpoint %d hints = %#v, want %#v", i, endpointSlice.Endpoints[i].Hints, want[i])
		}
	}
	firstResult := endpointSlice.DeepCopy()
	if err := defaulter.Default(ctx, endpointSlice); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(endpointSlice, firstResult) {
		t.Fatal("second adaptive admission changed an already-correct EndpointSlice")
	}
}

func TestWebhookEnforcesRetainedLatencyRoutingState(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	workerA, workerB := "worker-a", "worker-b"
	zoneA, zoneB := "zone-a", "zone-b"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{
		{Addresses: []string{"10.0.0.1"}, Zone: &zoneA, NodeName: &workerA},
		{Addresses: []string{"10.0.0.2"}, Zone: &zoneB, NodeName: &workerB},
	}
	states := NewRoutingStateStore()
	states.Set(client.ObjectKey{Namespace: "shop", Name: "catalog"}, map[string]policy.ZoneRoutingState{
		zoneA: {DestinationZone: zoneB},
		zoneB: {DestinationZone: zoneB},
	})
	defaulter := &endpointSliceHintDefaulter{
		reader:        fake.NewClientBuilder().WithScheme(scheme).WithObjects(adaptiveService("catalog", "shop")).Build(),
		routingStates: states,
	}

	if err := defaulter.Default(context.Background(), endpointSlice); err != nil {
		t.Fatal(err)
	}
	wantLocal := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}
	if !equality.Semantic.DeepEqual(endpointSlice.Endpoints[0].Hints, wantLocal) {
		t.Fatalf("zone-a endpoint hints = %#v, want %#v", endpointSlice.Endpoints[0].Hints, wantLocal)
	}
	want := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}, {Name: zoneB}}}
	if !equality.Semantic.DeepEqual(endpointSlice.Endpoints[1].Hints, want) {
		t.Fatalf("zone-b endpoint hints = %#v, want %#v", endpointSlice.Endpoints[1].Hints, want)
	}
}

func TestWebhookPreservesOperatorHintPlan(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	zoneA := "zone-a"
	zoneB := "zone-b"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{{
		Addresses: []string{"10.0.0.1"},
		Zone:      &zoneA,
		Hints: &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{
			{Name: zoneA},
			{Name: zoneB},
		}},
	}}
	before := endpointSlice.DeepCopy()
	defaulter := &endpointSliceHintDefaulter{
		reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(adaptiveService("catalog", "shop")).Build(),
	}
	ctx := admission.NewContextWithRequest(context.Background(), admission.Request{
		AdmissionRequest: admissionv1Request(operatorUsername),
	})

	if err := defaulter.Default(ctx, endpointSlice); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(endpointSlice, before) {
		t.Fatalf("operator hint plan changed from %#v to %#v", before, endpointSlice)
	}
}

func TestWebhookIgnoresSliceManagedByAnotherController(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	zone := "zone-a"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Labels[discoveryv1.LabelManagedBy] = "another-controller"
	endpointSlice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, Zone: &zone}}
	before := endpointSlice.DeepCopy()
	defaulter := &endpointSliceHintDefaulter{
		reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(adaptiveService("catalog", "shop")).Build(),
	}

	if err := defaulter.Default(context.Background(), endpointSlice); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(endpointSlice, before) {
		t.Fatalf("foreign EndpointSlice changed from %#v to %#v", before, endpointSlice)
	}
}

func stringPointer(value string) *string { return &value }
func int32Pointer(value int32) *int32    { return &value }

func admissionv1Request(username string) admissionv1.AdmissionRequest {
	return admissionv1.AdmissionRequest{UserInfo: authenticationv1.UserInfo{Username: username}}
}

func TestWebhookFailsOpen(t *testing.T) {
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zoneA := "zone-a"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, Zone: &zoneA}}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(adaptiveService("catalog", "shop")).WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
		if _, ok := object.(*api.AdaptiveLocalityPolicy); ok {
			return errors.New("API unavailable")
		}
		return c.Get(ctx, key, object, options...)
	}}).Build()
	defaulter := &endpointSliceHintDefaulter{reader: reader, usePolicies: true}
	before := endpointSlice.DeepCopy()
	failures := testutil.ToFloat64(admissionFailures.WithLabelValues("shop", "catalog"))

	// Rejecting would block the native controller's membership update.
	if err := defaulter.Default(context.Background(), endpointSlice); err != nil {
		t.Fatalf("admission rejected native write: %v", err)
	}
	if !equality.Semantic.DeepEqual(endpointSlice, before) {
		t.Fatalf("failed admission mutated EndpointSlice: %#v", endpointSlice)
	}
	if got := testutil.ToFloat64(admissionFailures.WithLabelValues("shop", "catalog")) - failures; got != 1 {
		t.Fatalf("admission failures = %v, want 1", got)
	}
}
