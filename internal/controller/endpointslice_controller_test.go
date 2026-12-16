package controller

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type patchCountingClient struct {
	client.Client
	patches   int
	patchData [][]byte
}

func (c *patchCountingClient) Patch(ctx context.Context, object client.Object, patch client.Patch, options ...client.PatchOption) error {
	data, err := patch.Data(object)
	if err != nil {
		return err
	}
	c.patches++
	c.patchData = append(c.patchData, data)
	return c.Client.Patch(ctx, object, patch, options...)
}

type recordingCPUReader struct {
	nodeNames    []string
	observations map[string]metricsserver.CPUObservation
}

type staticLatencyReader struct {
	snapshots []nodelatency.Snapshot
}

func (r *staticLatencyReader) ReadNodeLatencies(context.Context) ([]nodelatency.Snapshot, error) {
	return r.snapshots, nil
}

func (r *recordingCPUReader) ReadNodeCPU(_ context.Context, nodeName string) (metricsserver.CPUObservation, error) {
	r.nodeNames = append(r.nodeNames, nodeName)
	return r.observations[nodeName], nil
}

func TestReconcilePatchesOnlyHintsOnOptedInKubernetesSlice(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	workerA := "worker-a"
	workerB := "worker-b"
	zoneA := "zone-a"
	zoneB := "zone-b"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Ports = []discoveryv1.EndpointPort{{Name: stringPointer("http"), Port: int32Pointer(8080)}}
	endpointSlice.Endpoints = []discoveryv1.Endpoint{
		{Addresses: []string{"10.0.0.1"}, NodeName: &workerB, Zone: &zoneB},
		{Addresses: []string{"10.0.0.2"}, NodeName: &workerA, Zone: &zoneA},
		{Addresses: []string{"10.0.0.3"}, NodeName: &workerB, Zone: &zoneB},
	}
	want := endpointSlice.DeepCopy()
	want.Endpoints[0].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneB}}}
	want.Endpoints[1].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}
	want.Endpoints[2].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneB}}}
	service := adaptiveService("catalog", "shop")
	nodeA := workerNode(workerA, zoneA, 1000)
	nodeB := workerNode(workerB, zoneB, 1000)

	countingClient := &patchCountingClient{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(endpointSlice, service, nodeA, nodeB).Build(),
	}
	cpuReader := &recordingCPUReader{}
	reconciler := &EndpointSliceReconciler{Client: countingClient, NodeCPUReader: cpuReader}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: endpointSlice.Name, Namespace: endpointSlice.Namespace}}

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}

	wantNodes := []string{workerA, workerB}
	if len(cpuReader.nodeNames) != len(wantNodes) {
		t.Fatalf("CPU reads = %v, want %v", cpuReader.nodeNames, wantNodes)
	}
	for i := range wantNodes {
		if cpuReader.nodeNames[i] != wantNodes[i] {
			t.Fatalf("CPU reads = %v, want %v", cpuReader.nodeNames, wantNodes)
		}
	}
	actual := &discoveryv1.EndpointSlice{}
	if err := countingClient.Get(context.Background(), request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	want.ResourceVersion = actual.ResourceVersion
	if !equality.Semantic.DeepEqual(actual, want) {
		t.Fatalf("EndpointSlice = %#v, want %#v", actual, want)
	}
	if countingClient.patches != 1 {
		t.Fatalf("reconcile made %d patches, want one", countingClient.patches)
	}
	var operations []jsonPatchOperation
	if err := json.Unmarshal(countingClient.patchData[0], &operations); err != nil {
		t.Fatal(err)
	}
	if len(operations) != 4 || operations[0].Path != "/metadata/resourceVersion" {
		t.Fatalf("JSON patch operations = %#v, want resourceVersion test plus three hint changes", operations)
	}
	for i, operation := range operations[1:] {
		wantPath := "/endpoints/" + strconv.Itoa(i) + "/hints"
		if operation.Path != wantPath {
			t.Fatalf("JSON patch operation %d path = %q, want %q", i+1, operation.Path, wantPath)
		}
	}

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if countingClient.patches != 1 {
		t.Fatalf("idempotent reconcile made %d total patches, want one", countingClient.patches)
	}
}

func TestReconcileExpandsOverloadedZoneToHealthyEndpoints(t *testing.T) {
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
		{Addresses: []string{"10.0.0.1"}, NodeName: &workerA, Zone: &zoneA, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
		{Addresses: []string{"10.0.0.2"}, NodeName: &workerB, Zone: &zoneB, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
		{Addresses: []string{"10.0.0.3"}, NodeName: &workerB, Zone: &zoneB, Conditions: discoveryv1.EndpointConditions{Ready: &notReady}},
		{Addresses: []string{"10.0.0.5"}, NodeName: &workerA, Zone: &zoneA, Conditions: discoveryv1.EndpointConditions{Ready: &notReady}, Hints: &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}},
	}
	siblingSlice := kubernetesEndpointSlice("catalog-ipv4-2", "shop", "catalog")
	siblingSlice.Endpoints = []discoveryv1.Endpoint{{
		Addresses: []string{"10.0.0.4"}, NodeName: &workerB, Zone: &zoneB,
		Conditions: discoveryv1.EndpointConditions{Ready: &ready},
	}}
	countingClient := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		endpointSlice,
		siblingSlice,
		adaptiveService("catalog", "shop"),
		workerNode(workerA, zoneA, 1000),
		workerNode(workerB, zoneB, 1000),
	).Build()}
	reconciler := &EndpointSliceReconciler{
		Client: countingClient,
		NodeCPUReader: &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{
			workerA: {UsageMilliCPU: 850},
			workerB: {UsageMilliCPU: 200},
		}},
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: endpointSlice.Name, Namespace: endpointSlice.Namespace}}

	result, err := reconciler.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != metricsRefreshInterval {
		t.Fatalf("requeue after = %v, want %v", result.RequeueAfter, metricsRefreshInterval)
	}

	actual := &discoveryv1.EndpointSlice{}
	if err := countingClient.Get(context.Background(), request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	want := [][]discoveryv1.ForZone{
		{{Name: zoneA}},
		{{Name: zoneA}, {Name: zoneB}},
		{{Name: zoneB}},
		nil,
	}
	for i := range want {
		if want[i] == nil && actual.Endpoints[i].Hints != nil {
			t.Fatalf("endpoint %d hints = %#v, want nil", i, actual.Endpoints[i].Hints)
		}
		if want[i] != nil && (actual.Endpoints[i].Hints == nil || !equality.Semantic.DeepEqual(actual.Endpoints[i].Hints.ForZones, want[i])) {
			t.Fatalf("endpoint %d hints = %#v, want %#v", i, actual.Endpoints[i].Hints, want[i])
		}
	}
	actualSibling := &discoveryv1.EndpointSlice{}
	if err := countingClient.Get(context.Background(), client.ObjectKeyFromObject(siblingSlice), actualSibling); err != nil {
		t.Fatal(err)
	}
	wantSibling := []discoveryv1.ForZone{{Name: zoneA}, {Name: zoneB}}
	if actualSibling.Endpoints[0].Hints == nil || !equality.Semantic.DeepEqual(actualSibling.Endpoints[0].Hints.ForZones, wantSibling) {
		t.Fatalf("sibling endpoint hints = %#v, want %#v", actualSibling.Endpoints[0].Hints, wantSibling)
	}
	if countingClient.patches != 2 {
		t.Fatalf("reconcile made %d patches, want two hint-only slice patches", countingClient.patches)
	}
	secondResult, err := reconciler.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if secondResult.RequeueAfter != metricsRefreshInterval {
		t.Fatalf("idempotent requeue after = %v, want %v", secondResult.RequeueAfter, metricsRefreshInterval)
	}
	if countingClient.patches != 2 {
		t.Fatalf("idempotent reconcile made %d total patches, want two", countingClient.patches)
	}
}

func TestReconcileUsesLatencyCPUAndCooldown(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	workerA, workerB := "worker-a", "worker-b"
	zoneA, zoneB := "zone-a", "zone-b"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{
		{Addresses: []string{"10.0.0.1"}, NodeName: &workerA, Zone: &zoneA},
		{Addresses: []string{"10.0.0.2"}, NodeName: &workerB, Zone: &zoneB},
	}
	countingClient := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		endpointSlice, adaptiveService("catalog", "shop"),
		workerNode(workerA, zoneA, 1000), workerNode(workerB, zoneB, 1000),
	).Build()}
	observedAt := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	currentTime := observedAt
	cpuReader := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{
		workerA: {UsageMilliCPU: 900}, workerB: {UsageMilliCPU: 100},
	}}
	latencyReader := &staticLatencyReader{}
	updateLatencies := func() {
		latencyReader.snapshots = []nodelatency.Snapshot{
			{SourceNode: workerA, ObservedAt: currentTime, Measurements: []nodelatency.Measurement{{NodeName: workerB, EWMAMillis: 1, Reachable: true}}},
			{SourceNode: workerB, ObservedAt: currentTime, Measurements: []nodelatency.Measurement{{NodeName: workerA, EWMAMillis: 1, Reachable: true}}},
		}
	}
	updateLatencies()
	reconciler := &EndpointSliceReconciler{
		Client: countingClient, NodeCPUReader: cpuReader, LatencyReader: latencyReader,
		RoutingStates: NewRoutingStateStore(), Now: func() time.Time { return currentTime },
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(endpointSlice)}

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	actual := &discoveryv1.EndpointSlice{}
	if err := countingClient.Get(context.Background(), request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	wantLocalA := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}
	if !equality.Semantic.DeepEqual(actual.Endpoints[0].Hints, wantLocalA) {
		t.Fatalf("zone-a endpoint hints = %#v, want %#v", actual.Endpoints[0].Hints, wantLocalA)
	}
	wantZoneB := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}, {Name: zoneB}}}
	if !equality.Semantic.DeepEqual(actual.Endpoints[1].Hints, wantZoneB) {
		t.Fatalf("zone-b endpoint hints = %#v, want %#v", actual.Endpoints[1].Hints, wantZoneB)
	}

	cpuReader.observations[workerA] = metricsserver.CPUObservation{UsageMilliCPU: 0}
	cpuReader.observations[workerB] = metricsserver.CPUObservation{UsageMilliCPU: 800}
	currentTime = observedAt.Add(15 * time.Second)
	updateLatencies()
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if countingClient.patches != 1 {
		t.Fatalf("patches during cooldown = %d, want 1", countingClient.patches)
	}

	currentTime = observedAt.Add(105 * time.Second)
	updateLatencies()
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if err := countingClient.Get(context.Background(), request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	wantZoneA := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}, {Name: zoneB}}}
	wantLocalB := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneB}}}
	if !equality.Semantic.DeepEqual(actual.Endpoints[0].Hints, wantZoneA) || !equality.Semantic.DeepEqual(actual.Endpoints[1].Hints, wantLocalB) {
		t.Fatalf("post-stabilization hints = %#v, want expansion toward zone-a", actual.Endpoints)
	}
	if countingClient.patches != 2 {
		t.Fatalf("total patches = %d, want 2", countingClient.patches)
	}
}

func TestReconcileEvictsOverloadedDestinationDuringCooldown(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	workerA, workerB := "worker-a", "worker-b"
	zoneA, zoneB := "zone-a", "zone-b"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Endpoints = []discoveryv1.Endpoint{
		{Addresses: []string{"10.0.0.1"}, NodeName: &workerA, Zone: &zoneA},
		{Addresses: []string{"10.0.0.2"}, NodeName: &workerB, Zone: &zoneB},
	}
	countingClient := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		endpointSlice, adaptiveService("catalog", "shop"),
		workerNode(workerA, zoneA, 1000), workerNode(workerB, zoneB, 1000),
	).Build()}
	observedAt := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	currentTime := observedAt
	cpuReader := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{
		workerA: {UsageMilliCPU: 900}, workerB: {UsageMilliCPU: 100},
	}}
	latencyReader := &staticLatencyReader{}
	updateLatencies := func() {
		latencyReader.snapshots = []nodelatency.Snapshot{
			{SourceNode: workerA, ObservedAt: currentTime, Measurements: []nodelatency.Measurement{{NodeName: workerB, EWMAMillis: 1, Reachable: true}}},
			{SourceNode: workerB, ObservedAt: currentTime, Measurements: []nodelatency.Measurement{{NodeName: workerA, EWMAMillis: 1, Reachable: true}}},
		}
	}
	updateLatencies()
	reconciler := &EndpointSliceReconciler{
		Client: countingClient, NodeCPUReader: cpuReader, LatencyReader: latencyReader,
		RoutingStates: NewRoutingStateStore(), Now: func() time.Time { return currentTime },
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(endpointSlice)}

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	actual := &discoveryv1.EndpointSlice{}
	if err := countingClient.Get(context.Background(), request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	wantLocalA := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}}}
	if !equality.Semantic.DeepEqual(actual.Endpoints[0].Hints, wantLocalA) {
		t.Fatalf("zone-a endpoint hints = %#v, want %#v", actual.Endpoints[0].Hints, wantLocalA)
	}
	wantZoneB := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneA}, {Name: zoneB}}}
	if !equality.Semantic.DeepEqual(actual.Endpoints[1].Hints, wantZoneB) {
		t.Fatalf("zone-b endpoint hints = %#v, want %#v", actual.Endpoints[1].Hints, wantZoneB)
	}

	cpuReader.observations[workerA] = metricsserver.CPUObservation{UsageMilliCPU: 0}
	cpuReader.observations[workerB] = metricsserver.CPUObservation{UsageMilliCPU: 850}
	currentTime = observedAt.Add(15 * time.Second)
	updateLatencies()
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if countingClient.patches != 2 {
		t.Fatalf("overload transition patches = %d, want 2", countingClient.patches)
	}
	if err := countingClient.Get(context.Background(), request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	want := endpointSlice.DeepCopy()
	want.ResourceVersion = actual.ResourceVersion
	want.Endpoints[0].Hints = wantLocalA
	want.Endpoints[1].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: zoneB}}}
	if !equality.Semantic.DeepEqual(actual, want) {
		t.Fatalf("overload transition changed fields beyond intended hints: got %#v, want %#v", actual, want)
	}
	for _, data := range countingClient.patchData {
		var operations []jsonPatchOperation
		if err := json.Unmarshal(data, &operations); err != nil {
			t.Fatal(err)
		}
		for _, op := range operations {
			if op.Operation == "test" && op.Path == "/metadata/resourceVersion" {
				continue
			}
			if op.Path != "/endpoints/0/hints" && op.Path != "/endpoints/1/hints" {
				t.Fatalf("unexpected patch: %+v", op)
			}
		}
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if countingClient.patches != 2 {
		t.Fatalf("repeat reconciliation patched unchanged hints")
	}
	defaulter := &endpointSliceHintDefaulter{reader: countingClient, nodeCPUReader: cpuReader, routingStates: reconciler.RoutingStates}
	admitted := endpointSlice.DeepCopy()
	if err := defaulter.Default(context.Background(), admitted); err != nil {
		t.Fatal(err)
	}
	want.ResourceVersion = admitted.ResourceVersion
	if !equality.Semantic.DeepEqual(admitted, want) {
		t.Fatalf("admission did not retain overload hint plan: %#v", admitted)
	}
	before := admitted.DeepCopy()
	if err := defaulter.Default(context.Background(), admitted); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(before, admitted) {
		t.Fatal("repeated admission changed hints")
	}
}

func TestReconcileIgnoresServiceWithoutAdaptiveMode(t *testing.T) {
	t.Parallel()

	for name, annotations := range map[string]map[string]string{
		"annotation absent": nil,
		"unsupported mode":  {topologyModeAnnotation: "Auto"},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := testScheme(t)
			worker := "worker-a"
			endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
			endpointSlice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &worker}}
			service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
				Name: "catalog", Namespace: "shop", Annotations: annotations,
			}}
			cpuReader := &recordingCPUReader{}
			reconciler := &EndpointSliceReconciler{
				Client:        fake.NewClientBuilder().WithScheme(scheme).WithObjects(endpointSlice, service).Build(),
				NodeCPUReader: cpuReader,
			}

			request := ctrl.Request{NamespacedName: types.NamespacedName{Name: endpointSlice.Name, Namespace: endpointSlice.Namespace}}
			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			if len(cpuReader.nodeNames) != 0 {
				t.Fatalf("CPU reads = %v, want none", cpuReader.nodeNames)
			}
		})
	}
}

func TestReconcileIgnoresSliceManagedByAnotherController(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	worker := "worker-a"
	endpointSlice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	endpointSlice.Labels[discoveryv1.LabelManagedBy] = "another-controller"
	endpointSlice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &worker}}
	cpuReader := &recordingCPUReader{}
	reconciler := &EndpointSliceReconciler{
		Client:        fake.NewClientBuilder().WithScheme(scheme).WithObjects(endpointSlice, adaptiveService("catalog", "shop")).Build(),
		NodeCPUReader: cpuReader,
	}

	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: endpointSlice.Name, Namespace: endpointSlice.Namespace}}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if len(cpuReader.nodeNames) != 0 {
		t.Fatalf("CPU reads = %v, want none", cpuReader.nodeNames)
	}
}

func TestServiceOptInMapsToItsKubernetesEndpointSlices(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	first := kubernetesEndpointSlice("catalog-a", "shop", "catalog")
	second := kubernetesEndpointSlice("catalog-b", "shop", "catalog")
	otherService := kubernetesEndpointSlice("checkout-a", "shop", "checkout")
	foreign := kubernetesEndpointSlice("catalog-foreign", "shop", "catalog")
	foreign.Labels[discoveryv1.LabelManagedBy] = "another-controller"
	reconciler := &EndpointSliceReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(first, second, otherService, foreign).Build(),
	}

	requests := reconciler.requestsForService(context.Background(), adaptiveService("catalog", "shop"))
	want := []types.NamespacedName{
		{Namespace: "shop", Name: "catalog-a"},
		{Namespace: "shop", Name: "catalog-b"},
	}
	if len(requests) != len(want) {
		t.Fatalf("requests = %v, want %v", requests, want)
	}
	for i := range want {
		if requests[i].NamespacedName != want[i] {
			t.Fatalf("requests = %v, want %v", requests, want)
		}
	}
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func kubernetesEndpointSlice(name, namespace, serviceName string) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				discoveryv1.LabelManagedBy:   kubernetesManagedBy,
				discoveryv1.LabelServiceName: serviceName,
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
}

func adaptiveService(name, namespace string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: map[string]string{topologyModeAnnotation: adaptiveTopologyMode},
		},
	}
}

func workerNode(name, zone string, capacityMilliCPU int64) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelTopologyZone: zone}},
		Status: corev1.NodeStatus{Capacity: corev1.ResourceList{
			corev1.ResourceCPU: *resource.NewMilliQuantity(capacityMilliCPU, resource.DecimalSI),
		}},
	}
}
