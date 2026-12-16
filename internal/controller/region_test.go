package controller

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	api "github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

func TestRegionalReconciliationAndRetainedAdmission(t *testing.T) {
	for _, tc := range []struct {
		mode     string
		fallback bool
	}{
		{adaptiveTopologyMode, false},
		{adaptiveTopologyMode, true},
		{adaptiveRegionOnlyMode, false},
		{adaptiveRegionOnlyMode, true},
	} {
		t.Run(tc.mode+"/"+map[bool]string{false: "scored expansion", true: "regional fallback"}[tc.fallback], func(t *testing.T) {
			fallback := tc.fallback
			ctx := context.Background()
			scheme := testScheme(t)
			if err := api.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			now := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
			service := adaptiveService("catalog", "shop")
			service.Annotations[topologyModeAnnotation] = tc.mode
			slice := kubernetesEndpointSlice("catalog-1", "shop", service.Name)
			objects := []client.Object{service, slice}
			latencies := &staticLatencyReader{}
			for i, zone := range []string{"a", "b", "c"} {
				node := workerNode(zone, zone, 1000)
				node.Labels[corev1.LabelTopologyRegion] = "west"
				if zone == "c" {
					node.Labels[corev1.LabelTopologyRegion] = "north"
				}
				objects = append(objects, node)
				ready := !fallback || zone != "a"
				slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{"10.0.0." + strconv.Itoa(i+1)}, Zone: stringPointer(zone), NodeName: stringPointer(zone), Conditions: discoveryv1.EndpointConditions{Ready: &ready}})
				if !fallback {
					snapshot := nodelatency.Snapshot{SourceNode: zone, ObservedAt: now}
					for _, destination := range []string{"a", "b", "c"} {
						rtt := 1.0
						if destination == "b" {
							rtt = 5
						}
						snapshot.Measurements = append(snapshot.Measurements, nodelatency.Measurement{NodeName: destination, EWMAMillis: rtt, Reachable: true})
					}
					latencies.snapshots = append(latencies.snapshots, snapshot)
				}
			}
			c := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(objects...).Build()}
			r := &EndpointSliceReconciler{Client: c, UsePolicies: true, LatencyReader: latencies, NodeCPUReader: &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{"a": {UsageMilliCPU: 900}, "b": {UsageMilliCPU: 200}}}, Now: func() time.Time { return now }}
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}
			for range 2 {
				if _, err := r.Reconcile(ctx, request); err != nil {
					t.Fatal(err)
				}
			}
			if c.patches != 1 {
				t.Fatalf("patches = %d, want one hint-only change", c.patches)
			}
			var operations []jsonPatchOperation
			if err := json.Unmarshal(c.patchData[0], &operations); err != nil {
				t.Fatal(err)
			}
			for _, op := range operations {
				if op.Operation != "test" && (!strings.HasPrefix(op.Path, "/endpoints/") || !strings.HasSuffix(op.Path, "/hints")) {
					t.Fatalf("non-hint mutation: %+v", op)
				}
			}
			want := slice.DeepCopy()
			if !fallback {
				want.Endpoints[0].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "a"}}}
			}
			want.Endpoints[1].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "a"}, {Name: "b"}}}
			want.Endpoints[2].Hints = &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "c"}}}
			actual := &discoveryv1.EndpointSlice{}
			if err := c.Get(ctx, request.NamespacedName, actual); err != nil {
				t.Fatal(err)
			}
			want.ResourceVersion = actual.ResourceVersion
			if !equality.Semantic.DeepEqual(actual, want) {
				t.Fatalf("reconciled slice differs from hint-only plan: %+v", actual)
			}
			p := &api.AdaptiveLocalityPolicy{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
				t.Fatal(err)
			}
			if fallback && (p.Status.SourceZones[0].State != "Regional" || p.Status.SourceZones[0].FallbackRegion != "west") {
				t.Fatalf("regional status = %+v", p.Status.SourceZones[0])
			}
			// A new admission handler uses persisted regional state without CPU reads.
			d := &endpointSliceHintDefaulter{reader: c, usePolicies: true}
			admitted := slice.DeepCopy()
			for range 2 {
				if err := d.Default(ctx, admitted); err != nil {
					t.Fatal(err)
				}
			}
			want.ResourceVersion = admitted.ResourceVersion
			if !equality.Semantic.DeepEqual(admitted, want) {
				t.Fatalf("admission differs from persisted hint-only plan: %+v", admitted)
			}
			// Neither direct admission nor directly queued requests bypass provenance.
			foreign := slice.DeepCopy()
			foreign.Labels[discoveryv1.LabelManagedBy] = "foreign"
			before := foreign.DeepCopy()
			if err := d.Default(ctx, foreign); err != nil || !equality.Semantic.DeepEqual(before, foreign) {
				t.Fatal("foreign admission mutated")
			}
			delete(service.Annotations, topologyModeAnnotation)
			if err := c.Update(ctx, service); err != nil {
				t.Fatal(err)
			}
			before = slice.DeepCopy()
			if err := d.Default(ctx, slice); err != nil || !equality.Semantic.DeepEqual(before, slice) {
				t.Fatal("non-opted-in admission mutated")
			}
			if _, err := r.Reconcile(ctx, request); err != nil || c.patches != 1 {
				t.Fatal("directly queued non-opted-in reconciliation mutated")
			}
		})
	}
}

func TestRegionOnlyModeAcrossMutationPaths(t *testing.T) {
	for _, path := range []string{"reconciliation", "startup admission", "retained admission", "operator admission"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			service := adaptiveService("catalog", "shop")
			service.Annotations[topologyModeAnnotation] = adaptiveRegionOnlyMode
			slice := kubernetesEndpointSlice("catalog-1", "shop", service.Name)
			objects := []client.Object{service, slice}
			cpu := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{}}
			states := NewRoutingStateStore()
			for i, zone := range []string{"a", "b", "c"} {
				node := workerNode(zone, zone, 1000)
				node.Labels[corev1.LabelTopologyRegion] = "west"
				if zone == "c" {
					node.Labels[corev1.LabelTopologyRegion] = "north"
				}
				objects = append(objects, node)
				cpu.observations[zone] = metricsserver.CPUObservation{UsageMilliCPU: 900}
				slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{"10.0.0." + strconv.Itoa(i+1)}, NodeName: stringPointer(zone), Zone: stringPointer(zone), Hints: &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "a"}, {Name: "b"}, {Name: "c"}}}})
			}
			states.Set(client.ObjectKeyFromObject(service), map[string]policy.ZoneRoutingState{"a": {DestinationZone: "c"}, "b": {}, "c": {}})
			c := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objects...).Build()}
			want := slice.DeepCopy()
			want.Endpoints[0].Hints.ForZones = []discoveryv1.ForZone{{Name: "a"}, {Name: "b"}}
			want.Endpoints[1].Hints.ForZones = []discoveryv1.ForZone{{Name: "a"}, {Name: "b"}}
			want.Endpoints[2].Hints.ForZones = []discoveryv1.ForZone{{Name: "c"}}
			actual := slice.DeepCopy()
			d := &endpointSliceHintDefaulter{reader: c, nodeCPUReader: cpu}
			if path == "retained admission" {
				d.routingStates, d.nodeCPUReader = states, nil
			}
			if path == "operator admission" {
				ctx = admission.NewContextWithRequest(ctx, admission.Request{AdmissionRequest: admissionv1Request(operatorUsername)})
			}
			for range 2 {
				if path == "reconciliation" {
					r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu}
					if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}); err != nil {
						t.Fatal(err)
					}
					if err := c.Get(ctx, client.ObjectKeyFromObject(slice), actual); err != nil {
						t.Fatal(err)
					}
				} else if err := d.Default(ctx, actual); err != nil {
					t.Fatal(err)
				}
				want.ResourceVersion = actual.ResourceVersion
				if !equality.Semantic.DeepEqual(actual, want) {
					t.Fatalf("region-only mutation differs from hint-only plan: %+v", actual)
				}
			}
			if path == "reconciliation" && c.patches != 1 {
				t.Fatalf("idempotent reconciliation made %d patches", c.patches)
			}
		})
	}
}

func TestRegionOnlyModeRespectsMutationBoundary(t *testing.T) {
	for _, boundary := range []string{"unsupported mode", "not opted in", "label only", "foreign slice", "native topology mode", "traffic distribution"} {
		t.Run(boundary, func(t *testing.T) {
			ctx := context.Background()
			service := adaptiveService("catalog", "shop")
			service.Annotations[topologyModeAnnotation] = adaptiveRegionOnlyMode
			slice := kubernetesEndpointSlice("catalog-1", "shop", service.Name)
			slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, Zone: stringPointer("a"), Hints: &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "b"}}}}}
			switch boundary {
			case "unsupported mode":
				service.Annotations[topologyModeAnnotation] = "Region"
			case "not opted in":
				delete(service.Annotations, topologyModeAnnotation)
			case "label only":
				service.Annotations = nil
				service.Labels = map[string]string{topologyModeAnnotation: adaptiveRegionOnlyMode}
			case "foreign slice":
				slice.Labels[discoveryv1.LabelManagedBy] = "foreign"
			case "native topology mode":
				service.Annotations["service.kubernetes.io/topology-mode"] = "Auto"
			case "traffic distribution":
				service.Spec.TrafficDistribution = stringPointer("PreferClose")
			}
			c := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(service, slice).Build()}
			before := slice.DeepCopy()
			d := &endpointSliceHintDefaulter{reader: c}
			r := &EndpointSliceReconciler{Client: c}
			admissionErr := d.Default(ctx, slice)
			_, reconcileErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)})
			if admissionErr != nil || reconcileErr != nil || c.patches != 0 || !equality.Semantic.DeepEqual(slice, before) {
				t.Fatalf("mutation boundary: admission=%v reconciliation=%v patches=%d", admissionErr, reconcileErr, c.patches)
			}
		})
	}
}

func TestChangingTopologyModeUpdatesRegionScope(t *testing.T) {
	ctx := context.Background()
	service := adaptiveService("catalog", "shop")
	slice := kubernetesEndpointSlice("catalog-1", "shop", service.Name)
	objects := []client.Object{service, slice}
	cpu := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{}}
	for i, zone := range []string{"a", "b"} {
		node := workerNode(zone, zone, 1000)
		node.Labels[corev1.LabelTopologyRegion] = "region-" + zone
		objects = append(objects, node)
		cpu.observations[zone] = metricsserver.CPUObservation{UsageMilliCPU: 900}
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{"10.0.0." + strconv.Itoa(i+1)}, NodeName: stringPointer(zone), Zone: stringPointer(zone)})
	}
	c := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objects...).Build()}
	r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu}
	d := &endpointSliceHintDefaulter{reader: c, nodeCPUReader: cpu}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}
	for _, mode := range []string{adaptiveTopologyMode, adaptiveRegionOnlyMode, adaptiveTopologyMode} {
		service.Annotations[topologyModeAnnotation] = mode
		if err := c.Update(ctx, service); err != nil {
			t.Fatal(err)
		}
		want := slice.DeepCopy()
		for i := range want.Endpoints {
			zones := []discoveryv1.ForZone{{Name: "a"}, {Name: "b"}}
			if mode == adaptiveRegionOnlyMode {
				zones = []discoveryv1.ForZone{{Name: *want.Endpoints[i].Zone}}
			}
			want.Endpoints[i].Hints = &discoveryv1.EndpointHints{ForZones: zones}
		}
		for range 2 {
			// Reuse the admission handler across edits to exercise the live annotation.
			if err := d.Default(ctx, slice); err != nil {
				t.Fatal(err)
			}
			want.ResourceVersion = slice.ResourceVersion
			if !equality.Semantic.DeepEqual(slice, want) {
				t.Fatalf("admission did not follow mode %s: %+v", mode, slice)
			}
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			actual := &discoveryv1.EndpointSlice{}
			if err := c.Get(ctx, request.NamespacedName, actual); err != nil {
				t.Fatal(err)
			}
			want.ResourceVersion = actual.ResourceVersion
			if !equality.Semantic.DeepEqual(actual, want) {
				t.Fatalf("reconciliation did not follow mode %s: %+v", mode, actual)
			}
		}
	}
	if c.patches != 3 {
		t.Fatalf("mode transitions made %d patches, want one per change", c.patches)
	}
}
