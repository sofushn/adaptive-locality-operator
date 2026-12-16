package controller

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	api "github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestSettingsInheritance(t *testing.T) {
	rtt, cpu, zero := 2.0, 40.0, 0.0
	defaults := api.Settings{Scoring: api.Scoring{RTTWeight: &rtt, CPUWeight: &cpu}, Observations: api.Observations{MaxAge: &metav1.Duration{Duration: 20 * time.Second}}}
	override := api.Settings{Scoring: api.Scoring{CPUWeight: &zero}, Switching: api.Switching{LocalReturnStabilization: &metav1.Duration{}, Cooldown: &metav1.Duration{Duration: time.Minute}}}
	got, age, err := effectiveSettings(defaults, override)
	want := policy.LatencyConfig{DestinationCPURecoveryLimit: .75, LocalReturnStabilization: 0, DestinationCPUCapacityLimit: .85, RTTWeight: 2, CPUWeight: 0, LocalityPenalty: 5, SwitchMargin: 2, Cooldown: time.Minute,
		LocalExpansionLimit: .75, AccountMovedLoad: true, SpreadOnLocalLoss: true, OverflowSettle: overflowSettle}
	if err != nil || got != want || age != 20*time.Second {
		t.Fatalf("settings = %+v, %v, %v; want %+v, 20s", got, age, err, want)
	}
	negative := -1.0
	for _, invalid := range []api.Settings{{Scoring: api.Scoring{RTTWeight: &negative}}, {Observations: api.Observations{MaxAge: &metav1.Duration{}}}, {Switching: api.Switching{Cooldown: &metav1.Duration{Duration: -time.Second}}}} {
		if _, _, err := effectiveSettings(invalid); err == nil {
			t.Fatal("accepted invalid settings")
		}
	}
}

func TestAutomaticPolicyWithoutEndpoints(t *testing.T) {
	for _, mode := range []string{adaptiveTopologyMode, adaptiveRegionOnlyMode} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			scheme := testScheme(t)
			if err := api.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			service := adaptiveService("catalog", "shop")
			service.Annotations[topologyModeAnnotation] = mode
			service.UID = "catalog-uid"
			c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(service).Build()
			r := &servicePolicyReconciler{slices: &EndpointSliceReconciler{Client: c}}
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(service)}
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			p := &api.AdaptiveLocalityPolicy{}
			if err := c.Get(ctx, request.NamespacedName, p); err != nil {
				t.Fatal(err)
			}
			if p.Spec.ServiceRef.Name != service.Name || metav1.GetControllerOf(p).UID != service.UID {
				t.Fatalf("incorrect association: %+v", p)
			}
			before := p.DeepCopyObject()
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, request.NamespacedName, p); err != nil {
				t.Fatal(err)
			}
			if !equality.Semantic.DeepEqual(before, p) {
				t.Fatal("unchanged reconcile rewrote automatic policy")
			}
			if meta.FindStatusCondition(p.Status.Conditions, "HintsApplied").Reason != "NoEndpointSlices" {
				t.Fatalf("status = %+v", p.Status)
			}
			other := service.DeepCopy()
			other.UID = "replacement"
			if _, err := ensureServicePolicy(ctx, c, c, other); err == nil {
				t.Fatal("adopted a policy owned by another Service UID")
			}
		})
	}
}

func TestPolicyRoutingPersistenceAndOverrides(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	service := adaptiveService("catalog", "shop")
	service.UID = "catalog-uid"
	workerA, workerB, zoneA, zoneB := "worker-a", "worker-b", "zone-a", "zone-b"
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &workerA, Zone: &zoneA}, {Addresses: []string{"10.0.0.2"}, NodeName: &workerB, Zone: &zoneB}}
	defaults := &api.AdaptiveLocalityConfig{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: api.Settings{Switching: api.Switching{Cooldown: &metav1.Duration{Duration: time.Minute}}}}
	c := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(service, slice, defaults, workerNode(workerA, zoneA, 1000), workerNode(workerB, zoneB, 1000)).Build()}
	now := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	cpu := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{workerA: {UsageMilliCPU: 900}, workerB: {UsageMilliCPU: 100}}}
	latency := &staticLatencyReader{}
	refresh := func() {
		latency.snapshots = []nodelatency.Snapshot{{SourceNode: workerA, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: workerB, EWMAMillis: 1, Reachable: true}}}, {SourceNode: workerB, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: workerA, EWMAMillis: 1, Reachable: true}}}}
	}
	refresh()
	r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu, LatencyReader: latency, UsePolicies: true, Now: func() time.Time { return now }}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	p := &api.AdaptiveLocalityPolicy{}
	key := client.ObjectKeyFromObject(service)
	if err := c.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	expansionCPU, destinationCPU := .9, .1
	want := api.SourceZone{CapacityBlocked: true, Name: zoneA, State: "Expanded", DestinationZone: zoneB, Reason: "initial-selection", LastTransitionTime: metav1.NewTime(now), ExpansionCPU: &expansionCPU, ExpansionDestinationCPU: &destinationCPU, Candidates: []api.Candidate{{CapacityEligible: true, DestinationZone: zoneA, CPUUtilization: .9, Score: 22.5}, {CapacityEligible: true, DestinationZone: zoneB, MeanEWMARTTMillis: 1, CPUUtilization: .1, Score: 8.5}}}
	if !equality.Semantic.DeepEqual(p.Status.SourceZones[0], want) {
		t.Fatalf("zone = %+v, want %+v", p.Status.SourceZones[0], want)
	}
	if !meta.IsStatusConditionTrue(p.Status.Conditions, "HintsApplied") || !meta.IsStatusConditionTrue(p.Status.Conditions, "ObservationsAvailable") {
		t.Fatalf("conditions = %+v", p.Status.Conditions)
	}
	// A fresh admission handler restores the persisted plan with no process state.
	d := &endpointSliceHintDefaulter{reader: c, usePolicies: true}
	admitted := slice.DeepCopy()
	if err := d.Default(ctx, admitted); err != nil {
		t.Fatal(err)
	}
	if admitted.Endpoints[1].Hints == nil || len(admitted.Endpoints[1].Hints.ForZones) != 2 {
		t.Fatalf("persisted hints not restored: %+v", admitted.Endpoints)
	}
	unchanged := admitted.DeepCopy()
	if err := d.Default(ctx, admitted); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(unchanged, admitted) {
		t.Fatal("admission not idempotent")
	}
	for i := range admitted.Endpoints {
		admitted.Endpoints[i].Hints = slice.Endpoints[i].Hints
	}
	if !reflect.DeepEqual(admitted, slice) {
		t.Fatal("admission changed fields outside hints")
	}
	// Even with an existing policy, foreign slices and disabled Services are untouched.
	foreign := slice.DeepCopy()
	foreign.Labels[discoveryv1.LabelManagedBy] = "foreign"
	beforeForeign := foreign.DeepCopy()
	if err := d.Default(ctx, foreign); err != nil || !reflect.DeepEqual(beforeForeign, foreign) {
		t.Fatal("foreign admission mutated")
	}
	// No in-memory store is configured: a new reconciliation must retain cooldown
	// from status; local return additionally starts a persisted observation window.
	cpu.observations[workerA] = metricsserver.CPUObservation{UsageMilliCPU: 0}
	cpu.observations[workerB] = metricsserver.CPUObservation{UsageMilliCPU: 800}
	now = now.Add(45 * time.Second)
	refresh()
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	if p.Status.SourceZones[0].Reason != "local-return-stabilizing" || p.Status.SourceZones[0].LocalReturnSince == nil || c.patches != 1 {
		t.Fatalf("contraction window not persisted: %+v, patches %d", p.Status, c.patches)
	}
	// An explicit zero overrides the cluster default; omitted fields inherit.
	p.Spec.Switching.Cooldown = &metav1.Duration{}
	p.Spec.Switching.LocalReturnStabilization = &metav1.Duration{}
	if err := c.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	if p.Status.SourceZones[0].State != "Local" || c.patches != 2 {
		t.Fatalf("override not applied: %+v", p.Status)
	}
	// Failed observations must not leave HintsApplied=True for the latest run.
	r.LatencyReader = failingLatencyReader{}
	if _, err := r.Reconcile(ctx, request); err == nil {
		t.Fatal("expected read failure")
	}
	if err := c.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	if !meta.IsStatusConditionFalse(p.Status.Conditions, "HintsApplied") || len(p.Status.SourceZones) != 2 {
		t.Fatalf("failure lost retained state or claimed success: %+v", p.Status)
	}
	delete(service.Annotations, topologyModeAnnotation)
	if err := c.Update(ctx, service); err != nil {
		t.Fatal(err)
	}
	disabled := slice.DeepCopy()
	if err := d.Default(ctx, disabled); err != nil || !reflect.DeepEqual(disabled, slice) {
		t.Fatal("disabled Service admission mutated")
	}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	if c.patches != 2 {
		t.Fatal("disabled Service reconciled hints")
	}
	serviceReconciler := &servicePolicyReconciler{slices: r}
	if _, err := serviceReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	if meta.FindStatusCondition(p.Status.Conditions, "HintsApplied").Reason != "ServiceNotOptedIn" {
		t.Fatalf("disabled status = %+v", p.Status)
	}
}

type failingLatencyReader struct{}

func (failingLatencyReader) ReadNodeLatencies(context.Context) ([]nodelatency.Snapshot, error) {
	return nil, errors.New("probe unavailable")
}

func TestPolicyNotCreatedOutsideOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		ctx := context.Background()
		scheme := testScheme(t)
		if err := api.AddToScheme(scheme); err != nil {
			t.Fatal(err)
		}
		svc := adaptiveService("catalog", "shop")
		if !enabled {
			svc.Annotations = nil
		}
		slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
		if enabled {
			slice.Labels[discoveryv1.LabelManagedBy] = "foreign"
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(svc, slice).Build()
		r := &EndpointSliceReconciler{Client: c, UsePolicies: true}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}); err != nil {
			t.Fatal(err)
		}
		policies := &api.AdaptiveLocalityPolicyList{}
		if err := c.List(ctx, policies); err != nil {
			t.Fatal(err)
		}
		if len(policies.Items) != 0 {
			t.Fatal("out-of-bound request created policy")
		}
	}
}

func TestCompetingRoutingModeIsNotMutated(t *testing.T) {
	scheme := testScheme(t)
	svc := adaptiveService("catalog", "shop")
	svc.Annotations["service.kubernetes.io/topology-mode"] = "Auto"
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(svc, slice).Build()
	enabled, err := adaptiveHintsEnabledForSlice(context.Background(), c, slice)
	if err != nil || enabled {
		t.Fatal("competing routing mode accepted")
	}
}

func TestCapacitySettingsValidation(t *testing.T) {
	for _, value := range []float64{0, -0.1, 1.01, math.NaN(), math.Inf(1)} {
		if _, _, err := effectiveSettings(api.Settings{Capacity: api.Capacity{DestinationCPUUtilizationLimit: &value}}); err == nil {
			t.Fatalf("accepted capacity limit %v", value)
		}
	}
	for _, value := range []float64{0.01, 0.85, 1} {
		got, _, err := effectiveSettings(api.Settings{Capacity: api.Capacity{DestinationCPUUtilizationLimit: &value}})
		if err != nil || got.DestinationCPUCapacityLimit != value {
			t.Fatalf("limit %v: %+v, %v", value, got, err)
		}
	}
}

func TestCapacityOverridesAndEvaluationStatus(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	service := adaptiveService("catalog", "shop")
	service.UID = "catalog-uid"
	a, b := "a", "b"
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &a, Zone: &a}, {Addresses: []string{"10.0.0.2"}, NodeName: &b, Zone: &b}}
	limit, weight, zero := .85, 100.0, 0.0
	overrideLimit := .95
	// This test covers the destination guard and inheritance, so it uses the
	// original rules; the load-aware rules have their own tests.
	disabled := false
	defaults := &api.AdaptiveLocalityConfig{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: api.Settings{
		Capacity:  api.Capacity{DestinationCPUUtilizationLimit: &limit, LocalExpansionLimit: &zero, SpreadOnLocalLoss: &disabled},
		Scoring:   api.Scoring{CPUWeight: &weight, RTTWeight: &zero, RemotePenalty: &zero},
		Switching: api.Switching{AccountMovedLoad: &disabled}}}
	c := &patchCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(service, slice, defaults, workerNode(a, a, 1000), workerNode(b, b, 1000)).Build()}
	now := time.Date(2026, 9, 7, 12, 0, 0, 0, time.UTC)
	cpu := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{a: {UsageMilliCPU: 1000}, b: {UsageMilliCPU: 900}}}
	latency := &staticLatencyReader{}
	r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu, LatencyReader: latency, UsePolicies: true, Now: func() time.Time { return now }}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}
	p := &api.AdaptiveLocalityPolicy{}
	for _, step := range []struct {
		name         string
		override     *float64
		clusterLimit float64
		wantZone     string
		wantLimit    float64
	}{
		{name: "cluster limit excludes remote", clusterLimit: .85, wantZone: a, wantLimit: .85},
		{name: "service override permits remote", override: &overrideLimit, clusterLimit: .85, wantZone: b, wantLimit: .95},
		{name: "cluster edit preserves override", override: &overrideLimit, clusterLimit: .8, wantZone: b, wantLimit: .95},
		{name: "removed override inherits cluster and evicts during cooldown", clusterLimit: .8, wantZone: a, wantLimit: .8},
	} {
		t.Run(step.name, func(t *testing.T) {
			defaults.Spec.Capacity.DestinationCPUUtilizationLimit = &step.clusterLimit
			defaults.Spec.Capacity.DestinationCPURecoveryLimit = &step.clusterLimit
			if err := c.Update(ctx, defaults); err != nil {
				t.Fatal(err)
			}
			if p.Name != "" {
				p.Spec.Capacity.DestinationCPUUtilizationLimit = step.override
				p.Spec.Capacity.DestinationCPURecoveryLimit = step.override
				if err := c.Update(ctx, p); err != nil {
					t.Fatal(err)
				}
			}
			// Initial selection and normal expansion are separated by cooldown; the
			// final capacity eviction happens only one second after retaining remote.
			if step.wantLimit == .95 && step.clusterLimit == .85 {
				now = now.Add(time.Minute)
			} else {
				now = now.Add(time.Second)
			}
			latency.snapshots = []nodelatency.Snapshot{{SourceNode: a, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: b, EWMAMillis: 1, Reachable: true}}}, {SourceNode: b, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: a, EWMAMillis: 1, Reachable: true}}}}
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
				t.Fatal(err)
			}
			z := p.Status.SourceZones[0]
			if z.DestinationZone != step.wantZone || z.Candidates[1].CapacityEligible != (.9 < step.wantLimit) {
				t.Fatalf("decision = %+v", z)
			}
			resolved, age, err := effectiveSettings(*p.Status.EffectiveSettings)
			want, wantAge, _ := effectiveSettings(defaults.Spec, p.Spec.Settings)
			if err != nil || resolved != want || age != wantAge || resolved.DestinationCPUCapacityLimit != step.wantLimit {
				t.Fatalf("recorded settings = %+v, %v, %v", resolved, age, err)
			}
			actual := &discoveryv1.EndpointSlice{}
			if err := c.Get(ctx, request.NamespacedName, actual); err != nil {
				t.Fatal(err)
			}
			before := actual.DeepCopy()
			for i := range actual.Endpoints {
				actual.Endpoints[i].Hints = slice.Endpoints[i].Hints
			}
			actual.ResourceVersion = slice.ResourceVersion
			if !equality.Semantic.DeepEqual(actual, slice) {
				t.Fatal("configuration changed fields outside hints")
			}
			admitted := slice.DeepCopy()
			d := &endpointSliceHintDefaulter{reader: c, usePolicies: true}
			if err := d.Default(ctx, admitted); err != nil {
				t.Fatal(err)
			}
			admitted.ResourceVersion = before.ResourceVersion
			if !equality.Semantic.DeepEqual(admitted, before) {
				t.Fatal("admission differs from persisted decision")
			}
			patches := c.patches
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			if c.patches != patches {
				t.Fatal("repeated evaluation rewrote hints")
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
				t.Fatal(err)
			}
		})
	}
	before := p.Status.EffectiveSettings
	invalid := 0.0
	p.Spec.Capacity.DestinationCPUUtilizationLimit = &invalid
	if err := c.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, request); err == nil {
		t.Fatal("invalid limit was evaluated")
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(before, p.Status.EffectiveSettings) || !meta.IsStatusConditionFalse(p.Status.Conditions, "HintsApplied") {
		t.Fatal("failure replaced completed evaluation settings")
	}
}

func TestStabilizationSettings(t *testing.T) {
	limit, recovery := .85, .7
	defaults := api.Settings{Capacity: api.Capacity{DestinationCPUUtilizationLimit: &limit, DestinationCPURecoveryLimit: &recovery}, Switching: api.Switching{LocalReturnStabilization: &metav1.Duration{Duration: time.Minute}}}
	got, _, err := effectiveSettings(defaults)
	if err != nil || got.DestinationCPURecoveryLimit != .7 || got.LocalReturnStabilization != time.Minute {
		t.Fatalf("inherited = %+v, %v", got, err)
	}
	overrides := api.Settings{Capacity: api.Capacity{DestinationCPURecoveryLimit: &limit}, Switching: api.Switching{LocalReturnStabilization: &metav1.Duration{}}}
	got, _, err = effectiveSettings(defaults, overrides)
	if err != nil || got.DestinationCPURecoveryLimit != .85 || got.LocalReturnStabilization != 0 {
		t.Fatalf("disabled = %+v, %v", got, err)
	}
	for _, invalid := range []float64{0, -.1, .86, math.NaN(), math.Inf(1)} {
		overrides.Capacity.DestinationCPURecoveryLimit = &invalid
		if _, _, err := effectiveSettings(defaults, overrides); err == nil {
			t.Fatalf("accepted recovery %v", invalid)
		}
	}
	lower := .6
	if _, _, err := effectiveSettings(defaults, api.Settings{Capacity: api.Capacity{DestinationCPUUtilizationLimit: &lower}}); err == nil {
		t.Fatal("accepted invalid inherited threshold ordering")
	}
	if _, _, err := effectiveSettings(api.Settings{Switching: api.Switching{LocalReturnStabilization: &metav1.Duration{Duration: -time.Second}}}); err == nil {
		t.Fatal("accepted negative window")
	}
}

func TestPersistedStabilizationEvidence(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	p := &api.AdaptiveLocalityPolicy{ObjectMeta: metav1.ObjectMeta{Name: "catalog", Namespace: "shop"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(p).WithObjects(p).Build()
	now := time.Date(2026, 9, 7, 12, 0, 0, 0, time.UTC)
	settings, freshness, _ := effectiveSettings()
	state := map[string]policy.ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now.Add(-time.Minute), LocalReturnSince: now}, "b": {DestinationZone: "b", CapacityBlocked: true}}
	plan := adaptivePlan{RoutingState: state, LatencyConfig: settings, Freshness: freshness, EvaluatedAt: now, CompleteObservations: true}
	if err := writePolicyStatus(ctx, c, p, plan, nil); err != nil {
		t.Fatal(err)
	}
	restored := &api.AdaptiveLocalityPolicy{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(p), restored); err != nil {
		t.Fatal(err)
	}
	if got := evaluationPolicyState(restored, settings, freshness, now.Add(metricsRefreshInterval)); !reflect.DeepEqual(got, state) {
		t.Fatalf("restart lost state: %+v", got)
	}
	copied := restored.DeepCopyObject().(*api.AdaptiveLocalityPolicy)
	copied.Status.SourceZones[0].LocalReturnSince.Time = now.Add(time.Hour)
	if !restored.Status.SourceZones[0].LocalReturnSince.Time.Equal(now) {
		t.Fatal("deep copy shares pending timestamp")
	}
	for _, reason := range []string{"gap", "clock reversal", "settings change", "failure"} {
		t.Run(reason, func(t *testing.T) {
			current := restored.DeepCopyObject().(*api.AdaptiveLocalityPolicy)
			at, config := now.Add(time.Second), settings
			switch reason {
			case "gap":
				at = now.Add(31 * time.Second)
			case "clock reversal":
				at = now.Add(-time.Second)
			case "settings change":
				config.SwitchMargin++
			case "failure":
				meta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{Type: "HintsApplied", Status: metav1.ConditionFalse, Reason: "ReconcileFailed"})
			}
			got := evaluationPolicyState(current, config, freshness, at)
			expected := map[string]policy.ZoneRoutingState{"a": state["a"], "b": state["b"]}
			d := expected["a"]
			d.LocalReturnSince = time.Time{}
			expected["a"] = d
			if !reflect.DeepEqual(got, expected) {
				t.Fatalf("reset lost routing or retained stale evidence: %+v", got)
			}
		})
	}
}

type partialCPUReader struct {
	recordingCPUReader
	unavailable string
}

func (r *partialCPUReader) ReadNodeCPU(ctx context.Context, nodeName string) (metricsserver.CPUObservation, error) {
	if nodeName == r.unavailable {
		return metricsserver.CPUObservation{}, errors.New("metrics unavailable")
	}
	return r.recordingCPUReader.ReadNodeCPU(ctx, nodeName)
}

func TestReconcileTreatsFailedCPUReadAsMissingObservation(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	service := adaptiveService("catalog", "shop")
	service.UID = "catalog-uid"
	a, b := "a", "b"
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &a, Zone: &a}, {Addresses: []string{"10.0.0.2"}, NodeName: &b, Zone: &b}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(service, slice, workerNode(a, a, 1000), workerNode(b, b, 1000)).Build()
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	cpu := &partialCPUReader{recordingCPUReader: recordingCPUReader{observations: map[string]metricsserver.CPUObservation{a: {UsageMilliCPU: 100}}}, unavailable: b}
	latency := &staticLatencyReader{snapshots: []nodelatency.Snapshot{{SourceNode: a, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: b, EWMAMillis: 1, Reachable: true}}}, {SourceNode: b, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: a, EWMAMillis: 1, Reachable: true}}}}}
	r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu, LatencyReader: latency, UsePolicies: true, Now: func() time.Time { return now }}
	failures := testutil.ToFloat64(observationFailures.WithLabelValues("cpu"))

	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	p := &api.AdaptiveLocalityPolicy{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
		t.Fatal(err)
	}
	// The observed zone keeps routing; only the unobserved source widens.
	if z := p.Status.SourceZones; z[0].State != "Local" || z[1].State != "Global" || z[1].Reason != "source-cpu-unavailable" {
		t.Fatalf("zones = %+v", z)
	}
	if !meta.IsStatusConditionTrue(p.Status.Conditions, "HintsApplied") || !meta.IsStatusConditionFalse(p.Status.Conditions, "ObservationsAvailable") {
		t.Fatalf("conditions = %+v", p.Status.Conditions)
	}
	actual := &discoveryv1.EndpointSlice{}
	if err := c.Get(ctx, request.NamespacedName, actual); err != nil {
		t.Fatal(err)
	}
	wantA := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: a}, {Name: b}}}
	wantB := &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: b}}}
	if !equality.Semantic.DeepEqual(actual.Endpoints[0].Hints, wantA) || !equality.Semantic.DeepEqual(actual.Endpoints[1].Hints, wantB) {
		t.Fatalf("hints = %+v", actual.Endpoints)
	}
	if got := testutil.ToFloat64(observationFailures.WithLabelValues("cpu")) - failures; got != 1 {
		t.Fatalf("CPU failures = %v, want 1", got)
	}
}

func TestEnsureServicePolicyToleratesConcurrentCreate(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	service := adaptiveService("catalog", "shop")
	service.UID = "catalog-uid"
	controller := true
	existing := &api.AdaptiveLocalityPolicy{ObjectMeta: metav1.ObjectMeta{Name: "catalog", Namespace: "shop", UID: "policy-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: "catalog", UID: service.UID, Controller: &controller}}}, Spec: api.PolicySpec{ServiceRef: api.ServiceReference{Name: "catalog"}}}
	apiReader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(service, existing).Build()
	// The other reconciler created the policy after this cache was last synced.
	staleCache := interceptor.NewClient(apiReader, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
		if _, ok := object.(*api.AdaptiveLocalityPolicy); ok {
			return apierrors.NewNotFound(schema.GroupResource{Group: api.GroupVersion.Group, Resource: "adaptivelocalitypolicies"}, key.Name)
		}
		return c.Get(ctx, key, object, options...)
	}})
	p, err := ensureServicePolicy(ctx, staleCache, apiReader, service)
	if err != nil || p.UID != existing.UID || p.Spec.ServiceRef.Name != service.Name {
		t.Fatalf("policy = %+v, %v", p, err)
	}
}

func TestRuleSettingsInheritAndValidate(t *testing.T) {
	off, half := false, .5
	got, _, err := effectiveSettings(api.Settings{Capacity: api.Capacity{LocalExpansionLimit: &half}}, api.Settings{Switching: api.Switching{AccountMovedLoad: &off}})
	if err != nil || got.LocalExpansionLimit != .5 || got.AccountMovedLoad || !got.SpreadOnLocalLoss {
		t.Fatalf("settings = %+v, %v", got, err)
	}
	zero := 0.0
	if got, _, err := effectiveSettings(api.Settings{Capacity: api.Capacity{LocalExpansionLimit: &zero}}); err != nil || got.LocalExpansionLimit != 0 {
		t.Fatalf("zero must disable the gate: %+v, %v", got, err)
	}
	for _, invalid := range []float64{-.1, 1.1, math.NaN()} {
		if _, _, err := effectiveSettings(api.Settings{Capacity: api.Capacity{LocalExpansionLimit: &invalid}}); err == nil {
			t.Fatalf("accepted localExpansionLimit %v", invalid)
		}
	}
}

func TestOnlyNativeTopologyPoliciesCompete(t *testing.T) {
	scheme := testScheme(t)
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	preferZone := "PreferSameZone"
	for _, tc := range []struct {
		name        string
		annotations map[string]string
		traffic     *string
		enabled     bool
	}{
		{name: "no native policy", enabled: true},
		// Ignored by the EndpointSlice controller; lets Cilium honour the hints.
		{name: "data-plane signal", annotations: map[string]string{"service.kubernetes.io/topology-mode": "Adaptive"}, enabled: true},
		{name: "native Auto", annotations: map[string]string{"service.kubernetes.io/topology-mode": "Auto"}},
		{name: "deprecated auto takes precedence", annotations: map[string]string{"service.kubernetes.io/topology-aware-hints": "auto", "service.kubernetes.io/topology-mode": "Adaptive"}},
		{name: "traffic distribution", traffic: &preferZone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := adaptiveService("catalog", "shop")
			for k, v := range tc.annotations {
				svc.Annotations[k] = v
			}
			svc.Spec.TrafficDistribution = tc.traffic
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(svc, slice).Build()
			enabled, err := adaptiveHintsEnabledForSlice(context.Background(), c, slice)
			if err != nil || enabled != tc.enabled {
				t.Fatalf("enabled = %v, %v; want %v", enabled, err, tc.enabled)
			}
		})
	}
}

func TestReconcileBridgesLatencyGapsAndLeavesFallbackSafely(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	service := adaptiveService("catalog", "shop")
	service.UID = "catalog-uid"
	a, b := "a", "b"
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &a, Zone: &a}, {Addresses: []string{"10.0.0.2"}, NodeName: &b, Zone: &b}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(service, slice, workerNode(a, a, 1000), workerNode(b, b, 1000)).Build()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	cpu := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{a: {UsageMilliCPU: 900}, b: {UsageMilliCPU: 100}}}
	latency := &staticLatencyReader{}
	snapshot := func(source, destination string, observedAt time.Time, reachable bool) nodelatency.Snapshot {
		return nodelatency.Snapshot{SourceNode: source, ObservedAt: observedAt, Measurements: []nodelatency.Measurement{{NodeName: destination, EWMAMillis: 1, Reachable: reachable}}}
	}
	r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu, LatencyReader: latency, LatencyGrace: NewLatencyGrace(), UsePolicies: true, Now: func() time.Time { return now }}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}
	zoneA := func() api.SourceZone {
		t.Helper()
		if _, err := r.Reconcile(ctx, request); err != nil {
			t.Fatal(err)
		}
		p := &api.AdaptiveLocalityPolicy{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
			t.Fatal(err)
		}
		return p.Status.SourceZones[0]
	}

	latency.snapshots = []nodelatency.Snapshot{snapshot(a, b, now, true), snapshot(b, a, now, true)}
	if z := zoneA(); z.State != "Expanded" || z.DestinationZone != b {
		t.Fatalf("overloaded zone = %+v, want expansion to b", z)
	}
	expandedAt := zoneA().LastTransitionTime
	// Half of a's traffic now runs in b.
	cpu.observations[a], cpu.observations[b] = metricsserver.CPUObservation{UsageMilliCPU: 500}, metricsserver.CPUObservation{UsageMilliCPU: 500}

	// A snapshot stamped just after the evaluation time, a timed-out probe, and
	// a missing snapshot each leave the decision alone.
	for name, snapshots := range map[string][]nodelatency.Snapshot{
		"ahead of the operator clock": {snapshot(a, b, now.Add(5*time.Second+20*time.Millisecond), true), snapshot(b, a, now.Add(5*time.Second), true)},
		"unreachable":                 {snapshot(a, b, now.Add(5*time.Second), false), snapshot(b, a, now.Add(5*time.Second), true)},
		"missing":                     {snapshot(b, a, now.Add(5*time.Second), true)},
	} {
		now = now.Add(5 * time.Second)
		latency.snapshots = snapshots
		if z := zoneA(); z.State != "Expanded" || z.DestinationZone != b || !z.LastTransitionTime.Equal(&expandedAt) {
			t.Fatalf("%s: zone = %+v, want the expansion to b retained", name, z)
		}
		now = now.Add(-5 * time.Second)
	}

	// A gap longer than the grace period is a missing observation.
	now = now.Add(latencyObservationGrace + 6*time.Second)
	latency.snapshots = []nodelatency.Snapshot{snapshot(b, a, now, true)}
	if z := zoneA(); z.State != "Global" {
		t.Fatalf("after the grace period zone = %+v, want global fallback", z)
	}

	// When the path returns, a's CPU is low only because its traffic is spread:
	// it must not go back to local (2 x 0.5 would be its whole capacity).
	now = now.Add(5 * time.Second)
	latency.snapshots = []nodelatency.Snapshot{snapshot(a, b, now, true), snapshot(b, a, now, true)}
	if z := zoneA(); z.State != "Expanded" || z.DestinationZone != b {
		t.Fatalf("leaving fallback zone = %+v, want expansion to b", z)
	}
}

func TestControlPlaneNodeIsNotPartOfItsZone(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	service := adaptiveService("catalog", "shop")
	service.UID = "catalog-uid"
	a, b := "a", "b"
	slice := kubernetesEndpointSlice("catalog-ipv4", "shop", "catalog")
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"}, NodeName: &a, Zone: &a}, {Addresses: []string{"10.0.0.2"}, NodeName: &b, Zone: &b}}
	// An idle control-plane node labelled with zone a runs no latency probe.
	controlPlane := workerNode("control-plane", a, 1000)
	controlPlane.Labels[controlPlaneNodeLabel] = "true"
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.AdaptiveLocalityPolicy{}).WithObjects(service, slice, workerNode(a, a, 1000), workerNode(b, b, 1000), controlPlane).Build()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	cpu := &recordingCPUReader{observations: map[string]metricsserver.CPUObservation{a: {UsageMilliCPU: 950}, b: {UsageMilliCPU: 100}}}
	latency := &staticLatencyReader{snapshots: []nodelatency.Snapshot{{SourceNode: a, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: b, EWMAMillis: 1, Reachable: true}}}, {SourceNode: b, ObservedAt: now, Measurements: []nodelatency.Measurement{{NodeName: a, EWMAMillis: 1, Reachable: true}}}}}
	r := &EndpointSliceReconciler{Client: c, NodeCPUReader: cpu, LatencyReader: latency, UsePolicies: true, Now: func() time.Time { return now }}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(slice)}); err != nil {
		t.Fatal(err)
	}
	p := &api.AdaptiveLocalityPolicy{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(service), p); err != nil {
		t.Fatal(err)
	}
	// Zone a is judged on its worker alone (0.95, not 0.525) and can expand.
	if z := p.Status.SourceZones[0]; z.State != "Expanded" || z.DestinationZone != b {
		t.Fatalf("zone a = %+v, want expansion to b", z)
	}
	if !meta.IsStatusConditionTrue(p.Status.Conditions, "ObservationsAvailable") {
		t.Fatalf("conditions = %+v", p.Status.Conditions)
	}
	if !reflect.DeepEqual(cpu.nodeNames, []string{a, b}) {
		t.Fatalf("CPU read for %v, want only the workers", cpu.nodeNames)
	}
}
