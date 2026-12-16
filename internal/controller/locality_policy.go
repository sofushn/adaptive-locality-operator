package controller

import (
	"context"
	"fmt"
	"math"
	"time"

	api "github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func effectiveSettings(layers ...api.Settings) (policy.LatencyConfig, time.Duration, error) {
	c := policy.LatencyConfig{DestinationCPUCapacityLimit: destinationCPUCapacityLimit, LocalReturnStabilization: localReturnStabilization,
		LocalExpansionLimit: localExpansionLimit, AccountMovedLoad: true, SpreadOnLocalLoss: true, OverflowSettle: overflowSettle,
		RTTWeight: latencyRTTWeight, CPUWeight: latencyCPUWeight, LocalityPenalty: remoteLocalityPenalty, SwitchMargin: routingSwitchMargin, Cooldown: routingCooldown}
	age := latencyFreshness
	var recovery *float64
	for _, s := range layers {
		if s.Capacity.DestinationCPURecoveryLimit != nil {
			recovery = s.Capacity.DestinationCPURecoveryLimit
		}
		if s.Switching.LocalReturnStabilization != nil {
			c.LocalReturnStabilization = s.Switching.LocalReturnStabilization.Duration
		}
		if limit := s.Capacity.LocalExpansionLimit; limit != nil {
			if math.IsNaN(*limit) || math.IsInf(*limit, 0) || *limit < 0 || *limit > 1 {
				return c, age, fmt.Errorf("localExpansionLimit must be between zero (disabled) and one")
			}
			c.LocalExpansionLimit = *limit
		}
		if s.Capacity.SpreadOnLocalLoss != nil {
			c.SpreadOnLocalLoss = *s.Capacity.SpreadOnLocalLoss
		}
		if s.Switching.AccountMovedLoad != nil {
			c.AccountMovedLoad = *s.Switching.AccountMovedLoad
		}
		if limit := s.Capacity.DestinationCPUUtilizationLimit; limit != nil {
			if math.IsNaN(*limit) || math.IsInf(*limit, 0) || *limit <= 0 || *limit > 1 {
				return c, age, fmt.Errorf("destinationCPUUtilizationLimit must be finite, greater than zero, and at most one")
			}
			c.DestinationCPUCapacityLimit = *limit
		}
		for target, value := range map[*float64]*float64{&c.RTTWeight: s.Scoring.RTTWeight, &c.CPUWeight: s.Scoring.CPUWeight, &c.LocalityPenalty: s.Scoring.RemotePenalty, &c.SwitchMargin: s.Switching.MinimumImprovement} {
			if value != nil {
				if math.IsNaN(*value) || math.IsInf(*value, 0) || *value < 0 {
					return c, age, fmt.Errorf("routing coefficients must be finite and nonnegative")
				}
				*target = *value
			}
		}
		if s.Observations.MaxAge != nil {
			age = s.Observations.MaxAge.Duration
		}
		if s.Switching.Cooldown != nil {
			c.Cooldown = s.Switching.Cooldown.Duration
		}
		if age <= 0 || c.Cooldown < 0 || c.LocalReturnStabilization < 0 {
			return c, age, fmt.Errorf("maxAge must be positive and switching durations nonnegative")
		}
	}
	// Without an explicit recovery limit, keep hysteresis below any lower
	// inherited utilization limit.
	c.DestinationCPURecoveryLimit = min(destinationCPURecoveryLimit, c.DestinationCPUCapacityLimit)
	if recovery != nil {
		c.DestinationCPURecoveryLimit = *recovery
	}
	if math.IsNaN(c.DestinationCPURecoveryLimit) || math.IsInf(c.DestinationCPURecoveryLimit, 0) || c.DestinationCPURecoveryLimit <= 0 || c.DestinationCPURecoveryLimit > c.DestinationCPUCapacityLimit {
		return c, age, fmt.Errorf("destinationCPURecoveryLimit must be positive and no greater than destinationCPUUtilizationLimit after inheritance")
	}
	return c, age, nil
}

// ensureServicePolicy reads through c's cache; apiReader resolves the race in
// which the Service and EndpointSlice reconcilers both create the policy.
func ensureServicePolicy(ctx context.Context, c client.Client, apiReader client.Reader, service *corev1.Service) (*api.AdaptiveLocalityPolicy, error) {
	p := &api.AdaptiveLocalityPolicy{}
	key := client.ObjectKeyFromObject(service)
	controller := true
	serviceOwner := metav1.OwnerReference{APIVersion: "v1", Kind: "Service", Name: service.Name, UID: service.UID, Controller: &controller}
	err := c.Get(ctx, key, p)
	if apierrors.IsNotFound(err) {
		p = &api.AdaptiveLocalityPolicy{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, OwnerReferences: []metav1.OwnerReference{serviceOwner}}, Spec: api.PolicySpec{ServiceRef: api.ServiceReference{Name: key.Name}}}
		if err := c.Create(ctx, p); apierrors.IsAlreadyExists(err) {
			if err := apiReader.Get(ctx, key, p); err != nil {
				return nil, err
			}
		} else if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if p.Spec.ServiceRef.Name != service.Name {
		return nil, fmt.Errorf("policy %s must reference its same-named Service", key)
	}
	owner := metav1.GetControllerOf(p)
	if owner != nil && (owner.UID != service.UID || owner.Kind != "Service" || owner.APIVersion != "v1") {
		return nil, fmt.Errorf("policy %s belongs to another resource", key)
	}
	if owner == nil {
		before := p.DeepCopyObject().(*api.AdaptiveLocalityPolicy)
		p.OwnerReferences = append(p.OwnerReferences, serviceOwner)
		if err := c.Patch(ctx, p, client.MergeFrom(before)); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func retainedPolicyState(p *api.AdaptiveLocalityPolicy) map[string]policy.ZoneRoutingState {
	state := make(map[string]policy.ZoneRoutingState, len(p.Status.SourceZones))
	for _, z := range p.Status.SourceZones {
		d := policy.ZoneRoutingState{DestinationZone: z.DestinationZone, FallbackRegion: z.FallbackRegion, ChangedAt: z.LastTransitionTime.Time.UTC(), CapacityBlocked: z.CapacityBlocked}
		if z.LocalReturnSince != nil {
			d.LocalReturnSince = z.LocalReturnSince.Time.UTC()
		}
		if z.ReceivedOverflowAt != nil {
			d.ReceivedOverflowAt = z.ReceivedOverflowAt.Time.UTC()
		}
		if z.ExpansionCPU != nil {
			d.ExpansionCPU = *z.ExpansionCPU
		}
		if z.ExpansionDestinationCPU != nil {
			d.ExpansionDestinationCPU = *z.ExpansionDestinationCPU
		}
		if z.RemoteShare != nil {
			d.RemoteShare, d.RemoteShareMeasured = *z.RemoteShare, true
		}
		state[z.Name] = d
	}
	return state
}

// evaluationPolicyState retains decisions across restart but never treats an
// observation gap or a changed policy as uninterrupted contraction evidence.
func evaluationPolicyState(p *api.AdaptiveLocalityPolicy, settings policy.LatencyConfig, freshness time.Duration, now time.Time) map[string]policy.ZoneRoutingState {
	state := retainedPolicyState(p)
	gap := now.Sub(p.Status.LastEvaluationTime.Time)
	reset := !meta.IsStatusConditionTrue(p.Status.Conditions, "HintsApplied") || gap < 0 || gap > 2*metricsRefreshInterval || p.Status.EffectiveSettings == nil
	if p.Status.EffectiveSettings != nil {
		old, age, err := effectiveSettings(*p.Status.EffectiveSettings)
		// Status does not record the topology mode; compare only resolved settings.
		old.RegionOnly = settings.RegionOnly
		reset = reset || err != nil || old != settings || age != freshness
	}
	if reset {
		for zone, d := range state {
			d.LocalReturnSince = time.Time{}
			state[zone] = d
		}
	}
	return state
}

func routingStateName(source string, d policy.ZoneRoutingState) string {
	switch {
	case d.DestinationZone == source:
		return "Local"
	case d.DestinationZone != "":
		return "Expanded"
	case d.FallbackRegion != "":
		return "Regional"
	default:
		return "Global"
	}
}

func writePolicyStatus(ctx context.Context, c client.Client, p *api.AdaptiveLocalityPolicy, plan adaptivePlan, failure error) error {
	before := p.DeepCopyObject().(*api.AdaptiveLocalityPolicy).Status
	condition := metav1.Condition{Type: "HintsApplied", Status: metav1.ConditionFalse, Reason: "ReconcileFailed", Message: "The latest reconciliation did not complete.", ObservedGeneration: p.Generation}
	if failure == nil {
		// Store the resolved values with the decision: cluster edits do not
		// change the Service policy generation.
		c := plan.LatencyConfig
		maxAge, cooldown := metav1.Duration{Duration: plan.Freshness}, metav1.Duration{Duration: c.Cooldown}
		stabilization := metav1.Duration{Duration: c.LocalReturnStabilization}
		p.Status.EffectiveSettings = &api.Settings{
			Capacity: api.Capacity{DestinationCPUUtilizationLimit: &c.DestinationCPUCapacityLimit, DestinationCPURecoveryLimit: &c.DestinationCPURecoveryLimit,
				LocalExpansionLimit: &c.LocalExpansionLimit, SpreadOnLocalLoss: &c.SpreadOnLocalLoss},
			Scoring:      api.Scoring{RTTWeight: &c.RTTWeight, CPUWeight: &c.CPUWeight, RemotePenalty: &c.LocalityPenalty},
			Observations: api.Observations{MaxAge: &maxAge},
			Switching:    api.Switching{MinimumImprovement: &c.SwitchMargin, Cooldown: &cooldown, LocalReturnStabilization: &stabilization, AccountMovedLoad: &c.AccountMovedLoad},
		}
		p.Status.ObservedGeneration = p.Generation
		p.Status.LastEvaluationTime = metav1.NewTime(plan.EvaluatedAt)
		zones := make([]api.SourceZone, 0, len(plan.RoutingState))
		for _, source := range sortedStringKeys(plan.RoutingState) {
			d := plan.RoutingState[source]
			state := routingStateName(source, d)
			transition := metav1.NewTime(d.ChangedAt)
			// Repeated availability fallback evaluations are not transitions.
			for _, old := range p.Status.SourceZones {
				if old.Name == source && old.DestinationZone == d.DestinationZone && old.FallbackRegion == d.FallbackRegion && old.State == state {
					transition = old.LastTransitionTime
				}
			}
			z := api.SourceZone{Name: source, State: state, DestinationZone: d.DestinationZone, FallbackRegion: d.FallbackRegion, Reason: plan.DecisionReasons[source], LastTransitionTime: transition, CapacityBlocked: d.CapacityBlocked}
			if !d.LocalReturnSince.IsZero() {
				since := metav1.NewTime(d.LocalReturnSince)
				z.LocalReturnSince = &since
			}
			if !d.ReceivedOverflowAt.IsZero() {
				at := metav1.NewTime(d.ReceivedOverflowAt)
				z.ReceivedOverflowAt = &at
			}
			if d.ExpansionCPU > 0 {
				cpu, destination := d.ExpansionCPU, d.ExpansionDestinationCPU
				z.ExpansionCPU, z.ExpansionDestinationCPU = &cpu, &destination
			}
			if d.RemoteShareMeasured {
				share := d.RemoteShare
				z.RemoteShare = &share
			}
			for _, destination := range sortedStringKeys(plan.ZoneScores[source]) {
				z.Candidates = append(z.Candidates, api.Candidate{CapacityEligible: destination == source || !plan.RoutingState[destination].CapacityBlocked && plan.ZoneUtilization[destination] < plan.LatencyConfig.DestinationCPUCapacityLimit, DestinationZone: destination, MeanEWMARTTMillis: plan.ZoneRTTs[source][destination], CPUUtilization: plan.ZoneUtilization[destination], Score: plan.ZoneScores[source][destination]})
			}
			zones = append(zones, z)
		}
		p.Status.SourceZones = zones
		condition.Status, condition.Reason, condition.Message = metav1.ConditionTrue, "Reconciled", "Hints matched the evaluated plan at the last reconciliation."
		observations := metav1.Condition{Type: "ObservationsAvailable", Status: metav1.ConditionFalse, Reason: "IncompleteMeasurements", Message: "Some required latency paths are unavailable; fallback or partial scoring may be in use.", ObservedGeneration: p.Generation}
		if plan.CompleteObservations {
			observations.Status, observations.Reason, observations.Message = metav1.ConditionTrue, "FreshMeasurements", "All candidate latency paths were available."
		}
		meta.SetStatusCondition(&p.Status.Conditions, observations)
	} else {
		meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: "ObservationsAvailable", Status: metav1.ConditionUnknown, Reason: "ReconcileFailed", Message: "The latest evaluation did not complete.", ObservedGeneration: p.Generation})
	}
	meta.SetStatusCondition(&p.Status.Conditions, condition)
	if equality.Semantic.DeepEqual(before, p.Status) {
		return nil
	}
	return c.Status().Update(ctx, p)
}

// servicePolicyReconciler ensures even Services without EndpointSlices have a
// policy. EndpointSlice polling applies defaults and overrides to routing.
type servicePolicyReconciler struct{ slices *EndpointSliceReconciler }

func (r *servicePolicyReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	service := &corev1.Service{}
	if err := r.slices.Get(ctx, request.NamespacedName, service); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !isAdaptiveMode(service.Annotations[topologyModeAnnotation]) {
		p := &api.AdaptiveLocalityPolicy{}
		if err := r.slices.Get(ctx, request.NamespacedName, p); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		owner := metav1.GetControllerOf(p)
		if owner == nil || owner.UID != service.UID {
			return ctrl.Result{}, nil
		}
		before := p.DeepCopyObject().(*api.AdaptiveLocalityPolicy).Status
		meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: "HintsApplied", Status: metav1.ConditionFalse, Reason: "ServiceNotOptedIn", Message: "Adaptive routing is disabled for this Service.", ObservedGeneration: p.Generation})
		if !equality.Semantic.DeepEqual(before, p.Status) {
			return ctrl.Result{}, r.slices.Status().Update(ctx, p)
		}
		return ctrl.Result{}, nil
	}
	if nativeTopologyPolicy(service) {
		return ctrl.Result{}, fmt.Errorf("Service %s selects a competing routing policy", request.NamespacedName)
	}
	p, err := ensureServicePolicy(ctx, r.slices.Client, r.slices.nodeReader(), service)
	if err != nil {
		return ctrl.Result{}, err
	}
	slices := &discoveryv1.EndpointSliceList{}
	if err := r.slices.List(ctx, slices, client.InNamespace(service.Namespace), client.MatchingLabels{discoveryv1.LabelServiceName: service.Name, discoveryv1.LabelManagedBy: kubernetesManagedBy}); err != nil {
		return ctrl.Result{}, err
	}
	if len(slices.Items) == 0 {
		before := p.DeepCopyObject().(*api.AdaptiveLocalityPolicy).Status
		p.Status.SourceZones = nil
		meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: "HintsApplied", Status: metav1.ConditionFalse, Reason: "NoEndpointSlices", Message: "Waiting for native EndpointSlices.", ObservedGeneration: p.Generation})
		meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: "ObservationsAvailable", Status: metav1.ConditionUnknown, Reason: "NoEndpointSlices", Message: "No endpoint candidates to evaluate.", ObservedGeneration: p.Generation})
		if !equality.Semantic.DeepEqual(before, p.Status) {
			if err := r.slices.Status().Update(ctx, p); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	return ctrl.Result{RequeueAfter: metricsRefreshInterval}, nil
}
