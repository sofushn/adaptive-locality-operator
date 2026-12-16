// Package controller contains the operator's Kubernetes reconciliation loops.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	api "github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"github.com/sofushn/adaptive-locality-operator/internal/nodelatency"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	kubernetesManagedBy         = "endpointslice-controller.k8s.io"
	topologyModeAnnotation      = "adaptive-locality-operator.io/topology-mode"
	adaptiveTopologyMode        = "Adaptive"
	adaptiveRegionOnlyMode      = "AdaptiveRegionOnly"
	cpuExpansionThreshold       = 0.85
	metricsRefreshInterval      = 5 * time.Second
	latencyFreshness            = 15 * time.Second
	latencyRTTWeight            = 1.0
	latencyCPUWeight            = 25.0
	destinationCPUCapacityLimit = 0.85
	destinationCPURecoveryLimit = 0.75
	localReturnStabilization    = 90 * time.Second
	localExpansionLimit         = 0.75
	cpuObservationGrace         = 30 * time.Second
	latencyObservationGrace     = 30 * time.Second
	controlPlaneNodeLabel       = "node-role.kubernetes.io/control-plane"
	remoteLocalityPenalty       = 5.0
	routingSwitchMargin         = 2.0
	routingCooldown             = 30 * time.Second
	// After a zone stops receiving overflow: one evaluation to patch the
	// hints plus a few seconds for the data plane and open connections.
	overflowSettle = 10 * time.Second
)

// NodeCPUReader reads the latest CPU usage for a node.
type NodeCPUReader interface {
	ReadNodeCPU(context.Context, string) (metricsserver.CPUObservation, error)
}

// EndpointSliceReconciler observes opted-in Kubernetes-managed EndpointSlices
// and initiates policy changes with hint-only JSON patches.
type EndpointSliceReconciler struct {
	client.Client
	NodeReader    client.Reader
	NodeCPUReader NodeCPUReader
	LatencyReader NodeLatencyReader
	// LatencyGrace bridges short gaps in latency observations; nil disables it.
	LatencyGrace  *LatencyGrace
	RoutingStates *RoutingStateStore
	Now           func() time.Time
	UsePolicies   bool
}

func (r *EndpointSliceReconciler) Reconcile(ctx context.Context, request ctrl.Request) (result ctrl.Result, resultErr error) {
	logger := log.FromContext(ctx).WithValues("endpointSlice", request.NamespacedName.String())
	ctx = log.IntoContext(ctx, logger)
	logger.V(1).Info("reconciling EndpointSlice hints")

	endpointSlice := &discoveryv1.EndpointSlice{}
	if err := r.Get(ctx, request.NamespacedName, endpointSlice); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	enabled, err := adaptiveHintsEnabledForSlice(ctx, r.Client, endpointSlice)
	if err != nil || !enabled {
		if err == nil {
			logger.V(1).Info("skipping EndpointSlice without adaptive routing opt-in")
		}
		return ctrl.Result{}, err
	}

	endpointSlices, err := endpointSlicesForService(ctx, r.Client, endpointSlice)
	if err != nil {
		return ctrl.Result{}, err
	}
	regionOnly, err := regionOnlyForSlice(ctx, r.nodeReader(), endpointSlice)
	if err != nil {
		return ctrl.Result{}, err
	}
	var plan adaptivePlan
	var resource *api.AdaptiveLocalityPolicy
	settings, freshness, _ := effectiveSettings()
	if r.UsePolicies {
		service := &corev1.Service{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: endpointSlice.Namespace, Name: endpointSlice.Labels[discoveryv1.LabelServiceName]}, service); err != nil {
			return ctrl.Result{}, err
		}
		resource, err = ensureServicePolicy(ctx, r.Client, r.nodeReader(), service)
		if err != nil {
			return ctrl.Result{}, err
		}
		defer func() {
			if resultErr != nil && resource != nil {
				resultErr = errors.Join(resultErr, writePolicyStatus(ctx, r.Client, resource, plan, resultErr))
			}
		}()
		defaults := &api.AdaptiveLocalityConfig{}
		if err := r.nodeReader().Get(ctx, client.ObjectKey{Name: "default"}, defaults); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		settings, freshness, err = effectiveSettings(defaults.Spec, resource.Spec.Settings)
		if err != nil {
			return ctrl.Result{}, err
		}
		if r.LatencyReader == nil {
			return ctrl.Result{}, fmt.Errorf("policy configuration requires the latency reader")
		}
	}
	var routingService types.NamespacedName
	settings.RegionOnly = regionOnly
	if r.LatencyReader == nil {
		plan, err = adaptiveHintPlan(ctx, r.nodeReader(), r.NodeCPUReader, endpointSlices, regionOnly)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		now := time.Now().UTC()
		if r.Now != nil {
			now = r.Now().UTC()
		}
		snapshots, err := r.LatencyReader.ReadNodeLatencies(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		routingService = types.NamespacedName{
			Namespace: endpointSlice.Namespace,
			Name:      endpointSlice.Labels[discoveryv1.LabelServiceName],
		}
		previous := map[string]policy.ZoneRoutingState(nil)
		if r.RoutingStates != nil {
			previous = r.RoutingStates.Get(routingService)
		}
		if resource != nil {
			previous = evaluationPolicyState(resource, settings, freshness, now)
		}
		plan, err = configuredLatencyHintPlan(ctx, r.nodeReader(), r.NodeCPUReader, endpointSlices, snapshots, previous, now, settings, freshness, r.LatencyGrace)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	r.logAdaptivePlan(ctx, plan)

	for _, slicePlan := range plan.Slices {
		patch, changedEndpoints, err := hintPatch(slicePlan.EndpointSlice, slicePlan.HintZones)
		if err != nil {
			return ctrl.Result{RequeueAfter: metricsRefreshInterval}, err
		}
		if changedEndpoints > 0 {
			if err := r.Patch(ctx, slicePlan.EndpointSlice, patch); err != nil {
				return ctrl.Result{RequeueAfter: metricsRefreshInterval}, err
			}
			hintPatches.WithLabelValues(endpointSlice.Namespace, endpointSlice.Labels[discoveryv1.LabelServiceName]).Inc()
			logger.Info("updated EndpointSlice hints",
				"patchedEndpointSlice", client.ObjectKeyFromObject(slicePlan.EndpointSlice).String(),
				"changedEndpoints", changedEndpoints)
		} else {
			logger.V(1).Info("EndpointSlice hints already match routing plan",
				"checkedEndpointSlice", client.ObjectKeyFromObject(slicePlan.EndpointSlice).String())
		}
	}
	if r.RoutingStates != nil && len(plan.RoutingState) > 0 {
		r.RoutingStates.Set(routingService, plan.RoutingState)
	}
	if resource != nil {
		completed := resource
		resource = nil
		if err := writePolicyStatus(ctx, r.Client, completed, plan, nil); err != nil {
			return ctrl.Result{}, err
		}
	}
	if len(plan.RoutingState) > 0 {
		recordRoutingMetrics(routingService, plan)
	}
	return ctrl.Result{RequeueAfter: metricsRefreshInterval}, nil
}

type jsonPatchOperation struct {
	Operation string `json:"op"`
	Path      string `json:"path"`
	Value     any    `json:"value,omitempty"`
}

func hintPatch(endpointSlice *discoveryv1.EndpointSlice, hintZones [][]string) (client.Patch, int, error) {
	if len(hintZones) != len(endpointSlice.Endpoints) {
		return nil, 0, fmt.Errorf("hint plan has %d endpoints, EndpointSlice has %d", len(hintZones), len(endpointSlice.Endpoints))
	}
	operations := []jsonPatchOperation{{
		Operation: "test",
		Path:      "/metadata/resourceVersion",
		Value:     endpointSlice.ResourceVersion,
	}}

	for i, endpoint := range endpointSlice.Endpoints {
		var desired *discoveryv1.EndpointHints
		if len(hintZones[i]) > 0 {
			desired = &discoveryv1.EndpointHints{ForZones: make([]discoveryv1.ForZone, len(hintZones[i]))}
			for zoneIndex, zone := range hintZones[i] {
				desired.ForZones[zoneIndex].Name = zone
			}
		}
		if equality.Semantic.DeepEqual(endpoint.Hints, desired) {
			continue
		}

		operation := "replace"
		if desired == nil {
			operation = "remove"
		} else if endpoint.Hints == nil {
			operation = "add"
		}
		operations = append(operations, jsonPatchOperation{
			Operation: operation,
			Path:      fmt.Sprintf("/endpoints/%d/hints", i),
			Value:     desired,
		})
	}

	if len(operations) == 1 {
		return nil, 0, nil
	}
	data, err := json.Marshal(operations)
	if err != nil {
		return nil, 0, err
	}
	return client.RawPatch(types.JSONPatchType, data), len(operations) - 1, nil
}

type endpointSliceHintPlan struct {
	EndpointSlice *discoveryv1.EndpointSlice
	HintZones     [][]string
}

type adaptivePlan struct {
	Slices                      []endpointSliceHintPlan
	ZoneUtilization             map[string]float64
	ZoneScores                  map[string]map[string]float64
	ZoneRTTs                    map[string]map[string]float64
	CompleteObservations        bool
	LatencyConfig               policy.LatencyConfig
	Freshness                   time.Duration
	RoutingState                map[string]policy.ZoneRoutingState
	PreviousRoutingState        map[string]policy.ZoneRoutingState
	DecisionReasons             map[string]string
	LatencySnapshotsRead        int
	FreshLatencySnapshots       int
	AcceptedLatencyMeasurements int
	RejectedLatencyMeasurements int
	ReusedLatencyMeasurements   int
	EvaluatedAt                 time.Time
}

func latencyHintPlan(ctx context.Context, nodeReader client.Reader, cpuReader NodeCPUReader, endpointSlices []*discoveryv1.EndpointSlice, snapshots []nodelatency.Snapshot, previous map[string]policy.ZoneRoutingState, now time.Time) (adaptivePlan, error) {
	config, freshness, _ := effectiveSettings()
	return configuredLatencyHintPlan(ctx, nodeReader, cpuReader, endpointSlices, snapshots, previous, now, config, freshness, nil)
}

func configuredLatencyHintPlan(ctx context.Context, nodeReader client.Reader, cpuReader NodeCPUReader, endpointSlices []*discoveryv1.EndpointSlice, snapshots []nodelatency.Snapshot, previous map[string]policy.ZoneRoutingState, now time.Time, config policy.LatencyConfig, freshness time.Duration, grace *LatencyGrace) (adaptivePlan, error) {
	nodes, endpoints, err := adaptiveInputs(ctx, nodeReader, cpuReader, endpointSlices)
	if err != nil {
		return adaptivePlan{}, err
	}
	latencies := make([]policy.NodeLatency, 0)
	freshSnapshots := 0
	rejectedMeasurements := 0
	for _, snapshot := range snapshots {
		// now is taken before the probes are read and node clocks differ, so a
		// fresh snapshot can be stamped slightly ahead of it.
		age := now.Sub(snapshot.ObservedAt)
		if age < -freshness || age > freshness {
			rejectedMeasurements += len(snapshot.Measurements)
			continue
		}
		freshSnapshots++
		for _, measurement := range snapshot.Measurements {
			if measurement.Reachable && measurement.EWMAMillis > 0 {
				latencies = append(latencies, policy.NodeLatency{
					SourceNode: snapshot.SourceNode, DestinationNode: measurement.NodeName, EWMAMillis: measurement.EWMAMillis,
				})
			} else {
				rejectedMeasurements++
			}
		}
	}
	accepted := len(latencies)
	latencies = grace.fill(now, latencies)
	policyPlan := policy.PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	plan := splitHintPlan(endpointSlices, policyPlan.HintZones, policyPlan.ZoneUtilization, policyPlan.ZoneScores, policyPlan.State)
	plan.ZoneRTTs, plan.CompleteObservations = policyPlan.ZoneRTTs, policyPlan.CompleteObservations
	plan.LatencyConfig, plan.Freshness = config, freshness
	plan.PreviousRoutingState = previous
	plan.DecisionReasons = policyPlan.DecisionReasons
	plan.LatencySnapshotsRead = len(snapshots)
	plan.FreshLatencySnapshots = freshSnapshots
	plan.AcceptedLatencyMeasurements = accepted
	plan.RejectedLatencyMeasurements = rejectedMeasurements
	plan.ReusedLatencyMeasurements = len(latencies) - accepted
	plan.EvaluatedAt = now
	return plan, nil
}

func adaptiveHintPlan(ctx context.Context, nodeReader client.Reader, cpuReader NodeCPUReader, endpointSlices []*discoveryv1.EndpointSlice, regionOnly bool) (adaptivePlan, error) {
	nodes, endpoints, err := adaptiveInputs(ctx, nodeReader, cpuReader, endpointSlices)
	if err != nil {
		return adaptivePlan{}, err
	}
	policyPlan := policy.PlanAdaptive(nodes, endpoints, cpuExpansionThreshold, regionOnly)
	return splitHintPlan(endpointSlices, policyPlan.HintZones, policyPlan.ZoneUtilization, nil, nil), nil
}

func adaptiveInputs(ctx context.Context, nodeReader client.Reader, cpuReader NodeCPUReader, endpointSlices []*discoveryv1.EndpointSlice) ([]policy.NodeCPU, []policy.Endpoint, error) {
	endpoints := make([]policy.Endpoint, 0)
	for _, endpointSlice := range endpointSlices {
		for _, endpoint := range endpointSlice.Endpoints {
			policyEndpoint := policy.Endpoint{Healthy: endpointIsHealthy(endpoint)}
			if endpoint.NodeName != nil {
				policyEndpoint.NodeName = *endpoint.NodeName
			}
			if endpoint.Zone != nil {
				policyEndpoint.Zone = *endpoint.Zone
			}
			endpoints = append(endpoints, policyEndpoint)
		}
	}

	if nodeReader == nil {
		return nil, endpoints, nil
	}
	nodeList := &corev1.NodeList{}
	if err := nodeReader.List(ctx, nodeList); err != nil {
		return nil, nil, err
	}
	sort.Slice(nodeList.Items, func(i, j int) bool { return nodeList.Items[i].Name < nodeList.Items[j].Name })

	nodes := make([]policy.NodeCPU, 0, len(nodeList.Items))
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		zone := node.Labels[corev1.LabelTopologyZone]
		// Control-plane nodes run no latency probe (see the DaemonSet's node
		// affinity). Counted as a zone's node, one would leave the zone without
		// remote latency paths and dilute its CPU.
		if _, controlPlane := node.Labels[controlPlaneNodeLabel]; zone == "" || controlPlane {
			continue
		}
		capacity := node.Status.Capacity.Cpu().MilliValue()
		if cpuReader != nil && capacity <= 0 {
			return nil, nil, fmt.Errorf("node %q has no CPU capacity", node.Name)
		}
		var observation metricsserver.CPUObservation
		cpuUnknown := false
		if cpuReader != nil {
			var err error
			observation, err = cpuReader.ReadNodeCPU(ctx, node.Name)
			if err != nil {
				// One unavailable node must not stall routing for every zone;
				// the planner treats its zone's CPU as a missing observation.
				observationFailures.WithLabelValues("cpu").Inc()
				log.FromContext(ctx).Error(err, "node CPU unavailable; treating it as a missing observation", "node", node.Name, "zone", zone)
				cpuUnknown = true
			}
		}
		nodes = append(nodes, policy.NodeCPU{
			Name: node.Name, Zone: zone, Region: node.Labels[corev1.LabelTopologyRegion], UsageMilliCPU: observation.UsageMilliCPU, CapacityMilliCPU: capacity, CPUUnknown: cpuUnknown,
			SampleStart: observation.Timestamp.Add(-observation.Window),
		})
		if cpuReader != nil && !cpuUnknown {
			log.FromContext(ctx).Info("observed node CPU", "node", node.Name, "zone", zone,
				"usageMilliCPU", observation.UsageMilliCPU, "capacityMilliCPU", capacity,
				"timestamp", observation.Timestamp, "window", observation.Window)
		}
	}
	return nodes, endpoints, nil
}

func splitHintPlan(endpointSlices []*discoveryv1.EndpointSlice, hints [][]string, utilization map[string]float64, scores map[string]map[string]float64, state map[string]policy.ZoneRoutingState) adaptivePlan {
	plan := adaptivePlan{ZoneUtilization: utilization, ZoneScores: scores, RoutingState: state}
	offset := 0
	for _, endpointSlice := range endpointSlices {
		nextOffset := offset + len(endpointSlice.Endpoints)
		plan.Slices = append(plan.Slices, endpointSliceHintPlan{
			EndpointSlice: endpointSlice,
			HintZones:     hints[offset:nextOffset],
		})
		offset = nextOffset
	}
	return plan
}

func endpointIsHealthy(endpoint discoveryv1.Endpoint) bool {
	return (endpoint.Conditions.Ready == nil || *endpoint.Conditions.Ready) &&
		(endpoint.Conditions.Terminating == nil || !*endpoint.Conditions.Terminating)
}

func (r *EndpointSliceReconciler) nodeReader() client.Reader {
	if r.NodeReader != nil {
		return r.NodeReader
	}
	return r.Client
}

func (r *EndpointSliceReconciler) logAdaptivePlan(ctx context.Context, plan adaptivePlan) {
	if len(plan.RoutingState) > 0 {
		log.FromContext(ctx).Info("evaluated latency inputs",
			"snapshotsRead", plan.LatencySnapshotsRead,
			"freshSnapshots", plan.FreshLatencySnapshots,
			"acceptedMeasurements", plan.AcceptedLatencyMeasurements,
			"rejectedMeasurements", plan.RejectedLatencyMeasurements,
			"reusedMeasurements", plan.ReusedLatencyMeasurements,
			"freshness", plan.Freshness)
		for _, sourceZone := range sortedStringKeys(plan.RoutingState) {
			decision := plan.RoutingState[sourceZone]
			previous := plan.PreviousRoutingState[sourceZone]
			selectedScore, selectedScoreAvailable := plan.ZoneScores[sourceZone][decision.DestinationZone]
			cooldownRemaining := time.Duration(0)
			if remaining := plan.LatencyConfig.Cooldown - plan.EvaluatedAt.Sub(previous.ChangedAt); previous.DestinationZone != "" && remaining > 0 {
				cooldownRemaining = remaining.Round(time.Millisecond)
			}
			log.FromContext(ctx).Info("evaluated latency-aware routing",
				"sourceZone", sourceZone,
				"previousDestinationZone", previous.DestinationZone,
				"destinationZone", decision.DestinationZone,
				"reason", plan.DecisionReasons[sourceZone],
				"switched", previous.DestinationZone != "" && previous.DestinationZone != decision.DestinationZone,
				"scores", plan.ZoneScores[sourceZone],
				"selectedScore", selectedScore,
				"selectedScoreAvailable", selectedScoreAvailable,
				"changedAt", decision.ChangedAt,
				"cooldownRemaining", cooldownRemaining,
				"localReturnSince", decision.LocalReturnSince,
				"capacityBlocked", decision.CapacityBlocked,
				"destinationUtilization", plan.ZoneUtilization[decision.DestinationZone])
		}
		return
	}
	zones := make([]string, 0, len(plan.ZoneUtilization))
	for zone := range plan.ZoneUtilization {
		zones = append(zones, zone)
	}
	sort.Strings(zones)
	for _, zone := range zones {
		log.FromContext(ctx).Info("evaluated source zone CPU",
			"zone", zone,
			"utilization", plan.ZoneUtilization[zone],
			"expansionThreshold", cpuExpansionThreshold,
			"expanded", plan.ZoneUtilization[zone] >= cpuExpansionThreshold,
		)
	}
}

func sortedStringKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func endpointSlicesForService(ctx context.Context, reader client.Reader, current *discoveryv1.EndpointSlice) ([]*discoveryv1.EndpointSlice, error) {
	endpointSlices := &discoveryv1.EndpointSliceList{}
	if err := reader.List(ctx, endpointSlices,
		client.InNamespace(current.Namespace),
		client.MatchingLabels{
			discoveryv1.LabelManagedBy:   kubernetesManagedBy,
			discoveryv1.LabelServiceName: current.Labels[discoveryv1.LabelServiceName],
		},
	); err != nil {
		return nil, err
	}

	result := make([]*discoveryv1.EndpointSlice, 0, len(endpointSlices.Items)+1)
	foundCurrent := false
	for i := range endpointSlices.Items {
		if endpointSlices.Items[i].Name == current.Name {
			result = append(result, current)
			foundCurrent = true
		} else {
			result = append(result, &endpointSlices.Items[i])
		}
	}
	if !foundCurrent {
		result = append(result, current)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (r *EndpointSliceReconciler) SetupWithManager(manager ctrl.Manager) error {
	if r.UsePolicies {
		if err := ctrl.NewControllerManagedBy(manager).Named("service-locality-policy").For(&corev1.Service{}).Complete(&servicePolicyReconciler{slices: r}); err != nil {
			return err
		}
	}
	ctrl.Log.WithName("endpoint-slice-controller").Info("adaptive routing policy configured",
		"metricsRefreshInterval", metricsRefreshInterval,
		"latencyFreshness", latencyFreshness,
		"latencyRTTWeight", latencyRTTWeight,
		"latencyCPUWeight", latencyCPUWeight,
		"remoteLocalityPenalty", remoteLocalityPenalty,
		"routingSwitchMargin", routingSwitchMargin,
		"routingCooldown", routingCooldown,
		"destinationCPURecoveryLimit", destinationCPURecoveryLimit,
		"localReturnStabilization", localReturnStabilization,
		"localExpansionLimit", localExpansionLimit,
		"cpuObservationGrace", cpuObservationGrace,
		"latencyObservationGrace", latencyObservationGrace)

	managedByKubernetes := predicate.NewPredicateFuncs(func(object client.Object) bool {
		return object.GetLabels()[discoveryv1.LabelManagedBy] == kubernetesManagedBy
	})
	serviceOptedIn := predicate.NewPredicateFuncs(func(object client.Object) bool {
		return isAdaptiveMode(object.GetAnnotations()[topologyModeAnnotation])
	})

	return ctrl.NewControllerManagedBy(manager).
		For(&discoveryv1.EndpointSlice{}, builder.WithPredicates(managedByKubernetes)).
		Watches(
			&corev1.Service{},
			handler.EnqueueRequestsFromMapFunc(r.requestsForService),
			builder.WithPredicates(serviceOptedIn),
		).
		Complete(r)
}

func (r *EndpointSliceReconciler) requestsForService(ctx context.Context, object client.Object) []ctrl.Request {
	endpointSlices := &discoveryv1.EndpointSliceList{}
	if err := r.List(ctx, endpointSlices,
		client.InNamespace(object.GetNamespace()),
		client.MatchingLabels{
			discoveryv1.LabelManagedBy:   kubernetesManagedBy,
			discoveryv1.LabelServiceName: object.GetName(),
		},
	); err != nil {
		log.FromContext(ctx).Error(err, "list EndpointSlices for Service", "service", client.ObjectKeyFromObject(object))
		return nil
	}

	requests := make([]ctrl.Request, 0, len(endpointSlices.Items))
	for _, endpointSlice := range endpointSlices.Items {
		requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&endpointSlice)})
	}
	sort.Slice(requests, func(i, j int) bool {
		return requests[i].NamespacedName.String() < requests[j].NamespacedName.String()
	})
	return requests
}

func adaptiveHintsEnabledForSlice(ctx context.Context, reader client.Reader, endpointSlice *discoveryv1.EndpointSlice) (bool, error) {
	if endpointSlice.Labels[discoveryv1.LabelManagedBy] != kubernetesManagedBy {
		return false, nil
	}
	serviceName := endpointSlice.Labels[discoveryv1.LabelServiceName]
	if serviceName == "" {
		return false, nil
	}

	service := &corev1.Service{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: endpointSlice.Namespace, Name: serviceName}, service); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}

	return isAdaptiveMode(service.Annotations[topologyModeAnnotation]) && !nativeTopologyPolicy(service), nil
}

// nativeTopologyPolicy reports whether the Service selects a routing policy
// that Kubernetes itself implements and that would compete with the operator's
// hints: trafficDistribution, or a topology annotation the EndpointSlice
// controller acts on (Auto; the deprecated annotation takes precedence, as in
// the controller). Other topology-mode values are ignored by Kubernetes, but
// some data planes (Cilium) only honour hints when the annotation is set, so a
// Service may carry one such as "Adaptive".
func nativeTopologyPolicy(service *corev1.Service) bool {
	if service.Spec.TrafficDistribution != nil {
		return true
	}
	value, ok := service.Annotations[corev1.DeprecatedAnnotationTopologyAwareHints]
	if !ok {
		value = service.Annotations[corev1.AnnotationTopologyMode]
	}
	return value == "Auto" || value == "auto"
}

func isAdaptiveMode(mode string) bool {
	return mode == adaptiveTopologyMode || mode == adaptiveRegionOnlyMode
}

func regionOnlyForSlice(ctx context.Context, reader client.Reader, slice *discoveryv1.EndpointSlice) (bool, error) {
	service := &corev1.Service{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]}, service); err != nil {
		return false, err
	}
	return service.Annotations[topologyModeAnnotation] == adaptiveRegionOnlyMode, nil
}
