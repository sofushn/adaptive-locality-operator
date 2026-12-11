package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Experiment metrics. Policy status keeps only the latest decision; these
// series let a run reconstruct decision churn, API writes, and degraded inputs.
var (
	routingTransitions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "adaptive_locality_routing_transitions_total",
		Help: "Source-zone routing decision changes by resulting state and decision reason.",
	}, []string{"namespace", "service", "source_zone", "state", "reason"})
	routingDecisions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "adaptive_locality_routing_decision",
		Help: "Current routing decision per source zone; the value is always 1.",
	}, []string{"namespace", "service", "source_zone", "state", "destination_zone"})
	routingEvaluations = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "adaptive_locality_evaluations_total",
		Help: "Completed routing evaluations by observation completeness.",
	}, []string{"namespace", "service", "observations"})
	hintPatches = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "adaptive_locality_hint_patches_total",
		Help: "Hint-only EndpointSlice patches written by reconciliation.",
	}, []string{"namespace", "service"})
	admissionMutations = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "adaptive_locality_admission_mutations_total",
		Help: "Native EndpointSlice writes whose hints admission changed.",
	}, []string{"namespace", "service", "plan_source"})
	admissionFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "adaptive_locality_admission_failures_total",
		Help: "EndpointSlice writes admitted unchanged because hint planning failed.",
	}, []string{"namespace", "service"})
	observationFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "adaptive_locality_observation_failures_total",
		Help: "Failed node CPU or latency probe reads treated as missing observations.",
	}, []string{"signal"})
)

func init() {
	metrics.Registry.MustRegister(routingTransitions, routingDecisions, routingEvaluations, hintPatches, admissionMutations, admissionFailures, observationFailures)
}

func recordRoutingMetrics(service types.NamespacedName, plan adaptivePlan) {
	observations := "complete"
	if !plan.CompleteObservations {
		observations = "incomplete"
	}
	routingEvaluations.WithLabelValues(service.Namespace, service.Name, observations).Inc()
	routingDecisions.DeletePartialMatch(prometheus.Labels{"namespace": service.Namespace, "service": service.Name})
	for source, decision := range plan.RoutingState {
		state := routingStateName(source, decision)
		routingDecisions.WithLabelValues(service.Namespace, service.Name, source, state, decision.DestinationZone).Set(1)
		previous, existed := plan.PreviousRoutingState[source]
		if !existed || previous.DestinationZone != decision.DestinationZone || previous.FallbackRegion != decision.FallbackRegion {
			routingTransitions.WithLabelValues(service.Namespace, service.Name, source, state, plan.DecisionReasons[source]).Inc()
		}
	}
}
