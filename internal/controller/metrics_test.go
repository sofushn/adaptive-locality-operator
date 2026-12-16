package controller

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	"k8s.io/apimachinery/pkg/types"
)

func TestRoutingMetricsCountOnlyDecisionChanges(t *testing.T) {
	service := types.NamespacedName{Namespace: "metrics-test", Name: "catalog"}
	local := map[string]policy.ZoneRoutingState{"a": {DestinationZone: "a"}}
	expanded := map[string]policy.ZoneRoutingState{"a": {DestinationZone: "b"}}
	reasons := map[string]string{"a": "score-improvement"}
	recordRoutingMetrics(service, adaptivePlan{CompleteObservations: true, PreviousRoutingState: local, RoutingState: expanded, DecisionReasons: reasons})
	// Repeated evaluation of a retained decision is not a transition.
	recordRoutingMetrics(service, adaptivePlan{CompleteObservations: true, PreviousRoutingState: expanded, RoutingState: expanded, DecisionReasons: reasons})
	if got := testutil.ToFloat64(routingTransitions.WithLabelValues("metrics-test", "catalog", "a", "Expanded", "score-improvement")); got != 1 {
		t.Fatalf("transitions = %v, want 1", got)
	}
	if got := testutil.ToFloat64(routingEvaluations.WithLabelValues("metrics-test", "catalog", "complete")); got != 2 {
		t.Fatalf("evaluations = %v, want 2", got)
	}
	recordRoutingMetrics(service, adaptivePlan{PreviousRoutingState: expanded, RoutingState: local, DecisionReasons: reasons})
	if got := testutil.ToFloat64(routingDecisions.WithLabelValues("metrics-test", "catalog", "a", "Expanded", "b")); got != 0 {
		t.Fatal("stale decision series retained")
	}
	if got := testutil.ToFloat64(routingDecisions.WithLabelValues("metrics-test", "catalog", "a", "Local", "a")); got != 1 {
		t.Fatal("current decision series missing")
	}
}
