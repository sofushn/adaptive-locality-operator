package policy

import (
	"reflect"
	"testing"
)

func TestPlanAdaptiveExpandsOverloadedZoneOnlyToHealthyEndpoints(t *testing.T) {
	t.Parallel()

	plan := PlanAdaptive(
		[]NodeCPU{
			{Zone: "zone-a", UsageMilliCPU: 850, CapacityMilliCPU: 1000},
			{Zone: "zone-b", UsageMilliCPU: 200, CapacityMilliCPU: 1000},
		},
		[]Endpoint{
			{Zone: "zone-a", Healthy: true},
			{Zone: "zone-b", Healthy: true},
			{Zone: "zone-b", Healthy: false},
			{Zone: "zone-a", Healthy: false},
		},
		0.85, false,
	)

	wantHints := [][]string{{"zone-a"}, {"zone-a", "zone-b"}, {"zone-b"}, nil}
	if !reflect.DeepEqual(plan.HintZones, wantHints) {
		t.Fatalf("hint zones = %v, want %v", plan.HintZones, wantHints)
	}
	if plan.ZoneUtilization["zone-a"] != 0.85 || plan.ZoneUtilization["zone-b"] != 0.2 {
		t.Fatalf("zone utilization = %v", plan.ZoneUtilization)
	}
}

func TestPlanAdaptiveAggregatesNodeCPUByZone(t *testing.T) {
	t.Parallel()

	plan := PlanAdaptive(
		[]NodeCPU{
			{Zone: "zone-a", UsageMilliCPU: 900, CapacityMilliCPU: 1000},
			{Zone: "zone-a", UsageMilliCPU: 700, CapacityMilliCPU: 1000},
		},
		[]Endpoint{{Zone: "zone-a", Healthy: true}, {Zone: "zone-b", Healthy: true}},
		0.85, false,
	)

	want := [][]string{{"zone-a"}, {"zone-b"}}
	if !reflect.DeepEqual(plan.HintZones, want) {
		t.Fatalf("hint zones = %v, want %v", plan.HintZones, want)
	}
}

func TestRankDestinationsUsesLocalityHeadroomAndNodeName(t *testing.T) {
	t.Parallel()

	nodes := []NodeCPU{
		{Name: "node-z", Zone: "zone-a", UsageMilliCPU: 900, CapacityMilliCPU: 1000},
		{Name: "node-b", Zone: "zone-b", UsageMilliCPU: 100, CapacityMilliCPU: 1000},
		{Name: "node-a", Zone: "zone-b", UsageMilliCPU: 100, CapacityMilliCPU: 1000},
		{Name: "node-c", Zone: "zone-b", UsageMilliCPU: 300, CapacityMilliCPU: 1000},
	}
	endpoints := []Endpoint{
		{NodeName: "node-z", Zone: "zone-a", Healthy: true},
		{NodeName: "node-b", Zone: "zone-b", Healthy: true},
		{NodeName: "node-a", Zone: "zone-b", Healthy: true},
		{NodeName: "node-c", Zone: "zone-b", Healthy: true},
		{NodeName: "node-0", Zone: "zone-a", Healthy: false},
	}

	want := []int{0, 2, 1, 3}
	if got := rankDestinations("zone-a", nodes, endpoints); !reflect.DeepEqual(got, want) {
		t.Fatalf("destination order = %v, want %v", got, want)
	}
}

func TestPlanAdaptiveSortsHintZones(t *testing.T) {
	t.Parallel()

	plan := PlanAdaptive(
		[]NodeCPU{
			{Name: "node-z", Zone: "zone-z", UsageMilliCPU: 900, CapacityMilliCPU: 1000},
			{Name: "node-a", Zone: "zone-a", UsageMilliCPU: 900, CapacityMilliCPU: 1000},
			{Name: "node-b", Zone: "zone-b", UsageMilliCPU: 100, CapacityMilliCPU: 1000},
		},
		[]Endpoint{{NodeName: "node-b", Zone: "zone-b", Healthy: true}},
		0.85, false,
	)

	want := [][]string{{"zone-a", "zone-b", "zone-z"}}
	if !reflect.DeepEqual(plan.HintZones, want) {
		t.Fatalf("hint zones = %v, want %v", plan.HintZones, want)
	}
}
