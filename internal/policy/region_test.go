package policy

import (
	"reflect"
	"testing"
	"time"
)

func TestRegionalSelection(t *testing.T) {
	now := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, regionA, regionB, want string
		usageB                       int64
		previous                     bool
		elapsed                      time.Duration
		regionOnly, noLocal          bool
		fallback                     string
	}{
		{name: "prefer capacity in source region", regionA: "west", regionB: "west", usageB: 500, want: "b"},
		{name: "exhausted region permits cross-region relief", regionA: "west", regionB: "west", usageB: 850, want: "c"},
		{name: "unlabelled topology retains score selection", usageB: 500, want: "c"},
		{name: "unknown source region is not shared locality", regionB: "west", usageB: 500, want: "c"},
		{name: "regional recovery respects cooldown", regionA: "west", regionB: "west", usageB: 500, previous: true, elapsed: time.Second, want: "c"},
		{name: "regional recovery overrides a cheaper remote score", regionA: "west", regionB: "west", usageB: 500, previous: true, elapsed: time.Minute, want: "b"},
		{name: "region-only retains overloaded local", regionA: "west", regionB: "west", usageB: 900, regionOnly: true, want: "a"},
		{name: "region-only fallback stays regional when overloaded", regionA: "west", regionB: "west", usageB: 900, regionOnly: true, noLocal: true, fallback: "west"},
		{name: "region-only without metadata stays local", usageB: 500, regionOnly: true, want: "a"},
		{name: "scope change removes retained cross-region decision immediately", regionA: "west", regionB: "west", usageB: 500, previous: true, elapsed: time.Second, regionOnly: true, want: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := []NodeCPU{{Name: "a", Zone: "a", Region: tc.regionA, UsageMilliCPU: 1000, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", Region: tc.regionB, UsageMilliCPU: tc.usageB, CapacityMilliCPU: 1000}, {Name: "c", Zone: "c", Region: "north", CapacityMilliCPU: 1000}}
			endpoints := []Endpoint{{NodeName: "a", Zone: "a", Healthy: true}, {NodeName: "b", Zone: "b", Healthy: true}, {NodeName: "c", Zone: "c", Healthy: true}}
			endpoints[0].Healthy = !tc.noLocal
			latencies := []NodeLatency{{SourceNode: "a", DestinationNode: "b", EWMAMillis: 10}, {SourceNode: "a", DestinationNode: "c", EWMAMillis: 1}}
			var previous map[string]ZoneRoutingState
			if tc.previous {
				previous = map[string]ZoneRoutingState{"a": {DestinationZone: "c", ChangedAt: now.Add(-tc.elapsed)}}
			}
			config := LatencyConfig{RTTWeight: 1, CPUWeight: 100, Cooldown: 30 * time.Second, RegionOnly: tc.regionOnly}
			plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
			changed := now
			if tc.previous && tc.want == "c" {
				changed = previous["a"].ChangedAt
			}
			want := ZoneRoutingState{DestinationZone: tc.want, FallbackRegion: tc.fallback, ChangedAt: changed}
			if plan.State["a"] != want {
				t.Fatalf("source a state = %+v, want %+v", plan.State["a"], want)
			}
			if tc.regionOnly {
				for i, hintZones := range plan.HintZones {
					for _, source := range hintZones {
						if source == "a" && !sameRegion("a", endpoints[i].Zone, RegionsByZone(nodes)) {
							t.Fatalf("region-only source a assigned to %s", endpoints[i].Zone)
						}
					}
				}
			}
			nodes[0], nodes[2] = nodes[2], nodes[0]
			if reordered := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config); !reflect.DeepEqual(plan, reordered) {
				t.Fatal("node ordering changed regional plan")
			}
		})
	}
}

func TestRegionalFallbackAndCPUStartup(t *testing.T) {
	nodes := []NodeCPU{{Name: "a", Zone: "a", Region: "west", UsageMilliCPU: 900, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", Region: "west", CapacityMilliCPU: 1000}, {Name: "c", Zone: "c", Region: "north", CapacityMilliCPU: 1000}}
	endpoints := []Endpoint{{NodeName: "a", Zone: "a"}, {NodeName: "b", Zone: "b", Healthy: true}, {NodeName: "c", Zone: "c", Healthy: true}}
	plan := PlanLatencyAdaptive(time.Time{}, nodes, endpoints, nil, nil, LatencyConfig{})
	if plan.State["a"] != (ZoneRoutingState{FallbackRegion: "west"}) || !reflect.DeepEqual(plan.HintZones, [][]string{nil, {"a", "b"}, {"c"}}) {
		t.Fatalf("regional fallback = %+v", plan)
	}
	startup := PlanAdaptive(nodes, endpoints, .85, false)
	if !reflect.DeepEqual(startup.HintZones, plan.HintZones) {
		t.Fatalf("startup hints = %v, want %v", startup.HintZones, plan.HintZones)
	}
	// No healthy regional destination: the unrestricted policy remains available globally.
	endpoints[1].Healthy = false
	plan = PlanLatencyAdaptive(time.Time{}, nodes, endpoints, nil, plan.State, LatencyConfig{})
	if plan.State["a"].FallbackRegion != "" || !reflect.DeepEqual(plan.HintZones, [][]string{nil, nil, {"a", "b", "c"}}) {
		t.Fatalf("global fallback = %+v", plan)
	}
}

func TestAmbiguousRegionLabelsDoNotCreateRegionalPreference(t *testing.T) {
	nodes := []NodeCPU{{Zone: "a", Region: "west"}, {Zone: "a", Region: "east"}, {Zone: "a", Region: "west"}, {Zone: "b"}, {Zone: "b", Region: "east"}, {Zone: "c", Region: "north"}}
	want := map[string]string{"a": "", "b": "", "c": "north"}
	if got := RegionsByZone(nodes); !reflect.DeepEqual(got, want) {
		t.Fatalf("regions = %v, want %v", got, want)
	}
}

func TestNineZonesAcrossThreeRegions(t *testing.T) {
	var nodes []NodeCPU
	var endpoints []Endpoint
	previous := make(map[string]ZoneRoutingState)
	var want [][]string
	for _, group := range []struct {
		region string
		zones  []string
	}{
		{"west", []string{"west-a", "west-b", "west-c"}},
		{"north", []string{"north-a", "north-b", "north-c"}},
		{"east", []string{"east-a", "east-b", "east-c"}},
	} {
		for i, zone := range group.zones {
			nodes = append(nodes, NodeCPU{Name: zone, Zone: zone, Region: group.region, UsageMilliCPU: 100, CapacityMilliCPU: 1000})
			endpoints = append(endpoints, Endpoint{NodeName: zone, Zone: zone, Healthy: true})
			previous[zone] = ZoneRoutingState{DestinationZone: group.zones[(i+1)%3]}
			want = append(want, group.zones)
		}
	}
	for _, restricted := range []bool{false, true} {
		// Lost RTT observations of retained destinations widen within each region.
		plan := PlanLatencyAdaptive(time.Time{}, nodes, endpoints, nil, previous, LatencyConfig{RegionOnly: restricted})
		if !reflect.DeepEqual(plan.HintZones, want) {
			t.Fatalf("nine-zone plan (restricted=%v) = %v, want %v", restricted, plan.HintZones, want)
		}
	}
}

func TestRegionOnlyWithoutHealthyRegionalEndpoints(t *testing.T) {
	nodes := []NodeCPU{{Name: "a", Zone: "a", Region: "west", CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", Region: "east", CapacityMilliCPU: 1000}}
	endpoints := []Endpoint{{NodeName: "b", Zone: "b", Healthy: true}}
	plan := PlanLatencyAdaptive(time.Time{}, nodes, endpoints, nil, nil, LatencyConfig{RegionOnly: true})
	if plan.State["a"] != (ZoneRoutingState{FallbackRegion: "west"}) || !reflect.DeepEqual(plan.HintZones, [][]string{{"b"}}) {
		t.Fatalf("out-of-region-only availability changed region-only plan: %+v", plan)
	}
}
