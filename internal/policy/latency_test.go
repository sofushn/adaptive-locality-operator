package policy

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func TestPlanLatencyAdaptiveCombinesEWMAAndCPU(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	plan := PlanLatencyAdaptive(now,
		[]NodeCPU{
			{Name: "node-a", Zone: "zone-a", UsageMilliCPU: 900, CapacityMilliCPU: 1000},
			{Name: "node-b", Zone: "zone-b", UsageMilliCPU: 100, CapacityMilliCPU: 1000},
		},
		[]Endpoint{
			{NodeName: "node-a", Zone: "zone-a", Healthy: true},
			{NodeName: "node-b", Zone: "zone-b", Healthy: true},
		},
		[]NodeLatency{
			{SourceNode: "node-a", DestinationNode: "node-b", EWMAMillis: 2},
			{SourceNode: "node-b", DestinationNode: "node-a", EWMAMillis: 2},
		}, nil,
		LatencyConfig{RTTWeight: 1, CPUWeight: 25, LocalityPenalty: 5, SwitchMargin: 2, Cooldown: 30 * time.Second},
	)

	wantHints := [][]string{{"zone-a"}, {"zone-a", "zone-b"}}
	if !reflect.DeepEqual(plan.HintZones, wantHints) {
		t.Fatalf("hint zones = %v, want %v", plan.HintZones, wantHints)
	}
	if plan.State["zone-a"].DestinationZone != "zone-b" {
		t.Fatalf("zone-a destination = %q, want zone-b", plan.State["zone-a"].DestinationZone)
	}
}

func TestPlanLatencyAdaptiveAppliesMarginAndCooldown(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	nodes := []NodeCPU{
		{Name: "node-a", Zone: "zone-a", UsageMilliCPU: 500, CapacityMilliCPU: 1000},
		{Name: "node-b", Zone: "zone-b", UsageMilliCPU: 100, CapacityMilliCPU: 1000},
	}
	endpoints := []Endpoint{
		{NodeName: "node-a", Zone: "zone-a", Healthy: true},
		{NodeName: "node-b", Zone: "zone-b", Healthy: true},
	}
	config := LatencyConfig{RTTWeight: 1, CPUWeight: 25, LocalityPenalty: 5, SwitchMargin: 2, Cooldown: 30 * time.Second}
	previous := map[string]ZoneRoutingState{"zone-a": {DestinationZone: "zone-a", ChangedAt: now}}
	latencies := []NodeLatency{{SourceNode: "node-a", DestinationNode: "node-b", EWMAMillis: 1}}

	duringCooldown := PlanLatencyAdaptive(now.Add(10*time.Second), nodes, endpoints, latencies, previous, config)
	if got := duringCooldown.State["zone-a"].DestinationZone; got != "zone-a" {
		t.Fatalf("destination during cooldown = %q, want zone-a", got)
	}
	if got := duringCooldown.DecisionReasons["zone-a"]; got != "cooldown" {
		t.Fatalf("decision reason during cooldown = %q, want cooldown", got)
	}
	afterCooldown := PlanLatencyAdaptive(now.Add(31*time.Second), nodes, endpoints, latencies, previous, config)
	if got := afterCooldown.State["zone-a"].DestinationZone; got != "zone-b" {
		t.Fatalf("destination after cooldown = %q, want zone-b", got)
	}
	if got := afterCooldown.DecisionReasons["zone-a"]; got != "score-improvement" {
		t.Fatalf("decision reason after cooldown = %q, want score-improvement", got)
	}

	smallImprovementNodes := append([]NodeCPU(nil), nodes...)
	smallImprovementNodes[0].UsageMilliCPU = 420
	margin := PlanLatencyAdaptive(now.Add(31*time.Second), smallImprovementNodes, endpoints, latencies, previous, config)
	if got := margin.State["zone-a"].DestinationZone; got != "zone-a" {
		t.Fatalf("destination inside margin = %q, want zone-a", got)
	}
	if got := margin.DecisionReasons["zone-a"]; got != "hysteresis" {
		t.Fatalf("decision reason inside margin = %q, want hysteresis", got)
	}

	unavailable := PlanLatencyAdaptive(now.Add(10*time.Second), nodes, endpoints[:1], latencies, previous, config)
	if got := unavailable.State["zone-a"].DestinationZone; got != "zone-a" {
		t.Fatalf("destination after remote failure = %q, want zone-a", got)
	}
}

func TestPlanLatencyAdaptiveInfersSameNodeRTTAndIgnoresUnhealthyEndpoints(t *testing.T) {
	t.Parallel()

	plan := PlanLatencyAdaptive(time.Time{},
		[]NodeCPU{{Name: "node-a", Zone: "zone-a", CapacityMilliCPU: 1000}},
		[]Endpoint{
			{NodeName: "node-a", Zone: "zone-a", Healthy: true},
			{NodeName: "node-b", Zone: "zone-b", Healthy: false},
		}, nil, nil,
		LatencyConfig{},
	)
	if !reflect.DeepEqual(plan.HintZones, [][]string{{"zone-a"}, nil}) {
		t.Fatalf("hint zones = %v", plan.HintZones)
	}
}

func TestPlanLatencyAdaptiveUsesGlobalFallbackWithoutUsableLatencyOrLocalEndpoint(t *testing.T) {
	t.Parallel()

	plan := PlanLatencyAdaptive(time.Time{},
		[]NodeCPU{{Name: "node-a", Zone: "zone-a", CapacityMilliCPU: 1000}},
		[]Endpoint{
			{NodeName: "node-b", Zone: "zone-b", Healthy: true},
			{NodeName: "node-c", Zone: "zone-c", Healthy: true},
		}, nil, nil, LatencyConfig{},
	)
	if !reflect.DeepEqual(plan.HintZones, [][]string{{"zone-a"}, {"zone-a"}}) {
		t.Fatalf("hint zones = %v", plan.HintZones)
	}
}

func TestPlanLatencyAdaptiveWidensWhenCurrentRemoteScoreBecomesUnknown(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	plan := PlanLatencyAdaptive(now,
		[]NodeCPU{
			{Name: "node-a", Zone: "zone-a", CapacityMilliCPU: 1000},
			{Name: "node-b", Zone: "zone-b", CapacityMilliCPU: 1000},
		},
		[]Endpoint{
			{NodeName: "node-a", Zone: "zone-a", Healthy: true},
			{NodeName: "node-b", Zone: "zone-b", Healthy: true},
		}, nil,
		map[string]ZoneRoutingState{"zone-a": {DestinationZone: "zone-b", ChangedAt: now.Add(-time.Minute)}},
		LatencyConfig{},
	)
	if !reflect.DeepEqual(plan.HintZones, [][]string{{"zone-a"}, {"zone-a", "zone-b"}}) {
		t.Fatalf("hint zones = %v", plan.HintZones)
	}
}

func TestDestinationCapacityGuard(t *testing.T) {
	now := time.Date(2026, time.September, 5, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name             string
		usageB, usageC   int64
		limit            float64
		noLocal, current bool
		want             string
	}{
		{name: "equal eligible scores use lexical zone order", usageB: 800, usageC: 780, want: "b"},
		{name: "below threshold", usageB: 849, usageC: 900, want: "b"},
		{name: "at threshold chooses alternative", usageB: 850, usageC: 800, want: "c"},
		{name: "above threshold chooses alternative", usageB: 851, usageC: 800, want: "c"},
		{name: "all overloaded retains local", usageB: 900, usageC: 900, want: "a"},
		{name: "all overloaded without local uses global", usageB: 900, usageC: 900, noLocal: true},
		{name: "current overload bypasses cooldown and margin", usageB: 850, usageC: 800, current: true, want: "c"},
		{name: "current overload returns local", usageB: 850, usageC: 900, current: true, want: "a"},
		{name: "current overload without local uses global", usageB: 850, usageC: 900, current: true, noLocal: true},
		{name: "configured limit", usageB: 850, usageC: 900, limit: .9, want: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := []NodeCPU{{Name: "a", Zone: "a", UsageMilliCPU: 1000, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", UsageMilliCPU: tc.usageB, CapacityMilliCPU: 1000}, {Name: "c", Zone: "c", UsageMilliCPU: tc.usageC, CapacityMilliCPU: 1000}}
			endpoints := []Endpoint{{NodeName: "a", Zone: "a", Healthy: !tc.noLocal}, {NodeName: "b", Zone: "b", Healthy: true}, {NodeName: "c", Zone: "c", Healthy: true}, {NodeName: "b", Zone: "b", Healthy: false}}
			latencies := []NodeLatency{{SourceNode: "a", DestinationNode: "b", EWMAMillis: 1}, {SourceNode: "a", DestinationNode: "c", EWMAMillis: 3}}
			config := LatencyConfig{RTTWeight: 1, CPUWeight: 100, DestinationCPUCapacityLimit: tc.limit, Cooldown: time.Hour, SwitchMargin: 100}
			var previous map[string]ZoneRoutingState
			if tc.current {
				previous = map[string]ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now.Add(-time.Second)}}
			}
			plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
			wantScores := 3
			if tc.noLocal {
				wantScores = 2
			}
			if len(plan.ZoneScores["a"]) != wantScores {
				t.Fatal("capacity exclusion removed diagnostic scores")
			}
			if got := plan.State["a"]; got != (ZoneRoutingState{DestinationZone: tc.want, ChangedAt: now}) {
				t.Fatalf("state = %+v, want destination %q at %v", got, tc.want, now)
			}
			for i, endpoint := range endpoints {
				hasSource := false
				for _, source := range plan.HintZones[i] {
					if source == "a" {
						hasSource = true
					}
				}
				wantSource := endpoint.Healthy && (endpoint.Zone == "a" || endpoint.Zone == tc.want || tc.want == "")
				if hasSource != wantSource {
					t.Fatalf("endpoint %d hints = %v", i, plan.HintZones[i])
				}
			}
			repeated := PlanLatencyAdaptive(now.Add(time.Second), nodes, endpoints, latencies, plan.State, config)
			if !reflect.DeepEqual(plan.State, repeated.State) || !reflect.DeepEqual(plan.HintZones, repeated.HintZones) {
				t.Fatalf("repeated evaluation changed state or hints: %+v", repeated)
			}
			nodes[0], nodes[2] = nodes[2], nodes[0]
			latencies[0], latencies[1] = latencies[1], latencies[0]
			reordered := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
			if !reflect.DeepEqual(plan, reordered) {
				t.Fatalf("input order changed plan: %+v", reordered)
			}
		})
	}
}

func TestDestinationCapacityUsesAggregateCPU(t *testing.T) {
	nodes := []NodeCPU{{Name: "a", Zone: "a", UsageMilliCPU: 1000, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", UsageMilliCPU: 900, CapacityMilliCPU: 1000}, {Name: "b2", Zone: "b", UsageMilliCPU: 2400, CapacityMilliCPU: 3000}}
	endpoints := []Endpoint{{NodeName: "a", Zone: "a", Healthy: true}, {NodeName: "b", Zone: "b", Healthy: true}}
	latencies := []NodeLatency{{SourceNode: "a", DestinationNode: "b", EWMAMillis: 1}}
	config := LatencyConfig{RTTWeight: 1, CPUWeight: 100}
	if got := PlanLatencyAdaptive(time.Time{}, nodes, endpoints, latencies, nil, config).State["a"].DestinationZone; got != "b" {
		t.Fatalf("aggregate below limit selected %q", got)
	}
	nodes[2].UsageMilliCPU = 2500
	if got := PlanLatencyAdaptive(time.Time{}, nodes, endpoints, latencies, nil, config).State["a"].DestinationZone; got != "a" {
		t.Fatalf("aggregate at limit selected %q", got)
	}
}

func TestLocalReturnStabilization(t *testing.T) {
	now := time.Date(2026, 9, 7, 12, 0, 0, 0, time.UTC)
	nodes := []NodeCPU{{Name: "a", Zone: "a", UsageMilliCPU: 100, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", UsageMilliCPU: 600, CapacityMilliCPU: 1000}}
	endpoints := []Endpoint{{NodeName: "a", Zone: "a", Healthy: true}, {NodeName: "b", Zone: "b", Healthy: true}}
	latencies := []NodeLatency{{SourceNode: "a", DestinationNode: "b", EWMAMillis: 1}, {SourceNode: "b", DestinationNode: "a", EWMAMillis: 1}}
	config := LatencyConfig{CPUWeight: 100, SwitchMargin: 2, Cooldown: 30 * time.Second, LocalReturnStabilization: 90 * time.Second}
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now}}
	start := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	want := ZoneRoutingState{DestinationZone: "b", ChangedAt: now, LocalReturnSince: now}
	if start.State["a"] != want || start.DecisionReasons["a"] != "local-return-stabilizing" {
		t.Fatalf("pending = %+v", start)
	}
	for _, elapsed := range []time.Duration{0, 89 * time.Second, 90 * time.Second} {
		got := PlanLatencyAdaptive(now.Add(elapsed), nodes, endpoints, latencies, start.State, config)
		expected := want
		if elapsed >= 90*time.Second {
			expected = ZoneRoutingState{DestinationZone: "a", ChangedAt: now.Add(elapsed)}
		}
		if got.State["a"] != expected {
			t.Fatalf("after %v: %+v", elapsed, got.State["a"])
		}
	}
	// Both input order and identical evaluations preserve pending decisions/hints.
	nodes[0], nodes[1] = nodes[1], nodes[0]
	reordered := PlanLatencyAdaptive(now, nodes, endpoints, latencies, start.State, config)
	if !reflect.DeepEqual(start.State, reordered.State) || !reflect.DeepEqual(start.HintZones, reordered.HintZones) {
		t.Fatal("pending plan is not deterministic/idempotent")
	}
	nodes[0], nodes[1] = nodes[1], nodes[0]
	// Losing the required score margin breaks the window, even if local is still best.
	nodes[0].UsageMilliCPU = 590
	reset := PlanLatencyAdaptive(now.Add(45*time.Second), nodes, endpoints, latencies, start.State, config)
	if !reset.State["a"].LocalReturnSince.IsZero() {
		t.Fatal("margin reversal retained timer")
	}
	nodes[0].UsageMilliCPU = 100
	restarted := PlanLatencyAdaptive(now.Add(60*time.Second), nodes, endpoints, latencies, reset.State, config)
	if restarted.State["a"].LocalReturnSince != now.Add(60*time.Second) {
		t.Fatal("did not restart window")
	}
	missing := PlanLatencyAdaptive(now.Add(60*time.Second), nodes, endpoints, nil, start.State, config)
	if !missing.State["a"].LocalReturnSince.IsZero() {
		t.Fatal("missing observations retained timer")
	}
	for _, failure := range []string{"unhealthy", "overloaded"} {
		t.Run(failure, func(t *testing.T) {
			ns := append([]NodeCPU(nil), nodes...)
			es := append([]Endpoint(nil), endpoints...)
			if failure == "unhealthy" {
				es[1].Healthy = false
			} else {
				ns[1].UsageMilliCPU = 850
			}
			got := PlanLatencyAdaptive(now.Add(time.Second), ns, es, latencies, start.State, config)
			if got.State["a"].DestinationZone != "a" || !got.State["a"].LocalReturnSince.IsZero() {
				t.Fatalf("safety transition delayed: %+v", got.State["a"])
			}
		})
	}
	config.LocalReturnStabilization = 0
	immediate := PlanLatencyAdaptive(now.Add(30*time.Second), nodes, endpoints, latencies, start.State, config)
	if immediate.State["a"].DestinationZone != "a" {
		t.Fatal("zero window did not disable stabilization")
	}
}

func TestCapacityRecoveryHysteresis(t *testing.T) {
	now := time.Date(2026, 9, 7, 12, 0, 0, 0, time.UTC)
	nodes := []NodeCPU{{Name: "a", Zone: "a", UsageMilliCPU: 1000, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", CapacityMilliCPU: 1000}}
	endpoints := []Endpoint{{NodeName: "a", Zone: "a", Healthy: true}, {NodeName: "b", Zone: "b", Healthy: true}}
	latencies := []NodeLatency{{SourceNode: "a", DestinationNode: "b", EWMAMillis: 1}, {SourceNode: "b", DestinationNode: "a", EWMAMillis: 1}}
	config := LatencyConfig{CPUWeight: 100, DestinationCPUCapacityLimit: .85, DestinationCPURecoveryLimit: .75}
	var state map[string]ZoneRoutingState
	for _, step := range []struct {
		cpu         int64
		blocked     bool
		destination string
	}{{849, false, "b"}, {850, true, "a"}, {800, true, "a"}, {750, true, "a"}, {749, false, "b"}} {
		nodes[1].UsageMilliCPU = step.cpu
		plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, state, config)
		if plan.State["b"].CapacityBlocked != step.blocked || plan.State["a"].DestinationZone != step.destination {
			t.Fatalf("CPU %d: %+v", step.cpu, plan.State)
		}
		state = plan.State
		repeat := PlanLatencyAdaptive(now, nodes, endpoints, latencies, state, config)
		if !reflect.DeepEqual(plan.State, repeat.State) || !reflect.DeepEqual(plan.HintZones, repeat.HintZones) {
			t.Fatal("recovery state not idempotent")
		}
		now = now.Add(time.Second)
	}
	nodes[1].UsageMilliCPU = 800
	state["b"] = ZoneRoutingState{CapacityBlocked: true}
	config.DestinationCPURecoveryLimit = .85
	disabled := PlanLatencyAdaptive(now, nodes, endpoints, latencies, state, config)
	if disabled.State["a"].DestinationZone != "b" || disabled.State["b"].CapacityBlocked {
		t.Fatal("equal thresholds did not disable latch")
	}
	// When every destination is blocked and local has no healthy endpoint,
	// explicit global fallback continues to admit healthy remote endpoints.
	config.DestinationCPURecoveryLimit = .75
	endpoints[0].Healthy = false
	global := PlanLatencyAdaptive(now, nodes, endpoints, latencies, state, config)
	if global.State["a"].DestinationZone != "" || !reflect.DeepEqual(global.HintZones, [][]string{nil, {"a", "b"}}) {
		t.Fatalf("availability fallback = %+v", global)
	}
}

func TestUnknownCPUIsAMissingObservation(t *testing.T) {
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	nodes := []NodeCPU{{Name: "a", Zone: "a", UsageMilliCPU: 100, CapacityMilliCPU: 1000}, {Name: "b", Zone: "b", CapacityMilliCPU: 1000, CPUUnknown: true}}
	endpoints := []Endpoint{{NodeName: "a", Zone: "a", Healthy: true}, {NodeName: "b", Zone: "b", Healthy: true}}
	latencies := []NodeLatency{{SourceNode: "a", DestinationNode: "b", EWMAMillis: 1}, {SourceNode: "b", DestinationNode: "a", EWMAMillis: 1}}
	config := LatencyConfig{CPUWeight: 100, DestinationCPUCapacityLimit: .85, DestinationCPURecoveryLimit: .75}
	previous := map[string]ZoneRoutingState{"b": {DestinationZone: "b", CapacityBlocked: true}}
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	// The unobserved zone is neither a remote candidate nor kept local, and an
	// earlier capacity block is retained rather than treated as recovered.
	want := map[string]ZoneRoutingState{"a": {DestinationZone: "a", ChangedAt: now}, "b": {ChangedAt: now, CapacityBlocked: true}}
	if !reflect.DeepEqual(plan.State, want) || plan.DecisionReasons["b"] != "source-cpu-unavailable" || plan.CompleteObservations {
		t.Fatalf("plan = %+v", plan)
	}
	if _, known := plan.ZoneUtilization["b"]; known {
		t.Fatal("unknown CPU reported as utilization")
	}
	if !reflect.DeepEqual(plan.HintZones, [][]string{{"a", "b"}, {"b"}}) {
		t.Fatalf("hints = %v", plan.HintZones)
	}
	// One unobserved node makes its whole zone unknown.
	nodes = append(nodes, NodeCPU{Name: "a2", Zone: "a", CapacityMilliCPU: 1000, CPUUnknown: true})
	if _, known := PlanLatencyAdaptive(now, nodes, endpoints, latencies, nil, config).ZoneUtilization["a"]; known {
		t.Fatal("partially observed zone reported utilization")
	}
}

// threeZones builds one node and one healthy endpoint per zone with the given CPU (of 1000m).
func threeZones(a, b, c int64) ([]NodeCPU, []Endpoint, []NodeLatency) {
	var nodes []NodeCPU
	var endpoints []Endpoint
	var latencies []NodeLatency
	for zone, usage := range map[string]int64{"a": a, "b": b, "c": c} {
		nodes = append(nodes, NodeCPU{Name: zone, Zone: zone, UsageMilliCPU: usage, CapacityMilliCPU: 1000})
		endpoints = append(endpoints, Endpoint{NodeName: zone, Zone: zone, Healthy: true})
		for _, peer := range []string{"a", "b", "c"} {
			if peer != zone {
				latencies = append(latencies, NodeLatency{SourceNode: zone, DestinationNode: peer, EWMAMillis: 5})
			}
		}
	}
	return nodes, endpoints, latencies
}

// The experiment defaults: RTT weight 1, CPU weight 25, penalty 5, margin 2, cooldown 30s.
func experimentConfig() LatencyConfig {
	return LatencyConfig{RTTWeight: 1, CPUWeight: 25, LocalityPenalty: 5, SwitchMargin: 2, Cooldown: 30 * time.Second, LocalReturnStabilization: 90 * time.Second}
}

func TestLocalExpansionLimitKeepsModeratelyLoadedZonesLocal(t *testing.T) {
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	// Balanced load that drifted: a is busier than b, but not under pressure.
	nodes, endpoints, latencies := threeZones(650, 150, 500)
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "a", ChangedAt: now.Add(-time.Hour)}}
	config := experimentConfig()
	if got := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config).State["a"].DestinationZone; got != "b" {
		t.Fatalf("without the gate a expands to the idle zone, got %q", got)
	}
	config.LocalExpansionLimit = 0.75
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	if plan.State["a"].DestinationZone != "a" || plan.DecisionReasons["a"] != "below-local-expansion-limit" {
		t.Fatalf("gate did not keep a local: %+v %v", plan.State["a"], plan.DecisionReasons["a"])
	}
	nodes[0].UsageMilliCPU, nodes[1].UsageMilliCPU, nodes[2].UsageMilliCPU = 0, 0, 0
	for i := range nodes {
		if nodes[i].Zone == "a" {
			nodes[i].UsageMilliCPU = 950
		} else {
			nodes[i].UsageMilliCPU = 150
		}
	}
	if got := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config).State["a"].DestinationZone; got == "a" {
		t.Fatal("gate kept an overloaded zone local")
	}
}

func TestAccountMovedLoadStopsRemoteFlipping(t *testing.T) {
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	// The 2026-09-29 trace at t=213: a sends half its traffic to b, which now
	// looks busy only because of that traffic.
	nodes, endpoints, latencies := threeZones(780, 730, 150)
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now.Add(-time.Minute)}}
	config := experimentConfig()
	if got := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config).State["a"].DestinationZone; got != "c" {
		t.Fatalf("without accounting a flips to c, got %q", got)
	}
	config.AccountMovedLoad = true
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	if plan.State["a"].DestinationZone != "b" {
		t.Fatalf("accounting did not keep b: %+v %v scores %v", plan.State["a"], plan.DecisionReasons["a"], plan.ZoneScores["a"])
	}
	// c with a's moved load (0.78 of 1000m) would be at 0.93: not eligible.
	if score := plan.ZoneScores["a"]["c"]; score < 25*0.93 {
		t.Fatalf("c scored without the moved load: %v", score)
	}
}

func TestAccountMovedLoadStopsPrematureReturn(t *testing.T) {
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	// The trace at t=281: demand is unchanged, a looks cheap only because half
	// of it is served by b.
	nodes, endpoints, latencies := threeZones(630, 630, 300)
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now.Add(-time.Minute)}}
	config := experimentConfig()
	if got := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config).DecisionReasons["a"]; got != "local-return-stabilizing" {
		t.Fatalf("without accounting a starts returning, reason %q", got)
	}
	config.AccountMovedLoad, config.LocalExpansionLimit = true, 0.75
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	if plan.State["a"].DestinationZone != "b" || !plan.State["a"].LocalReturnSince.IsZero() {
		t.Fatalf("a would take back 1.26 of its capacity: %+v %v", plan.State["a"], plan.DecisionReasons["a"])
	}
	// Once demand really drops, the projection (2 x 0.3 = 0.6) permits the return.
	for i := range nodes {
		if nodes[i].Zone != "c" {
			nodes[i].UsageMilliCPU = 300
		}
	}
	if got := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config).DecisionReasons["a"]; got != "local-return-stabilizing" {
		t.Fatalf("a did not start returning after demand dropped, reason %q", got)
	}
}

func TestSpreadOnLocalLossUsesEveryHealthyZone(t *testing.T) {
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	nodes, endpoints, latencies := threeZones(100, 500, 500)
	for i := range endpoints {
		if endpoints[i].Zone == "a" {
			endpoints[i].Healthy = false
		}
	}
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "a", ChangedAt: now.Add(-time.Hour)}}
	config := experimentConfig()
	single := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	if single.State["a"].DestinationZone == "" {
		t.Fatal("without spreading a picks one remote zone")
	}
	config.SpreadOnLocalLoss, config.LocalExpansionLimit = true, 0.75
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	if plan.State["a"].DestinationZone != "" || plan.DecisionReasons["a"] != "no-local-endpoints-spread" {
		t.Fatalf("a did not spread: %+v %v", plan.State["a"], plan.DecisionReasons["a"])
	}
	for i, endpoint := range endpoints {
		hinted := false
		for _, zone := range plan.HintZones[i] {
			hinted = hinted || zone == "a"
		}
		if endpoint.Healthy != hinted {
			t.Fatalf("endpoint %+v hints %v", endpoint, plan.HintZones[i])
		}
	}
	// Restored and below the limit: straight back to local.
	endpoints[0].Healthy, endpoints[1].Healthy, endpoints[2].Healthy = true, true, true
	if got := PlanLatencyAdaptive(now, nodes, endpoints, latencies, plan.State, config).State["a"].DestinationZone; got != "a" {
		t.Fatalf("a did not return after restore, got %q", got)
	}
}

func TestLeavingFallbackAccountsForSpreadLoad(t *testing.T) {
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	// Demand of one zone's full capacity in a: expanded to b it runs at 0.5.
	nodes, endpoints, latencies := threeZones(500, 500, 150)
	config := experimentConfig()
	config.LocalExpansionLimit, config.AccountMovedLoad = 0.75, true
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now.Add(-time.Minute)}}

	// One evaluation without the a-to-b latency widens a to global fallback.
	var incomplete []NodeLatency
	for _, latency := range latencies {
		if latency.SourceNode != "a" || latency.DestinationNode != "b" {
			incomplete = append(incomplete, latency)
		}
	}
	widened := PlanLatencyAdaptive(now, nodes, endpoints, incomplete, previous, config)
	if widened.State["a"].DestinationZone != "" || widened.DecisionReasons["a"] != "current-score-unavailable" {
		t.Fatalf("a did not widen: %+v %v", widened.State["a"], widened.DecisionReasons["a"])
	}

	// The next evaluation must not return a to local: its CPU is low only
	// because its traffic is spread. Without accounting it does (the defect).
	later := now.Add(5 * time.Second)
	config.AccountMovedLoad = false
	if got := PlanLatencyAdaptive(later, nodes, endpoints, latencies, widened.State, config).DecisionReasons["a"]; got != "below-local-expansion-limit" {
		t.Fatalf("without accounting a returns to local, reason %q", got)
	}
	config.AccountMovedLoad = true
	plan := PlanLatencyAdaptive(later, nodes, endpoints, latencies, widened.State, config)
	// Spread over three endpoints, a's 0.5 projects to 1.5 locally. As the only
	// remote zone, b or c would gain 1.5 x (1/2 - 1/3) = 0.25; c is cheaper.
	if plan.State["a"].DestinationZone != "c" {
		t.Fatalf("a = %+v %v scores %v, want expansion to c", plan.State["a"], plan.DecisionReasons["a"], plan.ZoneScores["a"])
	}
	for zone, want := range map[string]float64{"a": 25 * 1.5, "b": 5 + 25*0.75 + 5, "c": 5 + 25*0.40 + 5} {
		if got := plan.ZoneScores["a"][zone]; got < want-1e-9 || got > want+1e-9 {
			t.Fatalf("score for %s = %v, want %v", zone, got, want)
		}
	}

	// No remote zone can take the extra share: stay in fallback, unchanged.
	busy, _, _ := threeZones(500, 700, 700)
	held := PlanLatencyAdaptive(later, busy, endpoints, latencies, widened.State, config)
	if !reflect.DeepEqual(held.State["a"], widened.State["a"]) {
		t.Fatalf("a = %+v %v, want the fallback retained", held.State["a"], held.DecisionReasons["a"])
	}

	// Once the projection (3 x 0.2 = 0.6) fits below the limit, a returns.
	idle, _, _ := threeZones(200, 700, 700)
	returned := PlanLatencyAdaptive(later, idle, endpoints, latencies, widened.State, config)
	if returned.State["a"].DestinationZone != "a" || returned.DecisionReasons["a"] != "below-local-expansion-limit" {
		t.Fatalf("a = %+v %v, want local", returned.State["a"], returned.DecisionReasons["a"])
	}
}

// zoneTriple is one node and one endpoint per zone with equal RTTs.
func zoneTriple(cpu map[string]float64) ([]NodeCPU, []Endpoint, []NodeLatency) {
	var nodes []NodeCPU
	var endpoints []Endpoint
	var latencies []NodeLatency
	for _, zone := range []string{"zone-a", "zone-b", "zone-c"} {
		node := "node-" + zone[len(zone)-1:]
		nodes = append(nodes, NodeCPU{Name: node, Zone: zone, UsageMilliCPU: int64(cpu[zone] * 1000), CapacityMilliCPU: 1000})
		endpoints = append(endpoints, Endpoint{NodeName: node, Zone: zone, Healthy: true})
		for _, other := range []string{"a", "b", "c"} {
			if other != zone[len(zone)-1:] {
				latencies = append(latencies, NodeLatency{SourceNode: node, DestinationNode: "node-" + other, EWMAMillis: 2})
			}
		}
	}
	return nodes, endpoints, latencies
}

func attributionConfig() LatencyConfig {
	return LatencyConfig{RTTWeight: 1, CPUWeight: 25, LocalityPenalty: 5, SwitchMargin: 2, Cooldown: 30 * time.Second,
		DestinationCPUCapacityLimit: 0.85, DestinationCPURecoveryLimit: 0.75, LocalReturnStabilization: 90 * time.Second,
		LocalExpansionLimit: 0.75, AccountMovedLoad: true, SpreadOnLocalLoss: true}
}

// Replays the cascade of r2-transition-adaptive-bounded at full
// scale. Each zone's CPU follows the plan: its own demand where it routes
// locally, half of it (one endpoint per zone) with one remote zone, a third
// in fallback, capped at the zone's capacity. In the campaign the zone
// serving the busy zone's overflow crossed its own expansion limit and
// expanded too, and at 50 % load everywhere no zone returned to local.
func TestOverflowReceiverDoesNotExpand(t *testing.T) {
	t.Parallel()

	zones := []string{"zone-a", "zone-b", "zone-c"}
	served := func(demand map[string]float64, state map[string]ZoneRoutingState) map[string]float64 {
		cpu := make(map[string]float64)
		for _, source := range zones {
			switch d := state[source].DestinationZone; {
			case d == "" && state != nil && len(state) > 0:
				for _, zone := range zones {
					cpu[zone] += demand[source] / 3
				}
			case d == "" || d == source:
				cpu[source] += demand[source]
			default:
				cpu[source] += demand[source] / 2
				cpu[d] += demand[source] / 2
			}
		}
		for zone := range cpu {
			cpu[zone] = math.Min(cpu[zone], 1)
		}
		return cpu
	}
	start := time.Date(2026, time.November, 15, 12, 0, 0, 0, time.UTC)
	config := attributionConfig()
	var state map[string]ZoneRoutingState
	run := func(from, to time.Duration, demand map[string]float64, check func(time.Duration, LatencyPlan)) LatencyPlan {
		var result LatencyPlan
		for at := from; at <= to; at += 5 * time.Second {
			nodes, endpoints, latencies := zoneTriple(served(demand, state))
			result = PlanLatencyAdaptive(start.Add(at), nodes, endpoints, latencies, state, config)
			state = result.State
			check(at, result)
		}
		return result
	}

	run(0, 60*time.Second, map[string]float64{"zone-a": 0.5, "zone-b": 0.5, "zone-c": 0.5}, func(time.Duration, LatencyPlan) {})
	busy := map[string]float64{"zone-a": 0.15, "zone-b": 1.2, "zone-c": 0.15}
	expandedOnce := false
	run(65*time.Second, 300*time.Second, busy, func(at time.Duration, result LatencyPlan) {
		for _, zone := range []string{"zone-a", "zone-c"} {
			if got := result.State[zone].DestinationZone; got != zone {
				t.Fatalf("at %s %s (own load 15 %%) = %q (%s), want local", at, zone, got, result.DecisionReasons[zone])
			}
		}
		expandedOnce = expandedOnce || result.State["zone-b"].DestinationZone != "zone-b"
	})
	if !expandedOnce {
		t.Fatal("busy zone-b never expanded")
	}
	result := run(305*time.Second, 450*time.Second, map[string]float64{"zone-a": 0.5, "zone-b": 0.5, "zone-c": 0.5}, func(time.Duration, LatencyPlan) {})
	for _, zone := range zones {
		if got := result.State[zone].DestinationZone; got != zone {
			t.Fatalf("after the return window %s = %q (%s), want local", zone, got, result.DecisionReasons[zone])
		}
	}
}

// Two zones overloaded at once must not both move to the one idle zone:
// the first move is planned before the idle zone's CPU can show it.
func TestFirstExpansionCountsOtherZonesMoves(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.November, 15, 12, 0, 0, 0, time.UTC)
	nodes, endpoints, latencies := zoneTriple(map[string]float64{"zone-a": 1.0, "zone-b": 0.9, "zone-c": 0.15})
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, nil, attributionConfig())

	// zone-a moves half of its load to zone-c (0.15 + 0.5); zone-b's half
	// (0.45) would put zone-c over the 0.85 limit, and zone-a sends overflow
	// itself, so zone-b has no destination and stays local.
	want := map[string]string{"zone-a": "zone-c", "zone-b": "zone-b", "zone-c": "zone-c"}
	for zone, destination := range want {
		if got := plan.State[zone].DestinationZone; got != destination {
			t.Fatalf("%s = %q (%s), want %q", zone, got, plan.DecisionReasons[zone], destination)
		}
	}
}

// An expanded zone returns by its projected load, as a local zone expands by
// its own load: the idle remote zone scoring better does not hold it.
func TestReturnDoesNotNeedTheBestScore(t *testing.T) {
	now := time.Date(2026, time.November, 17, 12, 0, 0, 0, time.UTC)
	// a projects 2 x 0.3 = 0.6, below the 0.75 limit; b scores 2.5 + 5 + 5.
	nodes, endpoints, latencies := threeZones(300, 100, 100)
	previous := map[string]ZoneRoutingState{"a": {DestinationZone: "b", ChangedAt: now.Add(-time.Hour)}}
	config := experimentConfig()
	config.AccountMovedLoad, config.LocalExpansionLimit = true, 0.75
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, config)
	if plan.DecisionReasons["a"] != "local-return-stabilizing" || plan.ZoneScores["a"]["b"] >= plan.ZoneScores["a"]["a"] {
		t.Fatalf("a did not start returning past a better remote score: %+v %v scores %v", plan.State["a"], plan.DecisionReasons["a"], plan.ZoneScores["a"])
	}
	plan = PlanLatencyAdaptive(now.Add(90*time.Second), nodes, endpoints, latencies, plan.State, config)
	if plan.State["a"].DestinationZone != "a" {
		t.Fatalf("a did not return after the window: %+v %v", plan.State["a"], plan.DecisionReasons["a"])
	}
}

// Closed loop at full scale where kube-proxy moves 15 % of an expanded zone's
// traffic instead of the endpoint share of 50 %, as with reused connections in
// the second campaign's smoke runs. Projecting with the endpoint share doubles
// the zone's CPU and keeps it expanded at half load; the share measured from
// its CPU drop lets it return, while the hot zone stays expanded.
func TestReturnUsesMeasuredRemoteShare(t *testing.T) {
	t.Parallel()

	const realised = 0.15
	zones := []string{"zone-a", "zone-b", "zone-c"}
	start := time.Date(2026, time.November, 17, 12, 0, 0, 0, time.UTC)
	config := attributionConfig()
	config.OverflowSettle = 10 * time.Second
	simulate := func(measurable bool) map[string]ZoneRoutingState {
		var state map[string]ZoneRoutingState
		run := func(from, to time.Duration, demand map[string]float64, check func(time.Duration, LatencyPlan)) {
			for at := from; at <= to; at += 5 * time.Second {
				cpu := make(map[string]float64)
				for _, source := range zones {
					if d := state[source].DestinationZone; d != "" && d != source {
						cpu[source] += demand[source] * (1 - realised)
						cpu[d] += demand[source] * realised
					} else {
						cpu[source] += demand[source]
					}
				}
				for zone := range cpu {
					cpu[zone] = math.Min(cpu[zone], 1)
				}
				nodes, endpoints, latencies := zoneTriple(cpu)
				if measurable {
					for i := range nodes {
						nodes[i].SampleStart = start.Add(at - 20*time.Second)
					}
				}
				result := PlanLatencyAdaptive(start.Add(at), nodes, endpoints, latencies, state, config)
				state = result.State
				check(at, result)
			}
		}
		// zone-a is saturated before and after it expands, so only its
		// destination's rise shows the move; without it zone-a would also
		// flip between the two idle zones.
		first := ""
		run(0, 300*time.Second, map[string]float64{"zone-a": 1.2, "zone-b": 0.15, "zone-c": 0.15}, func(at time.Duration, result LatencyPlan) {
			destination := result.State["zone-a"].DestinationZone
			if first != "" && destination != first {
				t.Fatalf("measurable=%v: at %s hot zone-a moved from %s to %q (%s)", measurable, at, first, destination, result.DecisionReasons["zone-a"])
			}
			if destination != "zone-a" {
				first = destination
			}
		})
		if first == "" {
			t.Fatalf("measurable=%v: hot zone-a never expanded", measurable)
		}
		run(305*time.Second, 450*time.Second, map[string]float64{"zone-a": 0.5, "zone-b": 0.5, "zone-c": 0.5}, func(time.Duration, LatencyPlan) {})
		return state
	}

	if got := simulate(false)["zone-a"].DestinationZone; got == "zone-a" {
		t.Fatal("with the endpoint share zone-a returned; the test no longer shows the overestimate")
	}
	state := simulate(true)
	for _, zone := range zones {
		if got := state[zone].DestinationZone; got != zone {
			t.Fatalf("after the return window %s = %q, want local", zone, got)
		}
	}
}

// r1-transition-adaptive-bounded at t=241 of a smoke run, at full
// scale: a measured a share of 0.29, so another zone would get an estimated
// 0.74 x 0.29 / 0.71 = 0.30 of a's capacity, while b shows 0.42 above its
// 0.16 before the move. Scored with the estimate, the idle c beats b by more
// than the margin, and a flipped between b and c every cooldown.
func TestRemoteSwitchCountsTheDestinationsRise(t *testing.T) {
	now := time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	nodes, endpoints, latencies := zoneTriple(map[string]float64{"zone-a": 0.74, "zone-b": 0.58, "zone-c": 0.16})
	previous := map[string]ZoneRoutingState{"zone-a": {DestinationZone: "zone-b", ChangedAt: now.Add(-time.Hour),
		ExpansionCPU: 0.95, ExpansionDestinationCPU: 0.16, RemoteShare: 0.29, RemoteShareMeasured: true}}
	plan := PlanLatencyAdaptive(now, nodes, endpoints, latencies, previous, attributionConfig())
	if got := plan.State["zone-a"].DestinationZone; got != "zone-b" {
		t.Fatalf("zone-a moved to %q (%s), scores %v", got, plan.DecisionReasons["zone-a"], plan.ZoneScores["zone-a"])
	}
	if state := plan.State["zone-a"]; state.ExpansionDestinationCPU != 0.16 || state.RemoteShare != 0.29 || !state.RemoteShareMeasured {
		t.Fatalf("expansion measurement not retained: %+v", state)
	}
}
