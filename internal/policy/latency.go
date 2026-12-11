package policy

import (
	"math"
	"sort"
	"time"
)

// NodeLatency is one directed, smoothed node-to-node RTT observation.
type NodeLatency struct {
	SourceNode      string
	DestinationNode string
	EWMAMillis      float64
}

// LatencyConfig controls the initial latency-aware routing score and switching.
type LatencyConfig struct {
	// DestinationCPUCapacityLimit excludes remote zones at or above this ratio.
	// Zero uses the experimental default of 0.85.
	DestinationCPUCapacityLimit float64
	// DestinationCPURecoveryLimit keeps a blocked remote zone excluded until
	// its CPU falls below this ratio. Zero disables capacity hysteresis.
	DestinationCPURecoveryLimit float64
	// LocalReturnStabilization delays ordinary Expanded-to-Local contraction
	// until local has remained preferred this long. Zero disables the delay.
	// With LocalExpansionLimit and AccountMovedLoad, local is preferred while
	// the zone's projected local load is below the expansion limit, whatever
	// the scores.
	LocalReturnStabilization time.Duration
	// LocalExpansionLimit keeps a zone that is not expanded local while its
	// own CPU is below this ratio. Zero disables the gate.
	LocalExpansionLimit float64
	// AccountMovedLoad scores candidates as if the traffic already sent to
	// the current remote zone were placed on them: local at its projected
	// load if it took the traffic back, other remote zones with it added.
	// A zone leaving availability fallback is scored the same way.
	// A first expansion must fit: the destination's CPU plus the share it
	// would move, plus what other zones move there in this evaluation, stays
	// below the destination limit; and a zone either sends overflow or
	// receives it, never both.
	AccountMovedLoad bool
	// SpreadOnLocalLoss gives a source zone without healthy local endpoints
	// every healthy endpoint (availability fallback) instead of one remote zone.
	SpreadOnLocalLoss bool
	// OverflowSettle is how long after its last evaluation as a receiver a
	// zone may still be serving overflow (hint propagation plus the end of
	// connections to it). A former receiver keeps the receiver rule until its
	// CPU sample starts after that.
	OverflowSettle  time.Duration
	RTTWeight       float64
	CPUWeight       float64
	LocalityPenalty float64
	SwitchMargin    float64
	Cooldown        time.Duration
	RegionOnly      bool // Unknown regions permit only same-zone eligibility.
}

// ZoneRoutingState is the retained decision for one source zone.
type ZoneRoutingState struct {
	DestinationZone string
	FallbackRegion  string // Bounds fallback when DestinationZone is empty; empty means global.
	ChangedAt       time.Time
	// CapacityBlocked describes this zone as a remote destination for all sources.
	CapacityBlocked bool
	// LocalReturnSince starts a pending local-return window; zero when none is pending.
	LocalReturnSince time.Time
	// ReceivedOverflowAt is the last evaluation at which another zone sent
	// overflow to this zone; zero when it has not.
	ReceivedOverflowAt time.Time
	// ExpansionCPU is the zone's CPU when it expanded from local; zero when
	// it is not expanded or expanded from availability fallback.
	// ExpansionDestinationCPU is the CPU of its destination before the move
	// to it.
	ExpansionCPU            float64
	ExpansionDestinationCPU float64
	// RemoteShare is the measured fraction of the zone's traffic that its
	// expansion moved, valid when RemoteShareMeasured.
	RemoteShare         float64
	RemoteShareMeasured bool
}

// LatencyPlan contains hint eligibility and the next retained routing state.
type LatencyPlan struct {
	HintZones            [][]string
	ZoneUtilization      map[string]float64
	ZoneScores           map[string]map[string]float64
	ZoneRTTs             map[string]map[string]float64
	CompleteObservations bool
	State                map[string]ZoneRoutingState
	DecisionReasons      map[string]string
}

// PlanLatencyAdaptive selects one destination zone for every source zone.
func PlanLatencyAdaptive(now time.Time, nodes []NodeCPU, endpoints []Endpoint, latencies []NodeLatency, previous map[string]ZoneRoutingState, config LatencyConfig) LatencyPlan {
	capacityLimit := config.DestinationCPUCapacityLimit
	if capacityLimit == 0 {
		capacityLimit = 0.85
	}
	utilization, capacity, sourceNodes, sampleStart := nodeTopology(nodes)
	regions := RegionsByZone(nodes)
	destinationNodes := healthyDestinationNodes(endpoints)
	healthy := make(map[string]int)
	for _, endpoint := range endpoints {
		if endpoint.Healthy && endpoint.Zone != "" {
			healthy[endpoint.Zone]++
		}
	}
	recoveryLimit := config.DestinationCPURecoveryLimit
	if recoveryLimit == 0 {
		recoveryLimit = capacityLimit
	}
	// Unknown CPU retains an earlier block instead of treating the zone as recovered.
	blocked := make(map[string]bool, len(sourceNodes))
	for zone := range sourceNodes {
		cpu, known := utilization[zone]
		blocked[zone] = known && cpu >= capacityLimit || previous[zone].CapacityBlocked && (!known || cpu >= recoveryLimit)
	}
	latencyByPair := make(map[string]float64, len(latencies))
	for _, latency := range latencies {
		if latency.SourceNode != "" && latency.DestinationNode != "" && latency.EWMAMillis >= 0 {
			latencyByPair[latency.SourceNode+"\x00"+latency.DestinationNode] = latency.EWMAMillis
		}
	}

	plan := LatencyPlan{
		ZoneUtilization:      utilization,
		ZoneScores:           make(map[string]map[string]float64, len(sourceNodes)),
		ZoneRTTs:             make(map[string]map[string]float64, len(sourceNodes)),
		CompleteObservations: len(sourceNodes) > 0 && len(destinationNodes) > 0,
		State:                make(map[string]ZoneRoutingState, len(sourceNodes)),
		DecisionReasons:      make(map[string]string, len(sourceNodes)),
	}
	sourceZones := sortedKeys(sourceNodes)
	// Zones are planned in order. current is a zone's decision from this
	// evaluation once it is planned, else its retained one; pending is the
	// load (cores) zones planned earlier in this evaluation newly move to
	// each destination, which its CPU cannot show yet.
	current := func(zone string) (ZoneRoutingState, bool) {
		if state, planned := plan.State[zone]; planned {
			return state, true
		}
		state, decided := previous[zone]
		return state, decided
	}
	// A zone sends overflow while it is Expanded or in availability fallback;
	// fallback spreads it over every zone in its scope.
	sendsTo := func(zone, destination string) bool {
		state, decided := current(zone)
		if !decided || zone == destination || state.DestinationZone == zone {
			return false
		}
		return state.DestinationZone == destination ||
			state.DestinationZone == "" && (state.FallbackRegion == "" || regions[destination] == state.FallbackRegion)
	}
	sends := func(zone string) bool {
		state, decided := current(zone)
		return decided && state.DestinationZone != zone
	}
	pending := make(map[string]float64)
	for _, sourceZone := range sourceZones {
		scores := make(map[string]float64)
		eligibleScores := make(map[string]float64)
		preferred := make(map[string]bool)
		overloaded := make(map[string]bool)
		sourceUtilization, sourceKnown := utilization[sourceZone]
		complete := sourceKnown
		plan.ZoneRTTs[sourceZone] = make(map[string]float64)
		retained := previous[sourceZone]
		if config.RegionOnly && retained.DestinationZone != "" && !sameRegion(sourceZone, retained.DestinationZone, regions) {
			retained = ZoneRoutingState{}
		}
		expanded := retained.DestinationZone != "" && retained.DestinationZone != sourceZone
		// kube-proxy splits a source zone's connections evenly across its
		// eligible endpoints, so the remote share follows from endpoint counts.
		// Treating all local load as this zone's own traffic overestimates
		// what would return, which errs towards staying expanded.
		//
		// A zone in availability fallback is in the same position: its
		// traffic is spread over every endpoint the fallback exposes, so its own
		// CPU says little about the load it would carry on returning to local.
		inFallback := func(zone string) bool {
			return retained.FallbackRegion == "" || regions[zone] == retained.FallbackRegion
		}
		fallbackEndpoints := 0
		if _, decided := previous[sourceZone]; decided && retained.DestinationZone == "" {
			for zone, count := range healthy {
				if inFallback(zone) {
					fallbackEndpoints += count
				}
			}
		}
		// The share kube-proxy realises also depends on how clients reuse
		// connections: in the second campaign's smoke runs 6-42 % instead of
		// the endpoint share of 50 %, which kept zones expanded at half load.
		// A sender serves no other zone's traffic, so its CPU drop
		// measures the share it moved. A zone at or above the capacity limit
		// may be saturated, its CPU not showing its demand, so its move is
		// measured as its destination's rise instead (a receiver serves its
		// own demand and overflow). The share is measured once, from the first
		// CPU samples that start after the move settled, and is capped at the
		// endpoint share.
		expansionCPU, remoteShare, shareMeasured := retained.ExpansionCPU, retained.RemoteShare, retained.RemoteShareMeasured
		settled := func(zone string) bool {
			return !sampleStart[zone].IsZero() && !sampleStart[zone].Before(retained.ChangedAt.Add(config.OverflowSettle))
		}
		if config.AccountMovedLoad && expanded && !shareMeasured && expansionCPU > 0 && sourceKnown && settled(sourceZone) {
			destination := retained.DestinationZone
			destinationCPU, destinationKnown := utilization[destination]
			switch {
			case expansionCPU < capacityLimit:
				remoteShare, shareMeasured = math.Max(0, 1-sourceUtilization/expansionCPU), true
			case destinationKnown && settled(destination):
				moved := math.Max(0, destinationCPU-retained.ExpansionDestinationCPU) * capacity[destination]
				if total := sourceUtilization*capacity[sourceZone] + moved; total > 0 {
					remoteShare, shareMeasured = moved/total, true
				}
			}
		}
		movedCores, projectedLocal := 0.0, sourceUtilization
		if config.AccountMovedLoad && sourceKnown && healthy[sourceZone] > 0 {
			switch {
			case expanded && healthy[retained.DestinationZone] > 0:
				share := float64(healthy[retained.DestinationZone]) / float64(healthy[sourceZone]+healthy[retained.DestinationZone])
				if shareMeasured {
					share = math.Min(share, remoteShare)
				}
				projectedLocal = sourceUtilization / (1 - share)
			case fallbackEndpoints > healthy[sourceZone]:
				projectedLocal = sourceUtilization * float64(fallbackEndpoints) / float64(healthy[sourceZone])
			}
			movedCores = (projectedLocal - sourceUtilization) * capacity[sourceZone]
		}
		// Another remote zone would receive at least the overflow the current
		// destination shows above its CPU before the move. Scored with only
		// the estimate, an underestimated share makes the idle zone look
		// better than the destination by more than the switch margin, and the
		// zone flips between them every cooldown.
		switchedCores := movedCores
		if expanded && expansionCPU > 0 {
			if current, known := utilization[retained.DestinationZone]; known {
				switchedCores = math.Max(switchedCores, (current-retained.ExpansionDestinationCPU)*capacity[retained.DestinationZone])
			}
		}
		// Zone CPU cannot tell a zone's own demand from overflow it serves for
		// another zone. A zone that receives overflow therefore does not start
		// expanding: serving the overflow would push it over its own
		// expansion limit, and it would pass the overflow on, in a chain or a
		// cycle. The 0.85 capacity guard pushes the sender off
		// instead. With this rule a zone that sends overflow serves none, so
		// its CPU is its own demand.
		receives := false
		if config.AccountMovedLoad && (retained.DestinationZone == "" && !hasPrevious(previous, sourceZone) || retained.DestinationZone == sourceZone) {
			for _, other := range sourceZones {
				receives = receives || sendsTo(other, sourceZone) && healthy[sourceZone] > 0
			}
		}
		// Metrics Server averages CPU over a window, so after a sender moves
		// away the zone's CPU still shows its overflow: the zone stays a
		// receiver until its sample starts after the overflow ended.
		receivedAt := retained.ReceivedOverflowAt
		if receives {
			receivedAt = now
		}
		lingering := !receives && config.AccountMovedLoad && !receivedAt.IsZero() && !sampleStart[sourceZone].IsZero() &&
			sampleStart[sourceZone].Before(receivedAt.Add(config.OverflowSettle))
		if !receives && !lingering {
			receivedAt = time.Time{}
		}
		// A first expansion moves remote/(local+remote) of the zone's traffic,
		// as kube-proxy spreads connections over the eligible endpoints.
		firstMove := func(destination string) float64 {
			if !config.AccountMovedLoad || expanded || fallbackEndpoints > 0 || !sourceKnown || healthy[sourceZone] == 0 {
				return 0
			}
			local, remote := float64(healthy[sourceZone]), float64(healthy[destination])
			return sourceUtilization * capacity[sourceZone] * remote / (local + remote)
		}
		for _, destinationZone := range sortedKeys(destinationNodes) {
			if config.RegionOnly && !sameRegion(sourceZone, destinationZone, regions) {
				continue
			}
			destinationUtilization, known := utilization[destinationZone]
			if !known {
				complete = false
				continue
			}
			if destinationZone != sourceZone && blocked[destinationZone] {
				overloaded[destinationZone] = true
			}
			rtt, ok := meanZoneRTT(sourceNodes[sourceZone], destinationNodes[destinationZone], latencyByPair)
			if !ok {
				complete = false
			}
			if !ok && destinationZone == sourceZone {
				rtt, ok = 0, true
			}
			if !ok {
				continue
			}
			scored := destinationUtilization
			switch {
			case destinationZone == sourceZone:
				scored = projectedLocal
			case fallbackEndpoints > 0 && movedCores > 0:
				// As the only remote zone it would carry remote/(local+remote)
				// of the source's traffic instead of its share of the fallback.
				local, remote := float64(healthy[sourceZone]), float64(healthy[destinationZone])
				share := remote / (local + remote)
				if inFallback(destinationZone) {
					share -= remote / float64(fallbackEndpoints)
				}
				scored += projectedLocal * capacity[sourceZone] * share / capacity[destinationZone]
			case destinationZone != retained.DestinationZone && switchedCores > 0:
				scored += switchedCores / capacity[destinationZone]
			}
			score := config.RTTWeight*rtt + config.CPUWeight*scored
			if destinationZone != sourceZone {
				score += config.LocalityPenalty
			}
			scores[destinationZone] = score
			// Local is always a fallback, except that while expanded or in
			// availability fallback it may not take its traffic back when that
			// would put it over the expansion limit.
			// A measured share can be zero, so an expanded zone is tested even
			// when it projects no moved load.
			localUnfit := destinationZone == sourceZone && (movedCores > 0 || config.AccountMovedLoad && expanded) && config.LocalExpansionLimit > 0 && projectedLocal >= config.LocalExpansionLimit
			// The fit test also counts a first expansion's move and what zones
			// planned earlier in this evaluation move to the destination; the
			// score stays as before, so they change eligibility, not ranking.
			fit, moving := scored, switchedCores > 0
			if destinationZone != sourceZone && destinationZone != retained.DestinationZone {
				fit += (firstMove(destinationZone) + pending[destinationZone]) / capacity[destinationZone]
				moving = moving || firstMove(destinationZone) > 0
			}
			remoteUnfit := destinationZone != sourceZone && destinationZone != retained.DestinationZone && moving && fit >= capacityLimit
			// A zone that sends its own overflow away is not a new destination:
			// its CPU would mix in the received traffic.
			sender := config.AccountMovedLoad && destinationZone != sourceZone && destinationZone != retained.DestinationZone && sends(destinationZone)
			if !overloaded[destinationZone] && !localUnfit && !remoteUnfit && !sender {
				eligibleScores[destinationZone] = score
				preferred[destinationZone] = regions[sourceZone] != "" && regions[destinationZone] == regions[sourceZone] && destinationUtilization < capacityLimit
			}
			plan.ZoneRTTs[sourceZone][destinationZone] = rtt
		}
		plan.ZoneScores[sourceZone] = scores
		plan.CompleteObservations = plan.CompleteObservations && complete
		currentOverloaded := retained.DestinationZone != sourceZone && blocked[retained.DestinationZone]
		if currentOverloaded {
			// Capacity violations bypass switching delays and the missing-score fallback.
			retained = ZoneRoutingState{}
		}
		var decision ZoneRoutingState
		var reason string
		switch {
		case !sourceKnown:
			// Without the source zone's own CPU there is no basis for keeping
			// traffic local or choosing one remote zone; widen for availability.
			decision, reason = ZoneRoutingState{ChangedAt: now}, "source-cpu-unavailable"
		case config.SpreadOnLocalLoss && healthy[sourceZone] == 0:
			// Like native PreferSameZone fallback: one remote zone would have to
			// absorb the whole zone's demand.
			decision, reason = ZoneRoutingState{ChangedAt: now}, "no-local-endpoints-spread"
		case (receives || lingering) && !currentOverloaded && !expanded:
			decision, reason = ZoneRoutingState{DestinationZone: sourceZone, ChangedAt: now}, "receiving-overflow"
		case config.LocalExpansionLimit > 0 && !expanded && !currentOverloaded && projectedLocal < config.LocalExpansionLimit:
			// projectedLocal is the zone's own CPU unless it is leaving a fallback.
			decision, reason = ZoneRoutingState{DestinationZone: sourceZone, ChangedAt: now}, "below-local-expansion-limit"
		default:
			// An expanded zone returns on the terms on which a local zone
			// expands: by its projected load, not by the scores.
			returnByLoad := config.AccountMovedLoad && config.LocalExpansionLimit > 0 && expanded
			decision, reason = selectDestination(now, sourceZone, complete, eligibleScores, preferred, destinationNodes, retained, returnByLoad, config)
			if currentOverloaded {
				reason = "current-destination-overloaded"
			}
			if len(overloaded) > 0 && len(eligibleScores) == 0 {
				reason = "no-capacity-eligible-destination-global-fallback"
			} else if len(overloaded) > 0 && len(eligibleScores) == 1 && decision.DestinationZone == sourceZone {
				reason = "no-capacity-eligible-remote-local-fallback"
			}
		}
		if decision.DestinationZone == "" {
			decision.FallbackRegion = fallbackRegion(sourceZone, regions, utilization, endpoints, capacityLimit)
			if decision.FallbackRegion != "" {
				reason = "regional-availability-fallback"
			}
		}
		if config.RegionOnly {
			decision = restrictDecisionToRegion(sourceZone, decision, regions)
			if decision.FallbackRegion != "" {
				reason = "region-only-availability-fallback"
			} else if regions[sourceZone] == "" {
				reason = "unknown-region-local-only"
			}
		}
		if old, exists := previous[sourceZone]; exists && decision.DestinationZone == old.DestinationZone && decision.FallbackRegion == old.FallbackRegion {
			decision.ChangedAt = old.ChangedAt
		}
		// With equal thresholds there is no recovery latch to retain.
		decision.CapacityBlocked = recoveryLimit < capacityLimit && blocked[sourceZone]
		decision.ReceivedOverflowAt = receivedAt
		decision.ExpansionCPU, decision.ExpansionDestinationCPU, decision.RemoteShare, decision.RemoteShareMeasured = 0, 0, 0, false
		if d := decision.DestinationZone; config.AccountMovedLoad && d != "" && d != sourceZone {
			switch {
			case expanded:
				decision.ExpansionCPU, decision.ExpansionDestinationCPU = expansionCPU, retained.ExpansionDestinationCPU
				decision.RemoteShare, decision.RemoteShareMeasured = remoteShare, shareMeasured
			case fallbackEndpoints == 0 && sourceKnown:
				decision.ExpansionCPU = sourceUtilization
			}
			// A new destination's rise is measured from its CPU before the move.
			if decision.ExpansionCPU > 0 && d != retained.DestinationZone {
				decision.ExpansionDestinationCPU = utilization[d]
			}
		}
		if d := decision.DestinationZone; d != "" && d != sourceZone && d != retained.DestinationZone {
			if move := firstMove(d); move > 0 {
				pending[d] += move
			} else {
				pending[d] += switchedCores
			}
		}
		plan.State[sourceZone], plan.DecisionReasons[sourceZone] = decision, reason
	}
	plan.HintZones = HintZonesForState(endpoints, plan.State, regions, config.RegionOnly)
	return plan
}

func nodeTopology(nodes []NodeCPU) (map[string]float64, map[string]float64, map[string][]string, map[string]time.Time) {
	type totals struct{ usage, capacity int64 }
	byZone := make(map[string]totals)
	sourceNodes := make(map[string][]string)
	unknown := make(map[string]bool)
	// The zone's CPU is only as recent as its oldest node sample.
	sampleStart := make(map[string]time.Time)
	for _, node := range nodes {
		if node.Name == "" || node.Zone == "" || node.CapacityMilliCPU <= 0 {
			continue
		}
		sourceNodes[node.Zone] = append(sourceNodes[node.Zone], node.Name)
		if start, ok := sampleStart[node.Zone]; !ok || node.SampleStart.Before(start) {
			sampleStart[node.Zone] = node.SampleStart
		}
		// One unobserved node makes the zone aggregate unknown, not smaller.
		unknown[node.Zone] = unknown[node.Zone] || node.CPUUnknown
		total := byZone[node.Zone]
		total.usage += node.UsageMilliCPU
		total.capacity += node.CapacityMilliCPU
		byZone[node.Zone] = total
	}
	utilization := make(map[string]float64, len(byZone))
	capacity := make(map[string]float64, len(byZone))
	for zone, total := range byZone {
		sort.Strings(sourceNodes[zone])
		capacity[zone] = float64(total.capacity)
		if !unknown[zone] {
			utilization[zone] = float64(total.usage) / float64(total.capacity)
		}
	}
	return utilization, capacity, sourceNodes, sampleStart
}

func healthyDestinationNodes(endpoints []Endpoint) map[string][]string {
	sets := make(map[string]map[string]struct{})
	for _, endpoint := range endpoints {
		if !endpoint.Healthy || endpoint.Zone == "" || endpoint.NodeName == "" {
			continue
		}
		if sets[endpoint.Zone] == nil {
			sets[endpoint.Zone] = make(map[string]struct{})
		}
		sets[endpoint.Zone][endpoint.NodeName] = struct{}{}
	}
	result := make(map[string][]string, len(sets))
	for zone, nodes := range sets {
		result[zone] = sortedKeys(nodes)
	}
	return result
}

func meanZoneRTT(sources, destinations []string, latencyByPair map[string]float64) (float64, bool) {
	var total float64
	var count int
	for _, source := range sources {
		for _, destination := range destinations {
			if source == destination {
				count++
				continue
			}
			latency, exists := latencyByPair[source+"\x00"+destination]
			if !exists {
				return 0, false
			}
			total += latency
			count++
		}
	}
	return total / float64(count), count > 0
}

// With returnByLoad, an eligible local zone is the best destination; local is
// eligible only while its projected load is below the expansion limit.
func selectDestination(now time.Time, sourceZone string, complete bool, scores map[string]float64, preferred map[string]bool, available map[string][]string, previous ZoneRoutingState, returnByLoad bool, config LatencyConfig) (ZoneRoutingState, string) {
	// Any outcome other than continued local-return evidence clears the window.
	since := previous.LocalReturnSince
	previous.LocalReturnSince = time.Time{}
	bestZone := ""
	bestScore := math.MaxFloat64
	for _, zone := range sortedKeys(scores) {
		if bestZone == "" || (preferred[zone] && !preferred[bestZone]) || (preferred[zone] == preferred[bestZone] && scores[zone] < bestScore) {
			bestZone, bestScore = zone, scores[zone]
		}
	}
	if local, eligible := scores[sourceZone]; returnByLoad && eligible {
		bestZone, bestScore = sourceZone, local
	}
	if bestZone == "" {
		return ZoneRoutingState{ChangedAt: now}, "no-scored-destination"
	}
	currentScore, currentAvailable := scores[previous.DestinationZone]
	if previous.DestinationZone == "" {
		return ZoneRoutingState{DestinationZone: bestZone, ChangedAt: now}, "initial-selection"
	}
	if !currentAvailable {
		if len(available[previous.DestinationZone]) > 0 {
			return ZoneRoutingState{ChangedAt: now}, "current-score-unavailable"
		}
		return ZoneRoutingState{DestinationZone: bestZone, ChangedAt: now}, "current-destination-unavailable"
	}
	if bestZone == previous.DestinationZone {
		return previous, "best-unchanged"
	}
	returning := returnByLoad && bestZone == sourceZone
	if !returning && preferred[bestZone] == preferred[previous.DestinationZone] && bestScore+config.SwitchMargin >= currentScore {
		return previous, "hysteresis"
	}
	if bestZone == sourceZone && config.LocalReturnStabilization > 0 {
		if !complete {
			return previous, "local-return-observations-incomplete"
		}
		if since.IsZero() || now.Before(since) {
			since = now
		}
		previous.LocalReturnSince = since
		if now.Sub(since) < config.LocalReturnStabilization {
			return previous, "local-return-stabilizing"
		}
	}
	if now.Sub(previous.ChangedAt) < config.Cooldown {
		return previous, "cooldown"
	}
	if preferred[bestZone] && !preferred[previous.DestinationZone] {
		return ZoneRoutingState{DestinationZone: bestZone, ChangedAt: now}, "preferred-region"
	}
	return ZoneRoutingState{DestinationZone: bestZone, ChangedAt: now}, "score-improvement"
}

// HintZonesForState maps retained zone decisions onto the current endpoints.
func HintZonesForState(endpoints []Endpoint, state map[string]ZoneRoutingState, regions map[string]string, regionOnly bool) [][]string {
	hintSets := make([]map[string]struct{}, len(endpoints))
	for sourceZone, decision := range state {
		if regionOnly {
			decision = restrictDecisionToRegion(sourceZone, decision, regions)
		}
		for i, endpoint := range endpoints {
			if !endpoint.Healthy {
				continue
			}
			if decision.FallbackRegion != "" && regions[endpoint.Zone] != decision.FallbackRegion {
				continue
			}
			local := endpoint.Zone == sourceZone
			remote := decision.DestinationZone != sourceZone && endpoint.Zone == decision.DestinationZone
			if decision.DestinationZone == "" || local || remote {
				if hintSets[i] == nil {
					hintSets[i] = make(map[string]struct{})
				}
				hintSets[i][sourceZone] = struct{}{}
			}
		}
	}
	hints := make([][]string, len(endpoints))
	for i := range hints {
		if len(hintSets[i]) > 0 {
			hints[i] = sortedKeys(hintSets[i])
		}
	}
	return hints
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func hasPrevious(previous map[string]ZoneRoutingState, zone string) bool {
	_, ok := previous[zone]
	return ok
}
