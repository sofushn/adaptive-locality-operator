// Package policy contains Kubernetes-independent traffic eligibility policy.
package policy

import (
	"sort"
	"time"
)

// NodeCPU describes one node's CPU load and topology.
type NodeCPU struct {
	Name             string
	Zone             string
	Region           string
	UsageMilliCPU    int64
	CapacityMilliCPU int64
	CPUUnknown       bool // The CPU read failed; the node still defines zone topology.
	// SampleStart is when the CPU sample's averaging window began; zero if unknown.
	SampleStart time.Time
}

// Endpoint describes the policy inputs for one destination endpoint.
type Endpoint struct {
	NodeName string
	Zone     string
	Healthy  bool
}

// AdaptivePlan contains deterministic per-endpoint hint zones and zone load.
type AdaptivePlan struct {
	HintZones       [][]string
	ZoneUtilization map[string]float64
}

// PlanAdaptive expands overloaded sources, preferring regional capacity and
// honoring the Service's expansion scope.
func PlanAdaptive(nodes []NodeCPU, endpoints []Endpoint, expansionThreshold float64, regionOnly bool) AdaptivePlan {
	type totals struct {
		usage    int64
		capacity int64
	}
	byZone := make(map[string]totals)
	for _, node := range nodes {
		if node.Zone == "" || node.CapacityMilliCPU <= 0 || node.CPUUnknown {
			continue
		}
		total := byZone[node.Zone]
		total.usage += node.UsageMilliCPU
		total.capacity += node.CapacityMilliCPU
		byZone[node.Zone] = total
	}

	utilization := make(map[string]float64, len(byZone))
	overloaded := make([]string, 0, len(byZone))
	for zone, total := range byZone {
		utilization[zone] = float64(total.usage) / float64(total.capacity)
		if utilization[zone] >= expansionThreshold {
			overloaded = append(overloaded, zone)
		}
	}
	sort.Strings(overloaded)

	hints := make([][]string, len(endpoints))
	for i, endpoint := range endpoints {
		zones := make(map[string]struct{}, len(overloaded)+1)
		if endpoint.Zone != "" && utilization[endpoint.Zone] < expansionThreshold {
			zones[endpoint.Zone] = struct{}{}
		}
		for zone := range zones {
			hints[i] = append(hints[i], zone)
		}
	}
	regions := RegionsByZone(nodes)
	for _, sourceZone := range overloaded {
		region := fallbackRegion(sourceZone, regions, utilization, endpoints, expansionThreshold)
		for _, endpointIndex := range rankDestinations(sourceZone, nodes, endpoints) {
			if region != "" && regions[endpoints[endpointIndex].Zone] != region {
				continue
			}
			hints[endpointIndex] = append(hints[endpointIndex], sourceZone)
		}
	}
	for i := range hints {
		sort.Strings(hints[i])
	}
	if regionOnly {
		hints = LimitHintsToRegions(endpoints, hints, regions)
	}

	return AdaptivePlan{HintZones: hints, ZoneUtilization: utilization}
}

func rankDestinations(sourceZone string, nodes []NodeCPU, endpoints []Endpoint) []int {
	headroomByNode := make(map[string]int64, len(nodes))
	for _, node := range nodes {
		if !node.CPUUnknown {
			headroomByNode[node.Name] = node.CapacityMilliCPU - node.UsageMilliCPU
		}
	}

	ranked := make([]int, 0, len(endpoints))
	for i, endpoint := range endpoints {
		if endpoint.Healthy {
			ranked = append(ranked, i)
		}
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		left := endpoints[ranked[i]]
		right := endpoints[ranked[j]]
		leftLocal := left.Zone == sourceZone
		rightLocal := right.Zone == sourceZone
		if leftLocal != rightLocal {
			return leftLocal
		}
		leftHeadroom, leftKnown := headroomByNode[left.NodeName]
		rightHeadroom, rightKnown := headroomByNode[right.NodeName]
		if leftKnown != rightKnown {
			return leftKnown
		}
		if leftHeadroom != rightHeadroom {
			return leftHeadroom > rightHeadroom
		}
		if left.NodeName != right.NodeName {
			return left.NodeName < right.NodeName
		}
		return ranked[i] < ranked[j]
	})
	return ranked
}
