package policy

// RegionsByZone returns known region membership. Missing or conflicting labels
// make a zone's region unknown instead of inventing a shared locality.
func RegionsByZone(nodes []NodeCPU) map[string]string {
	regions := make(map[string]string)
	for _, node := range nodes {
		if node.Zone == "" {
			continue
		}
		previous, exists := regions[node.Zone]
		if !exists {
			regions[node.Zone] = node.Region
		} else if previous != node.Region {
			regions[node.Zone] = ""
		}
	}
	return regions
}

func sameRegion(source, destination string, regions map[string]string) bool {
	return source == destination || regions[source] != "" && regions[source] == regions[destination]
}

func restrictDecisionToRegion(source string, decision ZoneRoutingState, regions map[string]string) ZoneRoutingState {
	if decision.DestinationZone == "" || !sameRegion(source, decision.DestinationZone, regions) {
		decision.DestinationZone, decision.FallbackRegion = "", regions[source]
		if decision.FallbackRegion == "" {
			decision.DestinationZone = source
		}
	}
	return decision
}

// LimitHintsToRegions restricts even an older or externally supplied hint plan
// to known regional membership. Unknown regions permit only same-zone hints.
func LimitHintsToRegions(endpoints []Endpoint, hints [][]string, regions map[string]string) [][]string {
	result := make([][]string, len(endpoints))
	for i, endpoint := range endpoints {
		for _, source := range hints[i] {
			if sameRegion(source, endpoint.Zone, regions) {
				result[i] = append(result[i], source)
			}
		}
	}
	return result
}

// Prefer regional availability fallback only when some healthy destination in
// the region has observed CPU headroom. Otherwise retain global availability.
func fallbackRegion(source string, regions map[string]string, utilization map[string]float64, endpoints []Endpoint, limit float64) string {
	region := regions[source]
	if region != "" {
		for _, endpoint := range endpoints {
			usage, known := utilization[endpoint.Zone]
			if endpoint.Healthy && regions[endpoint.Zone] == region && known && usage < limit {
				return region
			}
		}
	}
	return ""
}
