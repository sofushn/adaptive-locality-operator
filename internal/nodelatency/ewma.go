package nodelatency

import (
	"errors"
	"math"
	"sync"
	"time"
)

type ewmaState struct {
	value      float64
	observedAt time.Time
}

// EWMASmoother maintains an independent time-based EWMA for every destination
// observed by one source probe.
type EWMASmoother struct {
	mu       sync.Mutex
	halfLife time.Duration
	byNode   map[string]ewmaState
}

// NewEWMASmoother creates a smoother with the requested decay half-life.
func NewEWMASmoother(halfLife time.Duration) (*EWMASmoother, error) {
	if halfLife <= 0 {
		return nil, errors.New("EWMA half-life must be positive")
	}
	return &EWMASmoother{
		halfLife: halfLife,
		byNode:   make(map[string]ewmaState),
	}, nil
}

// Apply adds EWMA values to a snapshot. Successful RTTs update the average;
// failures retain the destination's last average and remain marked unreachable.
func (s *EWMASmoother) Apply(snapshot Snapshot) Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := snapshot
	result.Measurements = append([]Measurement(nil), snapshot.Measurements...)
	present := make(map[string]struct{}, len(result.Measurements))
	for i := range result.Measurements {
		measurement := &result.Measurements[i]
		present[measurement.NodeName] = struct{}{}
		state, initialized := s.byNode[measurement.NodeName]
		if measurement.Reachable {
			if !initialized {
				state.value = measurement.RTTMillis
			} else {
				elapsed := snapshot.ObservedAt.Sub(state.observedAt)
				alpha := 1 - math.Exp(-math.Ln2*elapsed.Seconds()/s.halfLife.Seconds())
				if alpha > 0 {
					state.value = alpha*measurement.RTTMillis + (1-alpha)*state.value
				}
			}
			state.observedAt = snapshot.ObservedAt
			s.byNode[measurement.NodeName] = state
		}
		if initialized || measurement.Reachable {
			measurement.EWMAMillis = state.value
		}
	}
	for nodeName := range s.byNode {
		if _, exists := present[nodeName]; !exists {
			delete(s.byNode, nodeName)
		}
	}
	result.BestNodeByEWMA = ""
	bestEWMA := math.MaxFloat64
	for _, measurement := range result.Measurements {
		if measurement.Reachable && (measurement.EWMAMillis < bestEWMA ||
			(measurement.EWMAMillis == bestEWMA && measurement.NodeName < result.BestNodeByEWMA)) {
			bestEWMA = measurement.EWMAMillis
			result.BestNodeByEWMA = measurement.NodeName
		}
	}
	return result
}
