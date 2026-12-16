package controller

import (
	"sync"

	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	"k8s.io/apimachinery/pkg/types"
)

// RoutingStateStore shares retained latency-routing decisions between
// reconciliation and admission enforcement in one operator process.
type RoutingStateStore struct {
	mu        sync.RWMutex
	byService map[types.NamespacedName]map[string]policy.ZoneRoutingState
}

// NewRoutingStateStore creates an empty routing decision store.
func NewRoutingStateStore() *RoutingStateStore {
	return &RoutingStateStore{byService: make(map[types.NamespacedName]map[string]policy.ZoneRoutingState)}
}

func (s *RoutingStateStore) Get(service types.NamespacedName) map[string]policy.ZoneRoutingState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return copyRoutingState(s.byService[service])
}

func (s *RoutingStateStore) Set(service types.NamespacedName, state map[string]policy.ZoneRoutingState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byService[service] = copyRoutingState(state)
}

func copyRoutingState(state map[string]policy.ZoneRoutingState) map[string]policy.ZoneRoutingState {
	result := make(map[string]policy.ZoneRoutingState, len(state))
	for zone, decision := range state {
		result[zone] = decision
	}
	return result
}
