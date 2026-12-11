// Package nodelatency measures round-trip latency between nodes without
// depending on Kubernetes API types.
package nodelatency

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// Peer identifies the probe endpoint running on a destination node.
type Peer struct {
	NodeName string
	Address  string
}

// PeerLister returns the currently available node probe endpoints.
type PeerLister interface {
	ListPeers(context.Context) ([]Peer, error)
}

// Prober measures one round trip to a peer.
type Prober interface {
	Probe(context.Context, Peer) (time.Duration, error)
}

// Measurement is one source-to-destination latency observation.
type Measurement struct {
	NodeName   string  `json:"nodeName"`
	RTTMillis  float64 `json:"rttMillis,omitempty"`
	EWMAMillis float64 `json:"ewmaMillis,omitempty"`
	Reachable  bool    `json:"reachable"`
	Error      string  `json:"error,omitempty"`
}

// Snapshot contains a complete observation made by one source node.
type Snapshot struct {
	SourceNode     string        `json:"sourceNode"`
	ObservedAt     time.Time     `json:"observedAt"`
	BestNodeByRTT  string        `json:"bestNodeByRTT,omitempty"`
	BestNodeByEWMA string        `json:"bestNodeByEWMA,omitempty"`
	Measurements   []Measurement `json:"measurements"`
}

// Collector obtains one deterministic latency snapshot.
type Collector struct {
	SourceNode string
	Peers      PeerLister
	Prober     Prober
	Now        func() time.Time
}

// Collect probes every discovered node except the source and selects the
// reachable node with the lowest RTT. Node name breaks equal-RTT ties.
func (c Collector) Collect(ctx context.Context) (Snapshot, error) {
	if c.SourceNode == "" {
		return Snapshot{}, errors.New("source node is required")
	}
	if c.Peers == nil || c.Prober == nil {
		return Snapshot{}, errors.New("peer lister and prober are required")
	}

	peers, err := c.Peers.ListPeers(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].NodeName < peers[j].NodeName })
	destinations := peers[:0]
	for _, peer := range peers {
		if peer.NodeName != c.SourceNode {
			destinations = append(destinations, peer)
		}
	}
	peers = destinations

	now := time.Now
	if c.Now != nil {
		now = c.Now
	}
	snapshot := Snapshot{
		SourceNode: c.SourceNode,
		ObservedAt: now().UTC(),
	}
	snapshot.Measurements = make([]Measurement, len(peers))
	roundTrips := make([]time.Duration, len(peers))
	var probes sync.WaitGroup
	for i, peer := range peers {
		probes.Add(1)
		go func() {
			defer probes.Done()
			measurement := Measurement{NodeName: peer.NodeName}
			rtt, probeErr := c.Prober.Probe(ctx, peer)
			if probeErr != nil {
				measurement.Error = probeErr.Error()
			} else {
				measurement.Reachable = true
				measurement.RTTMillis = float64(rtt) / float64(time.Millisecond)
				roundTrips[i] = rtt
			}
			snapshot.Measurements[i] = measurement
		}()
	}
	probes.Wait()

	bestRTT := time.Duration(1<<63 - 1)
	for i, measurement := range snapshot.Measurements {
		if measurement.Reachable && roundTrips[i] < bestRTT {
			bestRTT = roundTrips[i]
			snapshot.BestNodeByRTT = measurement.NodeName
		}
	}
	return snapshot, nil
}

// Store safely shares the most recent snapshot with HTTP handlers.
type Store struct {
	mu       sync.RWMutex
	snapshot Snapshot
	ready    bool
}

// Set replaces the current snapshot.
func (s *Store) Set(snapshot Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot = snapshot
	s.ready = true
}

// Get returns the current snapshot and whether an observation is available.
func (s *Store) Get() (Snapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot, s.ready
}
