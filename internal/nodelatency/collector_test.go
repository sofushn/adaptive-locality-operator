package nodelatency

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type staticPeers []Peer

func (p staticPeers) ListPeers(context.Context) ([]Peer, error) { return p, nil }

type staticProber map[string]struct {
	rtt time.Duration
	err error
}

func (p staticProber) Probe(_ context.Context, peer Peer) (time.Duration, error) {
	result := p[peer.NodeName]
	return result.rtt, result.err
}

func TestCollectorBuildsSortedSnapshotAndChoosesBestReachableNode(t *testing.T) {
	t.Parallel()

	observedAt := time.Date(2026, time.September, 3, 12, 0, 0, 0, time.FixedZone("CEST", 2*60*60))
	collector := Collector{
		SourceNode: "worker-a",
		Peers: staticPeers{
			{NodeName: "worker-c", Address: "10.0.0.3"},
			{NodeName: "worker-a", Address: "10.0.0.1"},
			{NodeName: "worker-b", Address: "10.0.0.2"},
		},
		Prober: staticProber{
			"worker-a": {rtt: 100 * time.Microsecond},
			"worker-b": {rtt: 800 * time.Microsecond},
			"worker-c": {err: errors.New("unreachable")},
		},
		Now: func() time.Time { return observedAt },
	}

	got, err := collector.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := Snapshot{
		SourceNode:    "worker-a",
		ObservedAt:    observedAt.UTC(),
		BestNodeByRTT: "worker-b",
		Measurements: []Measurement{
			{NodeName: "worker-b", RTTMillis: 0.8, Reachable: true},
			{NodeName: "worker-c", Error: "unreachable"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot = %#v, want %#v", got, want)
	}
}

func TestCollectorRejectsMissingSourceNode(t *testing.T) {
	t.Parallel()

	_, err := (Collector{}).Collect(context.Background())
	if err == nil {
		t.Fatal("Collect returned nil error")
	}
}
