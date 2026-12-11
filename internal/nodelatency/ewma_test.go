package nodelatency

import (
	"math"
	"testing"
	"time"
)

func TestEWMASmootherMaintainsIndependentDestinationAverages(t *testing.T) {
	t.Parallel()

	smoother, err := NewEWMASmoother(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	first := smoother.Apply(Snapshot{
		SourceNode: "worker-a",
		ObservedAt: started,
		Measurements: []Measurement{
			{NodeName: "worker-b", RTTMillis: 10, Reachable: true},
			{NodeName: "worker-c", RTTMillis: 40, Reachable: true},
			{NodeName: "worker-d", RTTMillis: 50, Reachable: true},
		},
	})
	assertClose(t, first.Measurements[0].EWMAMillis, 10)
	assertClose(t, first.Measurements[1].EWMAMillis, 40)
	assertClose(t, first.Measurements[2].EWMAMillis, 50)
	if first.BestNodeByEWMA != "worker-b" {
		t.Fatalf("best EWMA node = %q, want worker-b", first.BestNodeByEWMA)
	}

	second := smoother.Apply(Snapshot{
		SourceNode:    "worker-a",
		ObservedAt:    started.Add(10 * time.Second),
		BestNodeByRTT: "worker-c",
		Measurements: []Measurement{
			{NodeName: "worker-b", RTTMillis: 30, Reachable: true},
			{NodeName: "worker-c", RTTMillis: 5, Reachable: true},
			{NodeName: "worker-d", Error: "timeout"},
		},
	})
	assertClose(t, second.Measurements[0].EWMAMillis, 20)
	assertClose(t, second.Measurements[1].EWMAMillis, 22.5)
	assertClose(t, second.Measurements[2].EWMAMillis, 50)
	if second.Measurements[2].Reachable {
		t.Fatal("failed worker-d measurement became reachable")
	}
	if second.BestNodeByEWMA != "worker-b" {
		t.Fatalf("best EWMA node = %q, want worker-b", second.BestNodeByEWMA)
	}
	if second.BestNodeByRTT != "worker-c" {
		t.Fatalf("best RTT node = %q, want worker-c", second.BestNodeByRTT)
	}
}

func TestEWMASmootherDropsStateForMissingDestination(t *testing.T) {
	t.Parallel()

	smoother, err := NewEWMASmoother(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC)
	smoother.Apply(Snapshot{ObservedAt: started, Measurements: []Measurement{{
		NodeName: "worker-b", RTTMillis: 10, Reachable: true,
	}}})
	smoother.Apply(Snapshot{ObservedAt: started.Add(10 * time.Second)})
	result := smoother.Apply(Snapshot{ObservedAt: started.Add(20 * time.Second), Measurements: []Measurement{{
		NodeName: "worker-b", RTTMillis: 30, Reachable: true,
	}}})
	assertClose(t, result.Measurements[0].EWMAMillis, 30)
}

func TestNewEWMASmootherRejectsInvalidHalfLife(t *testing.T) {
	t.Parallel()

	if _, err := NewEWMASmoother(0); err == nil {
		t.Fatal("NewEWMASmoother returned nil error")
	}
}

func assertClose(t *testing.T, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 0.000001 {
		t.Fatalf("value = %v, want %v", got, want)
	}
}
