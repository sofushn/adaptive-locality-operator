package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
)

type flakyCPUReader struct {
	fail  bool
	usage int64
}

func (r *flakyCPUReader) ReadNodeCPU(context.Context, string) (metricsserver.CPUObservation, error) {
	if r.fail {
		return metricsserver.CPUObservation{}, errors.New("metrics unavailable")
	}
	return metricsserver.CPUObservation{UsageMilliCPU: r.usage}, nil
}

func TestGraceCPUReaderReusesRecentObservations(t *testing.T) {
	inner := &flakyCPUReader{usage: 700}
	now := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	reader := NewGraceCPUReader(inner).(*graceCPUReader)
	reader.now = func() time.Time { return now }
	ctx := context.Background()
	if _, err := reader.ReadNodeCPU(ctx, "worker-a"); err != nil {
		t.Fatal(err)
	}
	inner.fail = true
	now = now.Add(cpuObservationGrace)
	if got, err := reader.ReadNodeCPU(ctx, "worker-a"); err != nil || got.UsageMilliCPU != 700 {
		t.Fatalf("within grace: %+v, %v", got, err)
	}
	if _, err := reader.ReadNodeCPU(ctx, "worker-b"); err == nil {
		t.Fatal("a node without any observation must stay missing")
	}
	now = now.Add(time.Millisecond)
	if _, err := reader.ReadNodeCPU(ctx, "worker-a"); err == nil {
		t.Fatal("observation older than the grace period was reused")
	}
}
