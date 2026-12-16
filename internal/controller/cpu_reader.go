package controller

import (
	"context"
	"sync"
	"time"

	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type cachedCPU struct {
	observation metricsserver.CPUObservation
	readAt      time.Time
}

// graceCPUReader reuses a node's last successful Metrics Server observation
// for up to grace when a read fails, so one missed sample does not widen
// routing for that zone. Longer outages still become missing
// observations.
type graceCPUReader struct {
	inner NodeCPUReader
	grace time.Duration
	now   func() time.Time
	mu    sync.Mutex
	last  map[string]cachedCPU
}

// NewGraceCPUReader wraps inner with the operator's CPU observation grace period.
func NewGraceCPUReader(inner NodeCPUReader) NodeCPUReader {
	return &graceCPUReader{inner: inner, grace: cpuObservationGrace, now: time.Now, last: make(map[string]cachedCPU)}
}

func (r *graceCPUReader) ReadNodeCPU(ctx context.Context, node string) (metricsserver.CPUObservation, error) {
	observation, err := r.inner.ReadNodeCPU(ctx, node)
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		r.last[node] = cachedCPU{observation: observation, readAt: now}
		return observation, nil
	}
	if cached, ok := r.last[node]; ok && now.Sub(cached.readAt) <= r.grace {
		log.FromContext(ctx).Info("node CPU read failed; reusing the last observation", "node", node,
			"age", now.Sub(cached.readAt).Round(time.Millisecond), "error", err.Error())
		return cached.observation, nil
	}
	return observation, err
}
