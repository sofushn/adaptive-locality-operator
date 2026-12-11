package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBackendIdentifiesItselfAndClosesAgedConnections(t *testing.T) {
	b := &backend{id: "backend-a", zone: "zone-a", workUnits: 10}
	request := httptest.NewRequest(http.MethodGet, "/work", nil)
	request.Header.Set(maxConnectionAgeHeader, "1s")

	young := httptest.NewRecorder()
	b.ServeHTTP(young, request.WithContext(context.WithValue(request.Context(), acceptedAtKey{}, time.Now())))
	if young.Code != http.StatusOK || !strings.HasPrefix(young.Body.String(), "backend-a zone-a ") || young.Header().Get("Connection") != "" {
		t.Fatalf("young connection: %d %q %v", young.Code, young.Body.String(), young.Header())
	}

	aged := httptest.NewRecorder()
	b.ServeHTTP(aged, request.WithContext(context.WithValue(request.Context(), acceptedAtKey{}, time.Now().Add(-2*time.Second))))
	if aged.Header().Get("Connection") != "close" {
		t.Fatalf("aged connection was not closed: %v", aged.Header())
	}
}

func TestBackendReadinessFailsWhileDraining(t *testing.T) {
	b := &backend{id: "backend-a", zone: "zone-a"}
	ready := httptest.NewRecorder()
	b.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	b.draining.Store(true)
	draining := httptest.NewRecorder()
	b.ServeHTTP(draining, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusOK || draining.Code != http.StatusServiceUnavailable {
		t.Fatalf("readiness = %d then %d", ready.Code, draining.Code)
	}
}

func TestBackendSkipsRequestsAbandonedWhileQueued(t *testing.T) {
	b := &backend{id: "backend-a", zone: "zone-a", workUnits: 10, workers: make(chan struct{}, 1)}
	b.workers <- struct{}{} // The only worker is busy.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	recorder := httptest.NewRecorder()
	b.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/work", nil).WithContext(ctx))
	if recorder.Body.Len() != 0 || len(b.workers) != 1 {
		t.Fatalf("abandoned request did work: %q, busy workers %d", recorder.Body.String(), len(b.workers))
	}
}
