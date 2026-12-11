package nodelatency

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

const (
	// Port is the port used by every node latency probe.
	Port = 8080
	// AppLabel identifies node latency probe pods.
	AppLabel = "adaptive-locality-latency-probe"
)

// HTTPProber measures the application-level HTTP round trip to a peer.
type HTTPProber struct {
	Client *http.Client
}

// Probe calls the peer's probe endpoint and returns the elapsed round trip.
func (p HTTPProber) Probe(ctx context.Context, peer Peer) (time.Duration, error) {
	client := p.Client
	if client == nil {
		client = http.DefaultClient
	}
	address := net.JoinHostPort(peer.Address, strconv.Itoa(Port))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/probe", nil)
	if err != nil {
		return 0, err
	}
	started := time.Now()
	response, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode != http.StatusNoContent {
		return 0, fmt.Errorf("probe returned HTTP %d", response.StatusCode)
	}
	return time.Since(started), nil
}

// Handler serves the probe target and the latest measurement snapshot.
func Handler(store *Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /probe", func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /measurements", func(writer http.ResponseWriter, _ *http.Request) {
		snapshot, ready := store.Get()
		if !ready {
			http.Error(writer, "no latency observation is available", http.StatusServiceUnavailable)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(writer).Encode(snapshot); err != nil {
			http.Error(writer, err.Error(), http.StatusInternalServerError)
		}
	})
	return mux
}
