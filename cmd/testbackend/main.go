// Command testbackend is the CPU-bound HTTP service used by the routing
// experiments. Every request performs a fixed amount of CPU work on one of a
// fixed number of workers (one per CPU by default), queued first-in first-out
// like a thread-pool server. Requests whose client has gone while queued are
// skipped, so overload degrades into queueing delay and timeouts rather than
// every request slowing down together.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"
)

// maxConnectionAgeHeader lets the load generator emulate a server-side maximum
// connection age (as in gRPC MAX_CONNECTION_AGE) without redeploying backends.
const maxConnectionAgeHeader = "X-Max-Connection-Age"

type acceptedAtKey struct{}

type backend struct {
	id        string
	zone      string
	workUnits int
	// workers bounds concurrent work; blocked channel sends are served in order.
	workers  chan struct{}
	draining atomic.Bool
}

// burn performs units SHA-256 rounds; the result prevents dead-code elimination.
func burn(units int) byte {
	sum := sha256.Sum256([]byte("routing-experiment"))
	for i := 1; i < units; i++ {
		sum = sha256.Sum256(sum[:])
	}
	return sum[0]
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/readyz" {
		if b.draining.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
		return
	}
	units := b.workUnits
	if value := r.URL.Query().Get("units"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 {
			http.Error(w, "units must be a nonnegative integer", http.StatusBadRequest)
			return
		}
		units = parsed
	}
	if b.workers != nil {
		select {
		case b.workers <- struct{}{}:
			defer func() { <-b.workers }()
		case <-r.Context().Done():
			return // The client timed out or disconnected while queued.
		}
	}
	checksum := burn(units)
	if limit, err := time.ParseDuration(r.Header.Get(maxConnectionAgeHeader)); err == nil && limit > 0 {
		if accepted, ok := r.Context().Value(acceptedAtKey{}).(time.Time); ok && time.Since(accepted) >= limit {
			w.Header().Set("Connection", "close")
		}
	}
	w.Header().Set("X-Backend", b.id)
	w.Header().Set("X-Zone", b.zone)
	fmt.Fprintf(w, "%s %s %02x\n", b.id, b.zone, checksum)
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	workUnits := flag.Int("work-units", envInt("WORK_UNITS", 20000), "SHA-256 rounds per request")
	workers := flag.Int("workers", runtime.GOMAXPROCS(0), "concurrent requests doing work")
	crashFile := flag.String("crash-file", os.Getenv("CRASH_FILE"), "exit without draining while this file exists (crash scenario)")
	flag.Parse()
	if *crashFile != "" {
		// Checked before listening, so a restart while the fault holds never
		// becomes ready: the Pod stays in a crash loop until it is replaced.
		exitIfPresent(*crashFile)
		go func() {
			for range time.Tick(100 * time.Millisecond) {
				exitIfPresent(*crashFile)
			}
		}()
	}
	hostname, _ := os.Hostname()
	b := &backend{id: envString("BACKEND_ID", hostname), zone: envString("ZONE", "unknown"), workUnits: *workUnits,
		workers: make(chan struct{}, *workers)}

	started := time.Now()
	burn(*workUnits)
	log.Printf("backend %s in %s: %d work units took %s on an idle start; %d workers", b.id, b.zone, *workUnits, time.Since(started), *workers)

	server := &http.Server{
		Addr:              *addr,
		Handler:           b,
		ReadHeaderTimeout: 10 * time.Second,
		ConnContext: func(ctx context.Context, _ net.Conn) context.Context {
			return context.WithValue(ctx, acceptedAtKey{}, time.Now())
		},
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		<-ctx.Done()
		// Fail readiness first so the EndpointSlice marks this endpoint
		// terminating/unready, then finish in-flight requests.
		b.draining.Store(true)
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// exitIfPresent ends the process at once, unlike SIGTERM: no readiness
// failure first, and in-flight requests and open connections are lost.
func exitIfPresent(path string) {
	if _, err := os.Stat(path); err == nil {
		log.Printf("crash file %s present: exiting without draining", path)
		os.Exit(1)
	}
}

func envString(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	if value, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return value
	}
	return fallback
}
