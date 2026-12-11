// Command loadgen is the open-loop load generator for the routing experiments.
// Arrivals follow a fixed schedule that is independent of response times; each
// call is recorded with its responding backend and whether it reused a
// connection, because hint changes only affect new connections.
package main

import (
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type phase struct {
	Name    string  `json:"name"`
	Seconds float64 `json:"seconds"`
	Rate    float64 `json:"rate"`
	Measure bool    `json:"measure"`
}

type config struct {
	RunID      string `json:"run_id"`
	SourceZone string `json:"source_zone"`
	URL        string `json:"url"`
	StartAtMs  int64  `json:"start_at_ms"`
	TimeoutMs  int    `json:"timeout_ms"`
	KeepAlive  bool   `json:"keep_alive"`
	// MaxConnectionAgeMs asks the backend to close connections older than this.
	MaxConnectionAgeMs int     `json:"max_connection_age_ms"`
	MaxInFlight        int     `json:"max_in_flight"`
	Phases             []phase `json:"phases"`
}

func (c config) validate() error {
	if c.RunID == "" || c.SourceZone == "" || c.URL == "" || c.StartAtMs <= 0 || c.TimeoutMs <= 0 || c.MaxInFlight <= 0 || len(c.Phases) == 0 {
		return errors.New("run_id, source_zone, url, start_at_ms, timeout_ms, max_in_flight, and phases are required")
	}
	for _, p := range c.Phases {
		if p.Name == "" || p.Seconds <= 0 || p.Rate < 0 {
			return fmt.Errorf("phase %q needs a name, positive seconds, and a nonnegative rate", p.Name)
		}
	}
	return nil
}

type record struct {
	phase    int
	sched    time.Duration
	start    time.Time
	latency  time.Duration
	status   int
	backend  string
	zone     string
	errClass string
	reused   bool
	dropped  bool
	// localPort identifies the connection that carried the call: calls with
	// the same port, the first of them not reused, share one connection.
	localPort int
}

type phaseSummary struct {
	Name      string  `json:"name"`
	Scheduled int     `json:"scheduled"`
	Dropped   int     `json:"dropped"`
	Failed    int     `json:"failed"`
	MaxLagMs  float64 `json:"max_start_lag_ms"`
	Reused    int     `json:"reused_connections"`
	Completed int     `json:"completed"`
}

type summary struct {
	RunID      string         `json:"run_id"`
	SourceZone string         `json:"source_zone"`
	Host       string         `json:"host"`
	StartedAt  time.Time      `json:"started_at"`
	FinishedAt time.Time      `json:"finished_at"`
	Phases     []phaseSummary `json:"phases"`
}

func newClient(c config) *http.Client {
	timeout := time.Duration(c.TimeoutMs) * time.Millisecond
	dialer := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	return &http.Client{Transport: &http.Transport{
		DialContext:       dialer.DialContext,
		DisableKeepAlives: !c.KeepAlive,
		// Never discard a connection for pool-size reasons: reuse ends only
		// when the server closes it.
		MaxIdleConnsPerHost: c.MaxInFlight,
		DisableCompression:  true,
	}}
}

func call(client *http.Client, c config, index int, sched time.Duration) record {
	timeout := time.Duration(c.TimeoutMs) * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var reused atomic.Bool
	var localPort atomic.Int64
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		reused.Store(info.Reused)
		if address, ok := info.Conn.LocalAddr().(*net.TCPAddr); ok {
			localPort.Store(int64(address.Port))
		}
	}}
	request, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, c.URL, nil)
	if err != nil {
		return record{phase: index, sched: sched, start: time.Now(), errClass: "other"}
	}
	request.Header.Set("X-Run-ID", c.RunID)
	if c.MaxConnectionAgeMs > 0 {
		request.Header.Set("X-Max-Connection-Age", (time.Duration(c.MaxConnectionAgeMs) * time.Millisecond).String())
	}
	r := record{phase: index, sched: sched, start: time.Now()}
	response, err := client.Do(request)
	var body []byte
	if err == nil {
		body, err = io.ReadAll(io.LimitReader(response.Body, 4096))
		response.Body.Close()
		r.status = response.StatusCode
	}
	r.latency = time.Since(r.start)
	r.reused = reused.Load()
	r.localPort = int(localPort.Load())
	r.errClass = classify(err)
	if fields := strings.Fields(string(body)); r.errClass == "" && r.status == http.StatusOK && len(fields) >= 2 {
		r.backend, r.zone = fields[0], fields[1]
	} else if r.errClass == "" {
		r.errClass = "status"
	}
	return r
}

func classify(err error) string {
	var netErr net.Error
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE):
		return "reset"
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
		return "eof"
	default:
		return "other"
	}
}

// run issues the schedule starting at start and writes one CSV row per
// scheduled call. Arrivals that would exceed MaxInFlight are recorded as
// dropped rather than delayed, which keeps the load open-loop.
func run(c config, client *http.Client, start time.Time, out io.Writer) summary {
	s := summary{RunID: c.RunID, SourceZone: c.SourceZone, StartedAt: start}
	// start comes from a Unix time and carries no monotonic reading, so
	// deadlines derived from it follow wall-clock steps: a host whose clock
	// is stepped (two time-sync services fighting) released a
	// burst of calls at every forward step. Anchor the schedule to the
	// monotonic clock once.
	start = time.Now().Add(time.Until(start))
	s.Host, _ = os.Hostname()
	for _, p := range c.Phases {
		s.Phases = append(s.Phases, phaseSummary{Name: p.Name})
	}
	records := make(chan record, 1<<16)
	written := make(chan struct{})
	go func() {
		defer close(written)
		w := csv.NewWriter(out)
		_ = w.Write([]string{"phase", "sched_us", "start_unix_ms", "latency_us", "status", "backend", "zone", "err", "reused", "dropped", "lag_us", "local_port"})
		for r := range records {
			ps := &s.Phases[r.phase]
			ps.Scheduled++
			// Start lag: how late the call left against its schedule. Latency
			// from the scheduled arrival is lag + latency.
			lag := r.start.Sub(start.Add(r.sched))
			if lagMs := float64(lag) / float64(time.Millisecond); lagMs > ps.MaxLagMs {
				ps.MaxLagMs = lagMs
			}
			switch {
			case r.dropped:
				ps.Dropped++
			case r.errClass != "":
				ps.Failed++
			default:
				ps.Completed++
			}
			if r.reused {
				ps.Reused++
			}
			_ = w.Write([]string{
				c.Phases[r.phase].Name, strconv.FormatInt(r.sched.Microseconds(), 10), strconv.FormatInt(r.start.UnixMilli(), 10),
				strconv.FormatInt(r.latency.Microseconds(), 10), strconv.Itoa(r.status), r.backend, r.zone, r.errClass,
				strconv.FormatBool(r.reused), strconv.FormatBool(r.dropped), strconv.FormatInt(lag.Microseconds(), 10),
				strconv.Itoa(r.localPort),
			})
		}
		w.Flush()
	}()

	inFlight := make(chan struct{}, c.MaxInFlight)
	var calls sync.WaitGroup
	var phaseStart time.Duration
	for index, p := range c.Phases {
		n := int(p.Seconds*p.Rate + 0.5)
		for i := 0; i < n; i++ {
			sched := phaseStart + time.Duration(float64(i)/p.Rate*float64(time.Second))
			time.Sleep(time.Until(start.Add(sched)))
			select {
			case inFlight <- struct{}{}:
				calls.Add(1)
				go func() {
					defer calls.Done()
					defer func() { <-inFlight }()
					records <- call(client, c, index, sched)
				}()
			default:
				records <- record{phase: index, sched: sched, start: time.Now(), dropped: true}
			}
		}
		phaseStart += time.Duration(p.Seconds * float64(time.Second))
	}
	calls.Wait()
	close(records)
	<-written
	s.FinishedAt = time.Now()
	return s
}

func main() {
	configPath := flag.String("config", "", "run configuration JSON")
	outPath := flag.String("out", "", "gzip CSV of calls")
	summaryPath := flag.String("summary", "", "summary JSON")
	now := flag.Bool("now", false, "print this host's Unix time in milliseconds and exit")
	clock := flag.Bool("clock", false, "print this node's clock state as JSON and exit")
	flag.Parse()
	if *now {
		// The experiment runner uses this to align its clock with the cluster's.
		fmt.Println(time.Now().UnixMilli())
		return
	}
	if *clock {
		state, err := readClock()
		if err != nil {
			log.Fatal(err)
		}
		_ = json.NewEncoder(os.Stdout).Encode(state)
		return
	}
	raw, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	var c config
	if err := json.Unmarshal(raw, &c); err != nil {
		log.Fatal(err)
	}
	if err := c.validate(); err != nil {
		log.Fatal(err)
	}
	start := time.UnixMilli(c.StartAtMs)
	if late := time.Since(start); late > time.Second {
		log.Fatalf("start time passed %s ago", late)
	}
	file, err := os.Create(*outPath)
	if err != nil {
		log.Fatal(err)
	}
	compressed := gzip.NewWriter(file)
	time.Sleep(time.Until(start))
	s := run(c, newClient(c), start, compressed)
	if err := errors.Join(compressed.Close(), file.Close()); err != nil {
		log.Fatal(err)
	}
	encoded, _ := json.MarshalIndent(s, "", "  ")
	if err := os.WriteFile(*summaryPath, append(encoded, '\n'), 0o644); err != nil {
		log.Fatal(err)
	}
}
