package main

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func testConfig(url string, keepAlive bool) config {
	return config{RunID: "test", SourceZone: "zone-a", URL: url, StartAtMs: 1, TimeoutMs: 1000, KeepAlive: keepAlive, MaxInFlight: 50,
		Phases: []phase{{Name: "warmup", Seconds: 0.2, Rate: 100}, {Name: "measure", Seconds: 0.3, Rate: 100, Measure: true}}}
}

func rows(t *testing.T, out *bytes.Buffer) [][]string {
	t.Helper()
	records, err := csv.NewReader(out).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return records[1:]
}

func TestRunFollowsScheduleAndRecordsDestinations(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "backend-b zone-b 00")
	}))
	defer server.Close()
	for _, keepAlive := range []bool{true, false} {
		t.Run(fmt.Sprintf("keepAlive=%v", keepAlive), func(t *testing.T) {
			c := testConfig(server.URL, keepAlive)
			var out bytes.Buffer
			s := run(c, newClient(c), time.Now(), &out)
			calls := rows(t, &out)
			if len(calls) != 50 || s.Phases[0].Scheduled != 20 || s.Phases[1].Scheduled != 30 {
				t.Fatalf("calls = %d, summary = %+v", len(calls), s.Phases)
			}
			reused := 0
			ports := map[string]bool{}
			for _, row := range calls {
				if row[4] != "200" || row[5] != "backend-b" || row[6] != "zone-b" || row[7] != "" {
					t.Fatalf("row = %v", row)
				}
				// A reused connection is one an earlier call opened.
				if row[11] == "0" || row[8] == "true" && !ports[row[11]] {
					t.Fatalf("local port does not identify the connection: %v", row)
				}
				ports[row[11]] = true
				if row[8] == "true" {
					reused++
				}
			}
			if keepAlive && reused == 0 || !keepAlive && reused != 0 {
				t.Fatalf("keepAlive=%v but %d calls reused a connection", keepAlive, reused)
			}
		})
	}
}

func TestRunDropsArrivalsBeyondInFlightLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(300 * time.Millisecond)
		fmt.Fprintln(w, "backend-a zone-a 00")
	}))
	defer server.Close()
	c := testConfig(server.URL, true)
	c.MaxInFlight = 1
	c.Phases = []phase{{Name: "burst", Seconds: 0.1, Rate: 100}}
	var out bytes.Buffer
	s := run(c, newClient(c), time.Now(), &out)
	if s.Phases[0].Scheduled != 10 || s.Phases[0].Dropped != 9 || s.Phases[0].Completed != 1 {
		t.Fatalf("summary = %+v", s.Phases[0])
	}
}

func TestRunClassifiesFailures(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(200 * time.Millisecond)
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	for path, want := range map[string]string{"/fail": "status", "/slow": "timeout"} {
		c := testConfig(server.URL+path, true)
		c.TimeoutMs = 50
		c.Phases = []phase{{Name: "p", Seconds: 0.05, Rate: 100}}
		var out bytes.Buffer
		run(c, newClient(c), time.Now(), &out)
		for _, row := range rows(t, &out) {
			if row[7] != want || row[5] != "" {
				t.Fatalf("%s: row = %v, want err %q", path, row, want)
			}
		}
	}
}
