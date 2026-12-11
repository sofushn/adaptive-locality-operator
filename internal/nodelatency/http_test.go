package nodelatency

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"
)

func TestHandlerServesProbeAndSnapshot(t *testing.T) {
	t.Parallel()

	store := &Store{}
	handler := Handler(store)

	probe := httptest.NewRecorder()
	handler.ServeHTTP(probe, httptest.NewRequest(http.MethodGet, "/probe", nil))
	if probe.Code != http.StatusNoContent {
		t.Fatalf("probe status = %d, want %d", probe.Code, http.StatusNoContent)
	}

	notReady := httptest.NewRecorder()
	handler.ServeHTTP(notReady, httptest.NewRequest(http.MethodGet, "/measurements", nil))
	if notReady.Code != http.StatusServiceUnavailable {
		t.Fatalf("initial measurements status = %d, want %d", notReady.Code, http.StatusServiceUnavailable)
	}

	want := Snapshot{
		SourceNode: "worker-a", ObservedAt: time.Date(2026, 9, 3, 10, 0, 0, 0, time.UTC),
		BestNodeByRTT: "worker-b", BestNodeByEWMA: "worker-c",
	}
	store.Set(want)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/measurements", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("measurements status = %d, want %d", response.Code, http.StatusOK)
	}
	var got Snapshot
	if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot = %#v, want %#v", got, want)
	}
}

func TestHTTPProberMeasuresSuccessfulRoundTrip(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	// Use the test server's transport while the prober constructs the peer URL.
	client := server.Client()
	client.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		request.URL = mustParseURL(t, server.URL+"/probe")
		return http.DefaultTransport.RoundTrip(request)
	})
	rtt, err := (HTTPProber{Client: client}).Probe(t.Context(), Peer{NodeName: "worker-a", Address: "unused"})
	if err != nil {
		t.Fatal(err)
	}
	if rtt <= 0 {
		t.Fatalf("RTT = %v, want positive duration", rtt)
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func mustParseURL(t *testing.T, value string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(value)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}
