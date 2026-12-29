package pipeline

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"gofer/internal/config"

	"github.com/rs/zerolog"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestClient(baseURL string, transport http.RoundTripper) *Client {
	cfg := &config.Config{
		DataPlatformURL: baseURL,
		PipelineAuth:    "test-token",
		MaxRetries:      0,
		InitialBackoff:  time.Millisecond,
		MaxBackoff:      time.Millisecond,
		BackoffFactor:   1,
		RequestTimeout:  time.Second,
		LogLevel:        "info",
		LogJSON:         true,
	}

	client := NewClient(cfg, zerolog.New(io.Discard))
	client.httpClient.Transport = transport
	return client
}

func TestCallSuccess200(t *testing.T) {
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("ok")),
			Header:     make(http.Header),
		}, nil
	})

	client := newTestClient("http://example.test", transport)
	result := client.Call(context.Background(), http.MethodPost, "/test", "", nil)

	if !result.Success {
		t.Fatalf("expected success true, got false with error: %v", result.Error)
	}
	if result.Error != nil {
		t.Fatalf("expected nil error, got: %v", result.Error)
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", result.StatusCode)
	}
	if result.ResponseBody != "ok" {
		t.Fatalf("expected response body %q, got %q", "ok", result.ResponseBody)
	}
}

func TestCallFailure500(t *testing.T) {
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Body:       io.NopCloser(strings.NewReader("boom")),
			Header:     make(http.Header),
		}, nil
	})

	client := newTestClient("http://example.test", transport)
	result := client.Call(context.Background(), http.MethodPost, "/test", "", nil)

	if result.Success {
		t.Fatalf("expected success false, got true")
	}
	if result.Error == nil {
		t.Fatalf("expected non-nil error")
	}
	if result.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected status 500, got %d", result.StatusCode)
	}
	if result.ResponseBody != "boom" {
		t.Fatalf("expected response body %q, got %q", "boom", result.ResponseBody)
	}
}

func TestCallFailure404(t *testing.T) {
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Body:       io.NopCloser(strings.NewReader("missing")),
			Header:     make(http.Header),
		}, nil
	})

	client := newTestClient("http://example.test", transport)
	result := client.Call(context.Background(), http.MethodPost, "/test", "", nil)

	if result.Success {
		t.Fatalf("expected success false, got true")
	}
	if result.Error == nil {
		t.Fatalf("expected non-nil error")
	}
	if result.StatusCode != http.StatusNotFound {
		t.Fatalf("expected status 404, got %d", result.StatusCode)
	}
	if result.ResponseBody != "missing" {
		t.Fatalf("expected response body %q, got %q", "missing", result.ResponseBody)
	}
}

func TestCallCorrelationHeader(t *testing.T) {
	var got []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		got = append(got, req.Header.Get(CorrelationHeader))
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("ok")),
			Header:     make(http.Header),
		}, nil
	})

	client := newTestClient("http://example.test", transport)
	client.Call(context.Background(), http.MethodPost, "/test", "cid-123", nil)
	client.Call(context.Background(), http.MethodPost, "/test", "", nil)

	if len(got) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(got))
	}
	if got[0] != "cid-123" {
		t.Errorf("expected %s %q on the request, got %q", CorrelationHeader, "cid-123", got[0])
	}
	if got[1] != "" {
		t.Errorf("expected no %s header when the id is empty, got %q", CorrelationHeader, got[1])
	}
}

func TestNewPrices(t *testing.T) {
	cases := map[string]bool{
		`{"new_prices":true,"refreshed":{"outcome":"rerun","players":3,"teams":[],"as_of":"2026-12-22"},"state":{"version":9,"as_of":"2026-12-22","built_at":"2026-12-22T19:30:05.123456"},"events":0,"ms":812.4}`: true,
		`{"new_prices":true,"refreshed":{"outcome":"morning","matched":true},"events":0,"ms":1300.1}`:                                                                                                              true,
		`{"new_prices":false,"refreshed":{"outcome":"unchanged"},"state":null,"events":2,"ms":640.0}`:                                                                                                              false,
		`{"new_prices":false,"skipped":"engine off","events":0}`:                                                                                                                                                   false,
		`{"error":"the engine is off"}`: false,
		`not json`:                      false,
	}
	for body, want := range cases {
		if got := NewPrices(body); got != want {
			t.Errorf("NewPrices(%q) = %v, want %v", body, got, want)
		}
	}
}
