package task

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gofer/internal/config"
	"gofer/internal/pipeline"
	"gofer/internal/reporter"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

// TestAskCorrelationID pins the contract that makes a call traceable across
// services: each Ask sends a fresh UUID as X-Correlation-ID, and the same id is
// logged on the call's trigger_succeeded / run_failed line.
func TestAskCorrelationID(t *testing.T) {
	var mu sync.Mutex
	var headers []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, r.Header.Get(pipeline.CorrelationHeader))
		n := len(headers)
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound) // second run fails, not retried
	}))
	t.Cleanup(srv.Close)

	var logs bytes.Buffer
	log := zerolog.New(&logs)
	cfg := &config.Config{
		DataPlatformURL: srv.URL,
		PipelineAuth:    "test-token",
		MaxRetries:      0,
		InitialBackoff:  time.Millisecond,
		MaxBackoff:      time.Millisecond,
		BackoffFactor:   1,
		RequestTimeout:  time.Second,
	}
	tt := &TriggerTask{
		Client:   pipeline.NewClient(cfg, log),
		Endpoint: "/v1/internal/pipelines/pre-game",
		JobName:  "pre-game",
		Log:      log.With().Str("job", "pre-game").Logger(),
		Reporter: reporter.New(log),
	}

	if _, err := tt.Ask(context.Background(), nil); err != nil {
		t.Fatalf("first call: unexpected error: %v", err)
	}
	if _, err := tt.Ask(context.Background(), nil); err == nil {
		t.Fatalf("second call: expected an error on 404")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(headers) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(headers))
	}
	for i, h := range headers {
		if _, err := uuid.Parse(h); err != nil {
			t.Errorf("request %d: %s = %q is not a UUID: %v", i+1, pipeline.CorrelationHeader, h, err)
		}
	}
	if headers[0] == headers[1] {
		t.Errorf("expected a fresh correlation id per run, both were %q", headers[0])
	}

	// The line for each run must carry the id that went out on the wire.
	logged := map[string]string{} // message → correlation_id
	sc := bufio.NewScanner(bytes.NewReader(logs.Bytes()))
	for sc.Scan() {
		var line struct {
			Message       string `json:"message"`
			CorrelationID string `json:"correlation_id"`
			Job           string `json:"job"`
		}
		if err := json.Unmarshal(sc.Bytes(), &line); err != nil {
			t.Fatalf("log line is not JSON: %s", sc.Text())
		}
		if line.Message == "trigger_succeeded" || line.Message == "run_failed" {
			if line.Job != "pre-game" {
				t.Errorf("%s line lost the job field: %s", line.Message, sc.Text())
			}
			logged[line.Message] = line.CorrelationID
		}
	}
	if got := logged["trigger_succeeded"]; got != headers[0] {
		t.Errorf("trigger_succeeded logged correlation_id %q, request sent %q", got, headers[0])
	}
	if got := logged["run_failed"]; got != headers[1] {
		t.Errorf("run_failed logged correlation_id %q, request sent %q", got, headers[1])
	}
}

// TestAskCheckStatus: with CheckStatus, a 200 whose body says status "error" (a
// pipeline that ran and failed) is a failed run; without it, any 2xx succeeds.
func TestAskCheckStatus(t *testing.T) {
	bodies := []string{
		`{"status":"error","message":"News Feed failed: ESPN timed out","data":null}`,
		`{"status":"success","message":"stored 4","data":{}}`,
		`not json`,
	}
	var mu sync.Mutex
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		body := bodies[n%len(bodies)]
		n++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	log := zerolog.New(io.Discard)
	cfg := &config.Config{
		DataPlatformURL: srv.URL,
		PipelineAuth:    "test-token",
		MaxRetries:      0,
		InitialBackoff:  time.Millisecond,
		MaxBackoff:      time.Millisecond,
		BackoffFactor:   1,
		RequestTimeout:  time.Second,
	}
	tt := &TriggerTask{Client: pipeline.NewClient(cfg, log), Endpoint: "/v1/internal/pipelines/news", Log: log}

	// Without the check, the failed pipeline's 200 reads as success
	if _, err := tt.Ask(context.Background(), nil); err != nil {
		t.Fatalf("without CheckStatus: unexpected error: %v", err)
	}
	tt.CheckStatus = true
	_, err := tt.Ask(context.Background(), nil) // body 2: success
	if err != nil {
		t.Fatalf("status success: unexpected error: %v", err)
	}
	if _, err := tt.Ask(context.Background(), nil); err != nil { // body 3: not the envelope
		t.Fatalf("a body that isn't the envelope: unexpected error: %v", err)
	}
	_, err = tt.Ask(context.Background(), nil) // body 1 again: error
	if err == nil || !strings.Contains(err.Error(), "ESPN timed out") {
		t.Fatalf("status error: want a failure naming the message, got %v", err)
	}
}

// TestAskReturnsTheAnswer: a call's answer comes back when it succeeded, and nothing when it
// failed. It is a POST with the caller's body unless it says otherwise.
func TestAskReturnsTheAnswer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if string(body) == "fail" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(w, r.Method+" "+string(body))
	}))
	t.Cleanup(srv.Close)

	log := zerolog.New(io.Discard)
	cfg := &config.Config{DataPlatformURL: srv.URL, PipelineAuth: "test-token", RequestTimeout: time.Second,
		InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, BackoffFactor: 1}
	tt := &TriggerTask{Client: pipeline.NewClient(cfg, log), Endpoint: "/v1/internal/live-games/nba", Log: log}
	if got, err := tt.Ask(context.Background(), []byte("body")); err != nil || got != "POST body" {
		t.Errorf("answered %q, %v", got, err)
	}
	if got, err := tt.Ask(context.Background(), []byte("fail")); err == nil || got != "" {
		t.Errorf("a call that failed answered %q, %v", got, err)
	}
	tt.Method = http.MethodGet
	if got, err := tt.Ask(context.Background(), nil); err != nil || got != "GET " {
		t.Errorf("answered %q, %v", got, err)
	}
}
