package working

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHandlerGivesAServiceThatHasJustStartedItsTime(t *testing.T) {
	handler := Handler(func() time.Time { return time.Time{} }) // nothing done yet
	rec := httptest.NewRecorder()
	handler(rec, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("just started: %d %q, want 200", rec.Code, rec.Body)
	}
}

func TestHandlerWithNothingToGoBy(t *testing.T) {
	rec := httptest.NewRecorder()
	Handler(nil)(rec, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %q, want 200", rec.Code, rec.Body)
	}
}

func TestAnswer(t *testing.T) {
	if code, _ := answer(idle); code != http.StatusOK {
		t.Fatalf("quiet for %s: %d, want 200", idle, code)
	}
	if code, text := answer(11*time.Minute + 40*time.Second); code != http.StatusServiceUnavailable || text != "nothing got done for 11 minutes" {
		t.Fatalf("quiet for too long: %d %q", code, text)
	}
}
