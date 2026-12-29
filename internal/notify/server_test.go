package notify

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/court-vision/moxie/clients/go/metrics"
)

const token, publicKey = "a-token", "the-public-half"

func call(t *testing.T, h http.Handler, shown, body string) (int, map[string]any) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/v1/send", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if shown != "" {
		r.Header.Set("Authorization", shown)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var said map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &said); err != nil {
		t.Fatalf("%d %q: %v", w.Code, w.Body, err)
	}
	return w.Code, said
}

func TestTheCall(t *testing.T) {
	const good = `{"key":"k","user_id":1,"by":"push","title":"Wembanyama is out","body":"He is out."}`
	for name, c := range map[string]struct {
		change func(*world)
		shown  string
		body   string
		status int
	}{
		"sent":                 {body: good, status: 200},
		"a field from later":   {body: strings.Replace(good, "{", `{"colour":"red",`, 1), status: 200},
		"no token":             {shown: "-", body: good, status: 401},
		"another token":        {shown: "Bearer another", body: good, status: 401},
		"the token alone":      {shown: token, body: good, status: 401},
		"nobody":               {body: strings.Replace(good, `"user_id":1`, `"user_id":5`, 1), status: 404},
		"no user":              {body: strings.Replace(good, `"user_id":1`, `"user_id":0`, 1), status: 422},
		"no key":               {body: strings.Replace(good, `"key":"k",`, "", 1), status: 422},
		"an empty body":        {body: strings.Replace(good, "He is out.", "", 1), status: 422},
		"a way there isn't":    {body: strings.Replace(good, `"push"`, `"pigeon"`, 1), status: 422},
		"a kind there isn't":   {body: strings.Replace(good, `"push"`, `"pick","kind":"weather"`, 1), status: 422},
		"a pick of no kind":    {body: strings.Replace(good, `"push"`, `"pick"`, 1), status: 422},
		"a pick":               {body: strings.Replace(good, `"push"`, `"pick","kind":"late_scratch","team_id":7`, 1), status: 200},
		"to one device":        {body: strings.Replace(good, `"by"`, `"device_id":1,"by"`, 1), status: 200},
		"to it by email":       {body: strings.Replace(good, `"by":"push"`, `"device_id":1,"by":"both"`, 1), status: 422},
		"to no device":         {body: strings.Replace(good, `"by"`, `"device_id":0,"by"`, 1), status: 422},
		"nothing went":         {change: func(w *world) { w.down = true }, body: good, status: 502},
		"the database is down": {change: func(w *world) { w.db.down = true }, body: good, status: 503},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			if c.change != nil {
				c.change(w)
			}
			shown := c.shown
			switch shown {
			case "":
				shown = "Bearer " + token
			case "-":
				shown = ""
			}
			status, said := call(t, NewHandler(token, publicKey, w.sender.Send, w.sender.KnowOwners), shown, c.body)
			if status != c.status {
				t.Fatalf("%d %v", status, said)
			}
			if status == 200 {
				if len(said) != 3 || said["devices"] == nil || said["email"] == nil || said["off"] == nil {
					t.Errorf("answered %v", said)
				}
			} else if len(w.pushes)+len(w.emails) > 0 {
				t.Error("something went out")
			}
		})
	}
}

func TestThePushKeyIsForWhoHasTheToken(t *testing.T) {
	h := NewHandler(token, publicKey, nil, nil)
	for shown, want := range map[string]int{"Bearer " + token: 200, "Bearer another": 401, "": 401} {
		r, w := httptest.NewRequest(http.MethodGet, "/v1/push-key", nil), httptest.NewRecorder()
		r.Header.Set("Authorization", shown)
		h.ServeHTTP(w, r)
		var said PushKey
		if err := json.Unmarshal(w.Body.Bytes(), &said); err != nil || w.Code != want || (said.PublicKey == publicKey) != (want == 200) {
			t.Errorf("%q: %d %s, %v", shown, w.Code, w.Body, err)
		}
	}
}

func TestOnlyTheCallsAndHealthAreServed(t *testing.T) {
	h := NewHandler(token, publicKey, nil, func(context.Context) bool { return true })
	for path, want := range map[string]int{"/health": 200, "/docs": 404, "/openapi.json": 404, "/schemas/Sent.json": 404, "/": 404} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Errorf("%s: %d", path, w.Code)
		}
	}
	// The clock asks for a reading with the metrics proxy's token, which nobody has here
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/hardware", nil))
	if w.Code != http.StatusUnauthorized {
		t.Errorf("/hardware: %d", w.Code)
	}
}

func TestEachCallIsMeasured(t *testing.T) {
	measured, stop := metrics.Recording()
	defer stop()
	w := newWorld(t)
	h := NewHandler(token, publicKey, w.sender.Send, w.sender.KnowOwners)
	const good = `{"key":"k","user_id":1,"by":"push","title":"Wembanyama is out","body":"He is out."}`
	call(t, h, "Bearer "+token, good)
	call(t, h, "", good)
	w.db.down = true
	call(t, h, "Bearer "+token, strings.Replace(good, `"k"`, `"k2"`, 1))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/health", nil))

	var got []string
	for _, p := range measured() {
		if p.Metric != "api.request" || *p.Subject != "POST /v1/send" || p.Value == nil {
			t.Errorf("%+v", p)
		}
		got = append(got, string(p.Outcome)+" "+p.Labels["status"])
	}
	if want := "ok 200, refused 401, failed 503"; strings.Join(got, ", ") != want {
		t.Errorf("%v, want %s", got, want)
	}
}

func TestHealthyOnceTheOwnersAreKnown(t *testing.T) {
	w := newWorld(t)
	w.db.down = true
	w.restart(t, 1, 99) // nobody is 99, which is no reason to be down for ever
	health := func() int {
		got := httptest.NewRecorder()
		NewHandler(token, publicKey, w.sender.Send, w.sender.KnowOwners).ServeHTTP(got, httptest.NewRequest(http.MethodGet, "/health", nil))
		return got.Code
	}
	if got := health(); got != http.StatusServiceUnavailable {
		t.Errorf("started with the database down: %d", got)
	}
	w.db.down = false
	if got := health(); got != http.StatusOK {
		t.Errorf("once it is back: %d", got)
	}
	w.db.down = true
	if got := health(); got != http.StatusOK {
		t.Errorf("when it goes again: %d", got)
	}
}

func TestLoadConfig(t *testing.T) {
	good := map[string]string{
		"NOTIFIER_TOKEN": token, "DATABASE_URL": "postgresql://x", "RESEND_API_KEY": resendKey,
		"VAPID_PRIVATE_KEY": testKey(t).private, "OPS_ALERT_USER_IDS": "3, 4;5,",
	}
	load := func(key, value string) (Config, error) {
		return LoadConfig(func(k string) string {
			if k == key {
				return value
			}
			return good[k]
		})
	}
	cfg, err := load("", "")
	if err != nil || len(cfg.Owners) != 3 || cfg.Owners[2] != 5 || cfg.Port != "8084" || !cfg.LogJSON {
		t.Fatalf("%+v, %v", cfg, err)
	}
	for _, key := range []string{"NOTIFIER_TOKEN", "DATABASE_URL", "RESEND_API_KEY", "VAPID_PRIVATE_KEY"} {
		if _, err := load(key, " "); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("without %s: %v", key, err)
		}
	}
	if _, err := load("OPS_ALERT_USER_IDS", "3,four"); err == nil {
		t.Error("an owner who isn't a user's id was taken")
	}
}
