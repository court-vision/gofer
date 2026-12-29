package config

import "testing"

func TestLoadHTTPPortFallsBackToPORT(t *testing.T) {
	t.Setenv("DATA_PLATFORM_URL", "http://data.test")
	t.Setenv("PIPELINE_API_TOKEN", "test-token")
	t.Setenv("RESTATE_INGRESS_URL", "http://restate.test")

	cases := []struct {
		name, httpPort, port, want string
	}{
		{"default", "", "", "8082"},
		{"Railway PORT", "", "9000", "9000"},
		{"HTTP_PORT wins", "8082", "9000", "8082"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HTTP_PORT", tc.httpPort)
			t.Setenv("PORT", tc.port)
			cfg, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			if cfg.HTTPPort != tc.want {
				t.Errorf("HTTPPort = %q, want %q", cfg.HTTPPort, tc.want)
			}
		})
	}
}

// The clock doesn't start without the flows' address: nothing else would say where the
// night stands or have a source read. What an older build was set with is ignored.
func TestLoadRestateIngressURL(t *testing.T) {
	t.Setenv("DATA_PLATFORM_URL", "http://data.test")
	t.Setenv("PIPELINE_API_TOKEN", "test-token")
	t.Setenv("SOURCES_IN_FLOWS", "yes please")
	t.Setenv("DATABASE_URL", "postgres://gone.test")
	for value, ok := range map[string]bool{"": false, "http://restate.railway.internal:8080": true, "restate.railway.internal:8080": false,
		"ftp://restate:8080": false, "restate": false} {
		t.Setenv("RESTATE_INGRESS_URL", value)
		cfg, err := Load()
		if (err == nil) != ok {
			t.Errorf("%q: %v", value, err)
		}
		if err == nil && cfg.RestateIngressURL != value {
			t.Errorf("RestateIngressURL = %q, want %q", cfg.RestateIngressURL, value)
		}
	}
}

// The metrics proxy's address and token go together, and the clock can ask no service what it
// takes without the token.
func TestLoadHardwareServices(t *testing.T) {
	t.Setenv("DATA_PLATFORM_URL", "http://data.test")
	t.Setenv("PIPELINE_API_TOKEN", "test-token")
	t.Setenv("RESTATE_INGRESS_URL", "http://restate.test")
	const proxy, list = "http://moxie.railway.internal:8085", "api=http://api.railway.internal:8000/hardware\npostgres=http://dp.railway.internal/hardware/database"
	for _, c := range []struct {
		url, token, services string
		want                 int
		ok                   bool
	}{
		{"", "", "", 0, true},
		{proxy, "secret", "", 0, true},
		{proxy, "secret", list, 2, true},
		{proxy, "secret", "api=api.railway.internal:8000", 0, false},
		{proxy, "secret", list + " api=http://another", 0, false},
		{proxy, "", "", 0, false},
		{"", "secret", "", 0, false},
		{"", "", list, 0, false},
	} {
		t.Setenv("METRICS_URL", c.url)
		t.Setenv("METRICS_TOKEN", c.token)
		t.Setenv("HARDWARE_SERVICES", c.services)
		cfg, err := Load()
		if (err == nil) != c.ok {
			t.Errorf("%+v: %v", c, err)
		}
		if err == nil && len(cfg.HardwareServices) != c.want {
			t.Errorf("%+v: %+v", c, cfg.HardwareServices)
		}
	}
}
