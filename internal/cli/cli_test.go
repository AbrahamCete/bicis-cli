package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AbrahamCete/bicis-cli/internal/bicis"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("broken pipe")
}

func newCLITestServer(t *testing.T) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","ttl":15,"last_updated":"2026-12-17T19:00:00Z","data":{"feeds":[
				{"name":"station_information","url":"%s/bicimad/info"},
				{"name":"station_status","url":"%s/bicimad/status"}
			]}}`, srv.URL, srv.URL)
		case "/bicimad/info":
			// Includes ANSI CSI + BiDi override to verify terminal sanitization in --human and JSON display escaping.
			fmt.Fprint(w, `{"version":"3.0","ttl":15,"last_updated":"2026-12-17T19:00:00Z","data":{"stations":[
				{"station_id":"1406","name":[{"text":"Sol \u001b[31mRED\u001b[0m \u202eBIDI","language":"es"}],"address":"Puerta del Sol","lat":40.4169,"lon":-3.7035,"capacity":24}
			]}}`)
		case "/bicimad/status":
			fmt.Fprint(w, `{"version":"3.0","ttl":5,"last_updated":"2026-12-17T19:00:01Z","data":{"stations":[
				{"station_id":"1406","num_vehicles_available":7,"num_docks_available":17,"is_installed":true,"is_renting":true,"is_returning":true,"last_reported":"2026-12-17T18:59:59Z"}
			]}}`)
		default:
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	return srv
}

func TestCLISystemsVersionAndHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	app := &App{Version: "0.1.0", Stdout: &stdout, Stderr: &stderr}

	if code := app.Run(context.Background(), []string{"systems"}); code != ExitOK {
		t.Fatalf("systems exit=%d stderr=%s", code, stderr.String())
	}
	var sysRes bicis.SystemsResult
	if err := json.Unmarshal(stdout.Bytes(), &sysRes); err != nil {
		t.Fatalf("systems JSON invalid: %v", err)
	}
	if sysRes.Count != 25 {
		t.Fatalf("expected 25 systems, got %d", sysRes.Count)
	}

	stdout.Reset()
	stderr.Reset()
	if code := app.Run(context.Background(), []string{"systems", "--region", "Andalucia", "--human"}); code != ExitOK {
		t.Fatalf("systems --human exit=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "Sevici") || !strings.Contains(stdout.String(), "Roquebike") {
		t.Fatalf("unexpected human systems output:\n%s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := app.Run(context.Background(), []string{"version"}); code != ExitOK {
		t.Fatalf("version exit=%d", code)
	}
	if !strings.Contains(stdout.String(), `"version": "0.1.0"`) {
		t.Fatalf("unexpected version json: %s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := app.Run(context.Background(), []string{"help", "nearby"}); code != ExitOK {
		t.Fatalf("help nearby exit=%d", code)
	}
	if !strings.Contains(stdout.String(), "--lat") {
		t.Fatalf("unexpected help nearby: %s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := app.Run(context.Background(), []string{"help", "bogus"}); code != ExitUsage {
		t.Fatalf("expected ExitUsage for unknown help topic, got %d", code)
	}
}

func TestCLIDataCommandsSanitizationAndNegativeCoords(t *testing.T) {
	srv := newCLITestServer(t)
	defer srv.Close()
	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	// 1. Nearby with negative longitude passed as separate arg (`--lon -3.7038`)!
	var stdout, stderr bytes.Buffer
	app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
	code := app.Run(context.Background(), []string{
		"nearby", "--lat", "40.4168", "--lon", "-3.7038", "--system", "bicimad", "--radius", "1.5", "--limit", "5",
	})
	if code != ExitOK {
		t.Fatalf("nearby exit=%d stderr=%s", code, stderr.String())
	}
	// JSON output must escape BiDi control U+202E.
	if strings.ContainsRune(stdout.String(), '\u202e') {
		t.Fatalf("JSON output must escape BiDi control runes: %q", stdout.String())
	}
	var near bicis.NearbyResult
	if err := json.Unmarshal(stdout.Bytes(), &near); err != nil {
		t.Fatalf("nearby JSON invalid: %v", err)
	}
	if near.Count != 1 || near.Stations[0].StationID != "1406" {
		t.Fatalf("unexpected nearby result: %+v", near)
	}

	// 2. Human stations output must strip ANSI CSI and BiDi sequences completely!
	stdout.Reset()
	stderr.Reset()
	code = app.Run(context.Background(), []string{"stations", "--system", "bicimad", "--human"})
	if code != ExitOK {
		t.Fatalf("stations --human exit=%d stderr=%s", code, stderr.String())
	}
	out := stdout.String()
	if strings.Contains(out, "\x1b") || strings.ContainsRune(out, '\u202e') {
		t.Fatalf("human output failed to sanitize ANSI/BiDi: %q", out)
	}
	if !strings.Contains(out, "Sol RED BIDI") {
		t.Fatalf("expected sanitized text 'Sol RED BIDI', got %q", out)
	}

	// 3. Status and Summary
	stdout.Reset()
	stderr.Reset()
	if code := app.Run(context.Background(), []string{"status", "--system", "bicimad", "--station", "1406", "--human"}); code != ExitOK {
		t.Fatalf("status --human exit=%d stderr=%s", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := app.Run(context.Background(), []string{"summary", "bicimad", "--human"}); code != ExitOK {
		t.Fatalf("summary --human exit=%d stderr=%s", code, stderr.String())
	}
}

func TestCLIValidationExitCodesAndStdoutPropagation(t *testing.T) {
	srv := newCLITestServer(t)
	defer srv.Close()
	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	tests := []struct {
		name     string
		args     []string
		wantExit int
		wantText string
	}{
		{name: "swapped coords exit 2", args: []string{"nearby", "--lat", "-3.7038", "--lon", "40.4168"}, wantExit: ExitUsage, wantText: "swapped"},
		{name: "empty value flag exit 2", args: []string{"stations", "--system="}, wantExit: ExitUsage, wantText: "must not be empty"},
		{name: "leading zero limit exit 2", args: []string{"stations", "--system", "bicimad", "--limit", "010"}, wantExit: ExitUsage, wantText: "leading zeros"},
		{name: "option-like value rejected", args: []string{"nearby", "--lat", "40.4", "--lon", "--human"}, wantExit: ExitUsage, wantText: "requires a value"},
		{name: "bicing exit 3", args: []string{"summary", "--system", "bicing"}, wantExit: ExitNotFound, wantText: "#267"},
		{name: "missing station exit 3", args: []string{"status", "--system", "bicimad", "--station", "99999"}, wantExit: ExitNotFound, wantText: "not_found"},
		{name: "upstream 429 exit 1", args: []string{"summary", "--system", "valenbisi"}, wantExit: ExitUpstream, wantText: "rate_limited"},
		{name: "unknown command exit 2", args: []string{"foobar"}, wantExit: ExitUsage, wantText: "unknown command"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
			got := app.Run(context.Background(), tt.args)
			if got != tt.wantExit {
				t.Fatalf("exit=%d, want %d (stderr=%s)", got, tt.wantExit, stderr.String())
			}
			if !strings.Contains(stderr.String(), tt.wantText) {
				t.Fatalf("expected stderr to contain %q, got %q", tt.wantText, stderr.String())
			}
		})
	}

	// Stdout write error must propagate as ExitUpstream (1).
	var stderr bytes.Buffer
	app := &App{Version: "0.1.0", Client: client, Stdout: failingWriter{}, Stderr: &stderr}
	if code := app.Run(context.Background(), []string{"systems"}); code != ExitUpstream {
		t.Fatalf("expected ExitUpstream on stdout write failure, got %d", code)
	}
}
