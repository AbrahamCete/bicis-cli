package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	if sysRes.Count != 26 {
		t.Fatalf("expected 26 systems, got %d", sysRes.Count)
	}
	foundBicing := false
	for _, s := range sysRes.Systems {
		if s.ID == "bicing" {
			foundBicing = true
			break
		}
	}
	if !foundBicing {
		t.Fatal("expected bicis systems to include Bicing")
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
		{name: "unknown system exit 3", args: []string{"summary", "--system", "nonexistent"}, wantExit: ExitNotFound, wantText: "not_found"},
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

func TestCLIRemediationFormattingFlagsAndCancellation(t *testing.T) {
	var hits atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","ttl":3600,"last_updated":"2026-12-17T19:00:00Z","data":{"feeds":[
				{"name":"station_information","url":"%s/bicimad/info"},
				{"name":"station_status","url":"%s/bicimad/status"}
			]}}`, srv.URL, srv.URL)
		case "/bicimad/info":
			fmt.Fprint(w, `{"version":"3.0","ttl":600,"last_updated":"2026-12-17T18:55:00Z","data":{"stations":[
				{"station_id":"st_d4sl14_long_identifier_999","name":"Station Long ID","address":"Calle Mayor","lat":40.4169,"lon":-3.7035,"capacity":20},
				{"station_id":"null-island","name":"Zero Coords","lat":0.0,"lon":0.0}
			]}}`)
		case "/bicimad/status":
			fmt.Fprint(w, `{"version":"3.0","ttl":0,"last_updated":"2026-12-17T19:00:05Z","data":{"stations":[
				{"station_id":"st_d4sl14_long_identifier_999","num_vehicles_available":7,"num_docks_available":13,"is_installed":true,"is_renting":true,"is_returning":false,"last_reported":"2026-12-17T18:59:50Z"},
				{"station_id":"null-island","num_vehicles_available":2,"num_docks_available":4}
			]}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	t.Run("L4 repeated value flags across aliases rejected pre-IO", func(t *testing.T) {
		hits.Store(0)
		for _, args := range [][]string{
			{"nearby", "--lat", "oops", "-lat=40.41", "--lon", "-3.70"},
			{"stations", "--system", "bicimad", "--limit", "1.5", "--limit=1"},
		} {
			var stdout, stderr bytes.Buffer
			app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
			if code := app.Run(context.Background(), args); code != ExitUsage {
				t.Fatalf("args=%v: exit=%d, want %d (stderr=%s)", args, code, ExitUsage, stderr.String())
			}
		}
		if hits.Load() != 0 {
			t.Fatalf("repeated invalid flags must trigger 0 HTTP requests, got %d", hits.Load())
		}
	})

	t.Run("H1 H2 L3 stations human shows RETURNING, status TTL 0, override note, full station ID", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
		if code := app.Run(context.Background(), []string{"stations", "--system", "bicimad", "--human"}); code != ExitOK {
			t.Fatalf("stations --human exit=%d stderr=%s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "RETURNING") {
			t.Fatalf("expected RETURNING column in stations --human:\n%s", out)
		}
		if !strings.Contains(out, "st_d4sl14_long_identifier_999") {
			t.Fatalf("station_id must not be truncated in stations --human:\n%s", out)
		}
		if strings.Contains(out, "3600") {
			t.Fatalf("must not display discovery TTL 3600 paired with status timestamp:\n%s", out)
		}
		if !strings.Contains(out, "0 s") {
			t.Fatalf("must preserve status TTL 0 s:\n%s", out)
		}
		if !strings.Contains(strings.ToLower(out), "override") {
			t.Fatalf("expected local override indicator without exposing URL:\n%s", out)
		}
	})

	t.Run("H1 M1 L3 nearby human shows RETURNING, per-system freshness, station reported, full ID", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
		if code := app.Run(context.Background(), []string{"nearby", "--lat", "40.4169", "--lon", "-3.7035", "--system", "bicimad", "--human"}); code != ExitOK {
			t.Fatalf("nearby --human exit=%d stderr=%s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "RETURNING") {
			t.Fatalf("expected RETURNING column in nearby --human:\n%s", out)
		}
		if !strings.Contains(out, "st_d4sl14_long_identifier_999") {
			t.Fatalf("station_id must not be truncated in nearby --human:\n%s", out)
		}
		if !strings.Contains(out, "2026-12-17T19:00:05Z") || !strings.Contains(out, "2026-12-17T18:59:50Z") {
			t.Fatalf("expected both per-system status updated and station last_reported:\n%s", out)
		}
	})

	t.Run("H1 M5 summary human distinguishes usable vs physical and shows reporting coverage", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
		if code := app.Run(context.Background(), []string{"summary", "bicimad", "--human"}); code != ExitOK {
			t.Fatalf("summary --human exit=%d stderr=%s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(strings.ToLower(out), "usable") || !strings.Contains(strings.ToLower(out), "physical") {
			t.Fatalf("summary --human must distinguish usable vs physical availability:\n%s", out)
		}
		if !strings.Contains(out, "1/2") {
			t.Fatalf("summary --human must expose partial reporting coverage (1/2):\n%s", out)
		}
	})

	t.Run("M8 status human shows placeholder_zero coordinate status", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
		if code := app.Run(context.Background(), []string{"status", "--system", "bicimad", "--station", "null-island", "--human"}); code != ExitOK {
			t.Fatalf("status --human exit=%d stderr=%s", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "placeholder_zero") {
			t.Fatalf("expected placeholder_zero coordinate status in human output:\n%s", stdout.String())
		}
	})

	t.Run("M14 systems human shows access classification", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		app := &App{Version: "0.1.0", Client: client, Stdout: &stdout, Stderr: &stderr}
		if code := app.Run(context.Background(), []string{"systems", "--human"}); code != ExitOK {
			t.Fatalf("systems --human exit=%d stderr=%s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "ACCESS") || !strings.Contains(out, "demo") || !strings.Contains(out, "commercial") {
			t.Fatalf("expected ACCESS column with demo and commercial classifications in systems --human:\n%s", out)
		}
	})

	t.Run("M11 blocked stdout pipe stops promptly on context cancel", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pr.Close()
		defer pw.Close()

		ctx, cancel := context.WithCancel(context.Background())
		var stderr bytes.Buffer
		app := &App{Version: "0.1.0", Client: client, Stdout: pw, Stderr: &stderr}

		done := make(chan int, 1)
		go func() {
			done <- app.Run(ctx, []string{"systems"})
		}()

		time.Sleep(25 * time.Millisecond)
		cancel()

		select {
		case code := <-done:
			if code != ExitUpstream {
				t.Fatalf("expected ExitUpstream (1) on canceled blocked write, got %d (stderr=%s)", code, stderr.String())
			}
		case <-time.After(1 * time.Second):
			_ = pr.Close()
			t.Fatalf("App.Run hung on blocked stdout pipe after context cancel")
		}
	})
}
