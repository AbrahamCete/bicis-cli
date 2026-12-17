package bicis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRegistryIntegrity(t *testing.T) {
	all := AllSystems()
	if len(all) != 25 {
		t.Fatalf("expected 25 Spanish public bike-sharing systems, got %d", len(all))
	}
	seenID := make(map[string]bool)
	seenGBFS := make(map[string]bool)
	for _, s := range all {
		if s.ID == "" || s.Name == "" || s.City == "" || s.Region == "" {
			t.Fatalf("incomplete registry entry: %+v", s)
		}
		if s.ID == "bicing" || s.GBFSSystemID == "bike_barcelona" {
			t.Fatalf("Barcelona Bicing must not be in registry (issue #267)")
		}
		if seenID[s.ID] {
			t.Fatalf("duplicate registry ID %q", s.ID)
		}
		seenID[s.ID] = true
		if seenGBFS[s.GBFSSystemID] {
			t.Fatalf("duplicate GBFS system ID %q", s.GBFSSystemID)
		}
		seenGBFS[s.GBFSSystemID] = true
		if !strings.HasPrefix(s.DiscoveryURL, "https://") {
			t.Fatalf("system %s discovery URL must use https: %q", s.ID, s.DiscoveryURL)
		}
		if len(s.AllowedHosts) == 0 {
			t.Fatalf("system %s missing AllowedHosts", s.ID)
		}
		if err := ValidateSpainCoords(s.CenterLat, s.CenterLon); err != nil {
			t.Fatalf("system %s has invalid Spain center coords: %v", s.ID, err)
		}
		if s.GBFSVersion != "2.3" && s.GBFSVersion != "3.0" {
			t.Fatalf("system %s has unexpected GBFSVersion %q", s.ID, s.GBFSVersion)
		}
	}
}

func TestResolveSystem(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantID   string
		wantCode string
		wantVal  bool
	}{
		{name: "canonical id", input: "bicimad", wantID: "bicimad"},
		{name: "case insensitive gbfs id", input: "BIKI_VALLADOLID", wantID: "biki"},
		{name: "alias city", input: "Valencia", wantID: "valenbisi"},
		{name: "accent insensitive", input: "A Coruna", wantID: "bicicoruna"},
		{name: "sitycleta alias", input: "Sítycleta", wantID: "moxsi"},
		{name: "bicing excluded explicitly", input: "bicing", wantCode: "not_found"},
		{name: "unknown system", input: "nonexistent", wantCode: "not_found"},
		{name: "ambiguous city", input: "Bilbao / Bizkaia", wantCode: "ambiguous"},
		{name: "blank system", input: "   ", wantVal: true},
		{name: "control chars", input: "bicimad\x00", wantVal: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sys, err := ResolveSystem(tt.input)
			if tt.wantVal {
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("expected ValidationError, got %v", err)
				}
				return
			}
			if tt.wantCode != "" {
				var nfe *NotFoundError
				if !errors.As(err, &nfe) {
					t.Fatalf("expected NotFoundError, got %v", err)
				}
				if nfe.ErrorCode() != tt.wantCode {
					t.Fatalf("ErrorCode() = %q, want %q (msg=%q)", nfe.ErrorCode(), tt.wantCode, nfe.Message)
				}
				if tt.input == "bicing" && !strings.Contains(nfe.Message, "#267") {
					t.Fatalf("expected issue #267 explanation for bicing, got %q", nfe.Message)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if sys.ID != tt.wantID {
				t.Fatalf("got ID %q, want %q", sys.ID, tt.wantID)
			}
		})
	}
}

func TestListSystemsFilters(t *testing.T) {
	all, err := ListSystems(SystemFilter{})
	if err != nil {
		t.Fatalf("ListSystems all: %v", err)
	}
	if all.Count != 25 || all.TotalRegistry != 25 {
		t.Fatalf("got count=%d total=%d, want 25/25", all.Count, all.TotalRegistry)
	}

	v3, err := ListSystems(SystemFilter{Version: "3.0"})
	if err != nil {
		t.Fatalf("ListSystems v3: %v", err)
	}
	if v3.Count == 0 || v3.Count >= 25 {
		t.Fatalf("expected subset of v3.0 systems, got %d", v3.Count)
	}
	for _, s := range v3.Systems {
		if s.GBFSVersion != "3.0" {
			t.Fatalf("unexpected version %q in v3.0 filter", s.GBFSVersion)
		}
	}

	pv, err := ListSystems(SystemFilter{Region: "pais vasco"})
	if err != nil {
		t.Fatalf("ListSystems region: %v", err)
	}
	if pv.Count < 4 {
		t.Fatalf("expected >=4 Basque Country systems, got %d", pv.Count)
	}

	if _, err := ListSystems(SystemFilter{Version: "1.0"}); err == nil {
		t.Fatal("expected ValidationError for unsupported version 1.0")
	}
}

func TestValidateLoopbackBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{name: "valid ipv4", raw: "http://127.0.0.1:8080/", want: "http://127.0.0.1:8080"},
		{name: "canonicalize uppercase localhost", raw: "HTTP://LOCALHOST:9000", want: "http://localhost:9000"},
		{name: "valid ipv6", raw: "http://[::1]:8080", want: "http://[::1]:8080"},
		{name: "empty", raw: "", wantErr: true},
		{name: "whitespace", raw: "   \t ", wantErr: true},
		{name: "non-loopback", raw: "https://example.com", wantErr: true},
		{name: "credentials", raw: "http://user:pass@127.0.0.1:8080", wantErr: true},
		{name: "query", raw: "http://127.0.0.1:8080?x=1", wantErr: true},
		{name: "force query", raw: "http://127.0.0.1:8080?", wantErr: true},
		{name: "fragment", raw: "http://127.0.0.1:8080#frag", wantErr: true},
		{name: "empty port", raw: "http://127.0.0.1:", wantErr: true},
		{name: "unbracketed ipv6", raw: "http://::1:8080", wantErr: true},
		{name: "control char", raw: "http://127.0.0.1:8080\n", wantErr: true},
		{name: "ftp scheme", raw: "ftp://127.0.0.1:21", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateLoopbackBaseURL(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %q", tt.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tt.raw, err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestValidateSpainCoords(t *testing.T) {
	tests := []struct {
		name     string
		lat, lon float64
		wantErr  bool
		wantHint bool
	}{
		{name: "Madrid", lat: 40.4168, lon: -3.7038},
		{name: "Las Palmas", lat: 28.1235, lon: -15.4363},
		{name: "Palma", lat: 39.5696, lon: 2.6502},
		{name: "Swapped Madrid", lat: -3.7038, lon: 40.4168, wantErr: true, wantHint: true},
		{name: "Swapped Barcelona", lat: 2.1734, lon: 41.3851, wantErr: true, wantHint: true},
		{name: "London outside Spain", lat: 51.5074, lon: -0.1278, wantErr: true},
		{name: "NaN", lat: math.NaN(), lon: -3.7, wantErr: true},
		{name: "Out of WGS84", lat: 95, lon: 0, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateSpainCoords(tt.lat, tt.lon)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error")
				}
				if tt.wantHint && !strings.Contains(err.Error(), "swapped") {
					t.Fatalf("expected swapped hint, got %q", err.Error())
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func newMockGBFSServer(t *testing.T) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "bicis-cli/") {
			t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
		}
		origin := "http://" + r.Host
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		// GBFS v2.3 fixture (ambici)
		case "/ambici/gbfs.json":
			fmt.Fprintf(w, `{
				"last_updated": 1700000100,
				"ttl": 60,
				"version": "2.3",
				"data": {
					"ca": {"feeds": [{"name": "station_information", "url": "%s/ambici/ca/info.json"}, {"name": "station_status", "url": "%s/ambici/ca/status.json"}]},
					"es": {"feeds": [{"name": "station_information", "url": "%s/ambici/es/info.json"}, {"name": "station_status", "url": "%s/ambici/es/status.json"}]}
				}
			}`, origin, origin, origin, origin)
		case "/ambici/es/info.json":
			fmt.Fprint(w, `{
				"last_updated": 1700000100,
				"ttl": 60,
				"version": "2.3",
				"data": {"stations": [
					{"station_id": "101", "name": "AMB - Diagonal I", "short_name": "34871", "lat": 41.3865, "lon": 2.1165, "capacity": 18, "is_virtual_station": 0},
					{"station_id": "102", "name": "AMB - Cornellà Centre", "lat": 41.3560, "lon": 2.0710, "capacity": 20, "is_virtual_station": 1},
					{"station_id": "103", "name": "AMB - Sin Estado", "lat": 41.3600, "lon": 2.0800}
				]}
			}`)
		case "/ambici/es/status.json":
			fmt.Fprint(w, `{
				"last_updated": 1700000120,
				"ttl": 60,
				"version": "2.3",
				"data": {"stations": [
					{"station_id": "101", "num_bikes_available": 8, "num_docks_available": 10, "is_installed": 1, "is_renting": 1, "is_returning": 1, "last_reported": 1700000110, "vehicle_types_available": [{"vehicle_type_id": "204", "count": 8}]},
					{"station_id": "102", "num_bikes_available": null, "num_docks_available": 0, "is_installed": 1, "is_renting": 0, "is_returning": 1, "last_reported": 0}
				]}
			}`)

		// GBFS v3.0 fixture (bicimad)
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{
				"last_updated": "2026-12-17T19:00:00Z",
				"ttl": 15,
				"version": "3.0",
				"data": {"feeds": [
					{"name": "station_information", "url": "%s/bicimad/info"},
					{"name": "station_status", "url": "%s/bicimad/status"}
				]}
			}`, origin, origin)
		case "/bicimad/info":
			fmt.Fprint(w, `{
				"last_updated": "2026-12-17T19:00:01Z",
				"ttl": 15,
				"version": "3.0",
				"data": {"stations": [
					{"station_id": "1406", "name": [{"text": "2 - Metro Callao EN", "language": "en"}, {"text": "2 - Metro Callao", "language": "es"}], "short_name": [{"text": "2", "language": "es"}], "address": "Calle Miguel Moya, 1", "lat": 40.4204, "lon": -3.70569, "capacity": 47, "is_charging_station": true},
					{"station_id": "1407", "name": [{"text": "1 - Puerta del Sol", "language": "es"}], "address": "Puerta del Sol, 1", "lat": 40.4169, "lon": -3.7035, "capacity": 24, "is_charging_station": true},
					{"station_id": "9999", "name": [{"text": "Null Island Dummy", "language": "es"}], "lat": 0.0, "lon": 0.0, "capacity": 10}
				]}
			}`)
		case "/bicimad/status":
			fmt.Fprint(w, `{
				"last_updated": "2026-12-17T19:00:02.500Z",
				"ttl": 5,
				"version": "3.0",
				"data": {"stations": [
					{"station_id": "1406", "num_vehicles_available": 10, "num_vehicles_disabled": 1, "num_docks_available": 16, "num_docks_disabled": 0, "is_installed": true, "is_renting": true, "is_returning": true, "last_reported": "2026-12-17T18:59:30.408Z", "vehicle_types_available": [{"vehicle_type_id": "EFIT", "count": 10}]},
					{"station_id": "1407", "num_vehicles_available": 3, "num_vehicles_disabled": 0, "num_docks_available": 21, "num_docks_disabled": 0, "is_installed": true, "is_renting": true, "is_returning": true, "last_reported": "2026-12-17T18:59:55Z"},
					{"station_id": "9999", "num_vehicles_available": 5, "num_docks_available": 5, "is_installed": true, "is_renting": true, "is_returning": true}
				]}
			}`)

		// Second Madrid-area system (bibo) returning 503 for partial-failure nearby test
		case "/bibo/gbfs.json":
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"maintenance"}`))

		case "/bicinrivas/gbfs.json":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"maintenance"}`))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	return srv
}

func TestClientGBFSv23NormalizationAndHonesty(t *testing.T) {
	srv := newMockGBFSServer(t)
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.Stations(context.Background(), "ambici", StationsOptions{Sort: "name", Limit: 50})
	if err != nil {
		t.Fatalf("Stations(ambici) failed: %v", err)
	}
	if res.Feed.GBFSVersion != "2.3" {
		t.Fatalf("GBFSVersion = %q, want 2.3", res.Feed.GBFSVersion)
	}
	if res.TotalStations != 3 {
		t.Fatalf("TotalStations = %d, want 3", res.TotalStations)
	}
	if len(res.Warnings) == 0 {
		t.Fatalf("expected warning for station 103 missing status")
	}

	byID := map[string]Station{}
	for _, st := range res.Stations {
		byID[st.StationID] = st
	}
	s101 := byID["101"]
	if s101.BikesAvailable == nil || *s101.BikesAvailable != 8 {
		t.Fatalf("s101 bikes = %v, want 8", s101.BikesAvailable)
	}
	if s101.IsRenting == nil || !*s101.IsRenting {
		t.Fatalf("s101 is_renting = %v, want true (from int 1)", s101.IsRenting)
	}
	if s101.IsVirtual == nil || *s101.IsVirtual {
		t.Fatalf("s101 is_virtual = %v, want false (from int 0)", s101.IsVirtual)
	}
	if s101.LastReported != "2023-11-14T22:15:10Z" {
		t.Fatalf("s101 last_reported = %q, want 2023-11-14T22:15:10Z", s101.LastReported)
	}

	// Station 102 has null num_bikes_available -> MUST stay nil (never fabricated 0!), last_reported=0 -> omitted!
	s102 := byID["102"]
	if s102.BikesAvailable != nil {
		t.Fatalf("s102 bikes must be nil when null upstream, got %d", *s102.BikesAvailable)
	}
	if s102.DocksAvailable == nil || *s102.DocksAvailable != 0 {
		t.Fatalf("s102 docks = %v, want explicit 0", s102.DocksAvailable)
	}
	if s102.IsRenting == nil || *s102.IsRenting {
		t.Fatalf("s102 is_renting = %v, want false (from int 0)", s102.IsRenting)
	}
	if s102.LastReported != "" {
		t.Fatalf("s102 last_reported=0 should be omitted, got %q", s102.LastReported)
	}

	// Filtering with --min-bikes must warn about missing counts on 102 and 103!
	min1 := 1
	filtered, err := c.Stations(context.Background(), "ambici", StationsOptions{MinBikes: &min1, Limit: 50})
	if err != nil {
		t.Fatalf("Stations minBikes failed: %v", err)
	}
	if filtered.Count != 1 || filtered.Stations[0].StationID != "101" {
		t.Fatalf("expected only station 101, got %+v", filtered.Stations)
	}
	foundWarn := false
	for _, w := range filtered.Warnings {
		if strings.Contains(w, "bikes_available") {
			foundWarn = true
		}
	}
	if !foundWarn {
		t.Fatalf("expected missing bikes_available warning, got %v", filtered.Warnings)
	}
}

func TestClientGBFSv30StationsStatusSummaryAndNearby(t *testing.T) {
	srv := newMockGBFSServer(t)
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))

	// 1. Stations v3.0
	res, err := c.Stations(context.Background(), "bicimad", StationsOptions{Sort: "bikes", Limit: 10})
	if err != nil {
		t.Fatalf("Stations(bicimad) failed: %v", err)
	}
	if res.Feed.GBFSVersion != "3.0" || res.Count != 3 {
		t.Fatalf("unexpected v3.0 stations result: ver=%s count=%d", res.Feed.GBFSVersion, res.Count)
	}
	if res.Stations[0].StationID != "1406" || res.Stations[0].Name != "2 - Metro Callao" {
		t.Fatalf("expected Spanish localized name and bikes desc sort, got %+v", res.Stations[0])
	}
	if res.Stations[0].LastReported != "2026-12-17T18:59:30Z" {
		t.Fatalf("unexpected normalized RFC3339 timestamp: %q", res.Stations[0].LastReported)
	}

	// 2. StationStatus
	stRes, err := c.StationStatus(context.Background(), "madrid", "1407")
	if err != nil {
		t.Fatalf("StationStatus(1407) failed: %v", err)
	}
	if stRes.Station.Name != "1 - Puerta del Sol" || *stRes.Station.BikesAvailable != 3 {
		t.Fatalf("unexpected StationStatus: %+v", stRes.Station)
	}
	if _, err := c.StationStatus(context.Background(), "bicimad", "does-not-exist"); err == nil {
		t.Fatal("expected NotFoundError for missing station")
	} else {
		var nfe *NotFoundError
		if !errors.As(err, &nfe) {
			t.Fatalf("expected NotFoundError, got %T", err)
		}
	}

	// 3. Summary
	sum, err := c.Summary(context.Background(), "bicimad")
	if err != nil {
		t.Fatalf("Summary(bicimad) failed: %v", err)
	}
	if sum.TotalStations != 3 || sum.TotalBikesAvailable == nil || *sum.TotalBikesAvailable != 18 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	if sum.TotalDocksAvailable == nil || *sum.TotalDocksAvailable != 42 {
		t.Fatalf("unexpected docks total: %+v", sum.TotalDocksAvailable)
	}

	// 4. Nearby (Puerta del Sol: 40.4168, -3.7038) — queries bicimad + bibo + bicinrivas,
	// skips Null Island 9999 with warning, reports bibo/bicinrivas failures in warnings!
	near, err := c.Nearby(context.Background(), 40.4168, -3.7038, NearbyOptions{RadiusKm: 2.0, Limit: 5})
	if err != nil {
		t.Fatalf("Nearby failed: %v", err)
	}
	if near.SystemsSucceeded != 1 || near.SystemsFailed < 1 {
		t.Fatalf("expected partial success/failure reporting, got succeeded=%d failed=%d", near.SystemsSucceeded, near.SystemsFailed)
	}
	if near.Count != 2 || near.Stations[0].StationID != "1407" || near.Stations[1].StationID != "1406" {
		t.Fatalf("expected Sol (1407) then Callao (1406), got %+v", near.Stations)
	}
	if near.Stations[0].DistanceM > 50 {
		t.Fatalf("expected Sol within 50m, got %dm", near.Stations[0].DistanceM)
	}
	hasNullIslandWarn := false
	hasPartialFailWarn := false
	for _, w := range near.Warnings {
		if strings.Contains(w, "out-of-Spain") {
			hasNullIslandWarn = true
		}
		if strings.Contains(w, "failed:") {
			hasPartialFailWarn = true
		}
	}
	if !hasNullIslandWarn || !hasPartialFailWarn {
		t.Fatalf("expected both Null Island and per-system failure warnings, got %v", near.Warnings)
	}
}

func TestSSRFOriginGuardAndRedirects(t *testing.T) {
	t.Run("discovery feed pointing to external host blocked", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"version":"3.0",
				"data":{"feeds":[
					{"name":"station_information","url":"https://evil.example.com/info.json"},
					{"name":"station_status","url":"https://evil.example.com/status.json"}
				]}
			}`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Stations(context.Background(), "bicimad", StationsOptions{Limit: 10})
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError blocking external feed host, got %v", err)
		}
		if strings.Contains(ue.Message, "evil.example.com") {
			t.Fatalf("error message must not leak raw upstream host: %q", ue.Message)
		}
	})

	t.Run("cross-origin redirect blocked without leaking target URL", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://attacker.invalid/secret", http.StatusFound)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Summary(context.Background(), "bicimad")
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError on cross-origin redirect, got %v", err)
		}
		if strings.Contains(ue.Message, "attacker.invalid") {
			t.Fatalf("error message leaked redirect target: %q", ue.Message)
		}
	})

	t.Run("production origin policy blocks http downgrade and foreign hosts", func(t *testing.T) {
		c := NewClient()
		sys, _ := ResolveSystem("bicimad")
		_, pol, err := c.systemEndpointAndPolicy(sys)
		if err != nil {
			t.Fatalf("systemEndpointAndPolicy: %v", err)
		}
		if _, err := pol.validateURL("http://madrid.publicbikesystem.net/customer/gbfs/v3.0/station_status", "station_status"); err == nil {
			t.Fatal("expected http downgrade to be blocked")
		}
		if _, err := pol.validateURL("https://other.publicbikesystem.net/station_status", "station_status"); err == nil {
			t.Fatal("expected foreign host to be blocked")
		}
		if _, err := pol.validateURL("https://madrid.publicbikesystem.net/customer/gbfs/v3.0/station_status", "station_status"); err != nil {
			t.Fatalf("expected exact verified origin to pass, got %v", err)
		}
	})
}

func TestHTTPResilienceRetryAndStrictJSON(t *testing.T) {
	t.Run("429 classified immediately with zero retries", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Retry-After", "10")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Summary(context.Background(), "bicimad")
		var ue *UpstreamError
		if !errors.As(err, &ue) || !ue.Blocked || ue.StatusCode != 429 {
			t.Fatalf("expected blocked 429 UpstreamError, got %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 attempt on 429, got %d", hits.Load())
		}
	})

	t.Run("503 with short Retry-After retries once and succeeds", func(t *testing.T) {
		var discHits atomic.Int32
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/bicimad/gbfs.json" {
				if discHits.Add(1) == 1 {
					w.Header().Set("Retry-After", "0")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
				return
			}
			_, _ = w.Write([]byte(`{"version":"3.0","data":{"stations":[]}}`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		sum, err := c.Summary(context.Background(), "bicimad")
		if err != nil {
			t.Fatalf("expected retry to succeed, got %v", err)
		}
		if discHits.Load() != 2 {
			t.Fatalf("expected 2 discovery attempts, got %d", discHits.Load())
		}
		if sum.TotalBikesAvailable != nil || sum.TotalDocksAvailable != nil {
			t.Fatalf("empty system must omit total_bikes_available/total_docks_available, got %+v", sum)
		}
	})

	t.Run("duplicate keys and unpaired surrogates rejected", func(t *testing.T) {
		cases := []struct {
			name     string
			wantSub  string
			makeBody func(origin string) string
		}{
			{
				name:    "duplicate key in valid discovery",
				wantSub: "duplicate",
				makeBody: func(origin string) string {
					return fmt.Sprintf(`{"version":"3.0","version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, origin, origin)
				},
			},
			{
				name:    "unpaired surrogate in valid discovery",
				wantSub: "surrogate",
				makeBody: func(origin string) string {
					return fmt.Sprintf(`{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i?x=\uD800"},{"name":"station_status","url":"%s/s"}]}}`, origin, origin)
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var hits atomic.Int32
				var srv *httptest.Server
				srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					_, _ = w.Write([]byte(tc.makeBody(srv.URL)))
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				_, err := c.Summary(context.Background(), "bicimad")
				var ue *UpstreamError
				if !errors.As(err, &ue) {
					t.Fatalf("expected UpstreamError, got %v", err)
				}
				if !strings.Contains(strings.ToLower(ue.Message), tc.wantSub) {
					t.Fatalf("expected error containing %q, got %q", tc.wantSub, ue.Message)
				}
				if hits.Load() != 1 {
					t.Fatalf("expected exactly 1 attempt, got %d", hits.Load())
				}
			})
		}
	})

	t.Run("mixed-case LOCALHOST bypasses HTTP_PROXY", func(t *testing.T) {
		var proxyHits atomic.Int32
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyHits.Add(1)
			w.WriteHeader(http.StatusBadGateway)
		}))
		defer proxySrv.Close()
		t.Setenv("HTTP_PROXY", proxySrv.URL)
		t.Setenv("HTTPS_PROXY", proxySrv.URL)
		t.Setenv("NO_PROXY", "")

		srv := newMockGBFSServer(t)
		defer srv.Close()
		mixedURL := strings.Replace(srv.URL, "127.0.0.1", "LOCALHOST", 1)

		c := NewClient(WithBaseURL(mixedURL), WithRetryDelay(0))
		res, err := c.Stations(context.Background(), "bicimad", StationsOptions{Limit: 10})
		if err != nil {
			t.Fatalf("expected LOCALHOST request to succeed without proxy, got %v", err)
		}
		if res.Count != 3 || proxyHits.Load() != 0 {
			t.Fatalf("unexpected count=%d proxyHits=%d", res.Count, proxyHits.Load())
		}
	})
}

func TestNearbyAllCandidateSystemsFailReturnsUpstreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	_, err := c.Nearby(context.Background(), 40.4168, -3.7038, NearbyOptions{RadiusKm: 1.0, Limit: 5})
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("expected UpstreamError when all candidates fail, got %v", err)
	}
}

func TestLiveSpanishGBFSFeeds(t *testing.T) {
	if os.Getenv("BICIS_LIVE") != "1" {
		t.Skip("set BICIS_LIVE=1 to run live GBFS integration tests")
	}

	c := NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	// 1. Live GBFS v2.3 system (AMBici - metropolitan Barcelona)
	t.Run("GBFS v2.3 AMBici", func(t *testing.T) {
		sum, err := c.Summary(ctx, "ambici")
		if err != nil {
			t.Fatalf("live Summary(ambici) failed: %v", err)
		}
		if sum.Feed.GBFSVersion != "2.3" {
			t.Fatalf("expected AMBici GBFSVersion 2.3, got %q", sum.Feed.GBFSVersion)
		}
		if sum.TotalStations < 100 || sum.TotalBikesAvailable == nil || sum.TotalDocksAvailable == nil {
			t.Fatalf("unexpected live AMBici summary: %+v", sum)
		}
		t.Logf("AMBici live: version=%s stations=%d bikes=%d usable_bikes=%v docks=%d updated=%s",
			sum.Feed.GBFSVersion, sum.TotalStations, *sum.TotalBikesAvailable, sum.UsableBikesAvailable, *sum.TotalDocksAvailable, sum.Feed.StationStatusUpdated)
	})

	// 2. Live GBFS v3.0 system (BiciMAD - Madrid)
	t.Run("GBFS v3.0 BiciMAD", func(t *testing.T) {
		res, err := c.Stations(ctx, "bicimad", StationsOptions{Sort: "bikes", Limit: 5})
		if err != nil {
			t.Fatalf("live Stations(bicimad) failed: %v", err)
		}
		if res.Feed.GBFSVersion != "3.0" {
			t.Fatalf("expected BiciMAD GBFSVersion 3.0, got %q", res.Feed.GBFSVersion)
		}
		if res.TotalStations < 500 || res.Count != 5 {
			t.Fatalf("unexpected live BiciMAD result: total=%d count=%d", res.TotalStations, res.Count)
		}
		st, err := c.StationStatus(ctx, "bicimad", res.Stations[0].StationID)
		if err != nil {
			t.Fatalf("live StationStatus(bicimad, %s) failed: %v", res.Stations[0].StationID, err)
		}
		b, _ := json.Marshal(st.Station)
		t.Logf("BiciMAD live top station: %s", string(b))
	})

	// 3. Live GBFS v3.0 system (Valenbisi - Valencia, Cyclocity)
	t.Run("GBFS v3.0 Valenbisi", func(t *testing.T) {
		sum, err := c.Summary(ctx, "valenbisi")
		if err != nil {
			t.Fatalf("live Summary(valenbisi) failed: %v", err)
		}
		if sum.Feed.GBFSVersion != "3.0" {
			t.Fatalf("expected Valenbisi GBFSVersion 3.0, got %q", sum.Feed.GBFSVersion)
		}
		if sum.TotalStations < 200 || sum.TotalBikesAvailable == nil || sum.TotalDocksAvailable == nil {
			t.Fatalf("unexpected live Valenbisi summary: %+v", sum)
		}
		t.Logf("Valenbisi live: version=%s stations=%d bikes=%d docks=%d status_ttl=%v",
			sum.Feed.GBFSVersion, sum.TotalStations, *sum.TotalBikesAvailable, *sum.TotalDocksAvailable, sum.Feed.StationStatusTTL)
	})

	// 4. Live GBFS v3.0 system (MugiBIKE - Vitoria-Gasteiz, Fifteen)
	t.Run("GBFS v3.0 MugiBIKE", func(t *testing.T) {
		sum, err := c.Summary(ctx, "mugibike")
		if err != nil {
			t.Fatalf("live Summary(mugibike) failed: %v", err)
		}
		if sum.Feed.GBFSVersion != "3.0" {
			t.Fatalf("expected MugiBIKE GBFSVersion 3.0, got %q", sum.Feed.GBFSVersion)
		}
		if sum.TotalStations < 5 {
			t.Fatalf("unexpected live MugiBIKE summary: %+v", sum)
		}
		t.Logf("MugiBIKE live: version=%s stations=%d", sum.Feed.GBFSVersion, sum.TotalStations)
	})

	// 5. Live Nearby around Puerta del Sol, Madrid
	t.Run("Live Nearby Madrid", func(t *testing.T) {
		near, err := c.Nearby(ctx, 40.4168, -3.7038, NearbyOptions{RadiusKm: 0.6, Limit: 5})
		if err != nil {
			t.Fatalf("live Nearby Madrid failed: %v", err)
		}
		if near.Count == 0 {
			t.Fatalf("expected nearby stations near Puerta del Sol")
		}
		if len(near.SystemFeeds) == 0 {
			t.Fatalf("expected per-system freshness metadata in live Nearby result")
		}
		t.Logf("Nearby Sol: count=%d closest=%s (%dm)", near.Count, near.Stations[0].Name, near.Stations[0].DistanceM)
	})
}
