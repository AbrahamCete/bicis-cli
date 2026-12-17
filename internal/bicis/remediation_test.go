package bicis

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonHTTPResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// H1: Closed stations (is_renting=false / is_returning=false) must not pass min-bikes / min-docks
// availability searches, unknown (null) flags must not be guessed, and Summary must separate
// physical inventory from usable availability.
func TestH1UsableVsPhysicalAvailability(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","ttl":60,"last_updated":"2026-12-17T19:00:00Z","data":{"feeds":[
				{"name":"station_information","url":"%s/bicimad/info"},
				{"name":"station_status","url":"%s/bicimad/status"}
			]}}`, srv.URL, srv.URL)
		case "/bicimad/info":
			fmt.Fprint(w, `{"version":"3.0","ttl":60,"last_updated":"2026-12-17T19:00:00Z","data":{"stations":[
				{"station_id":"open","name":"Open","lat":40.4168,"lon":-3.7038,"capacity":20},
				{"station_id":"no-rent","name":"No Rent","lat":40.4168,"lon":-3.7038,"capacity":20},
				{"station_id":"no-return","name":"No Return","lat":40.4168,"lon":-3.7038,"capacity":20},
				{"station_id":"unknown-flags","name":"Unknown Flags","lat":40.4168,"lon":-3.7038,"capacity":20}
			]}}`)
		case "/bicimad/status":
			fmt.Fprint(w, `{"version":"3.0","ttl":5,"last_updated":"2026-12-17T19:00:05Z","data":{"stations":[
				{"station_id":"open","num_vehicles_available":4,"num_docks_available":6,"is_installed":true,"is_renting":true,"is_returning":true},
				{"station_id":"no-rent","num_vehicles_available":20,"num_docks_available":2,"is_installed":true,"is_renting":false,"is_returning":true},
				{"station_id":"no-return","num_vehicles_available":3,"num_docks_available":23,"is_installed":true,"is_renting":true,"is_returning":false},
				{"station_id":"unknown-flags","num_vehicles_available":5,"num_docks_available":5,"is_installed":true,"is_renting":null,"is_returning":null}
			]}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	min1 := 1

	t.Run("nearby min_bikes excludes is_renting=false and warns on unknown", func(t *testing.T) {
		res, err := c.Nearby(context.Background(), 40.4168, -3.7038, NearbyOptions{
			RadiusKm: 1.0, System: "bicimad", MinBikes: &min1, Limit: 10,
		})
		if err != nil {
			t.Fatalf("Nearby min_bikes failed: %v", err)
		}
		gotIDs := map[string]bool{}
		for _, st := range res.Stations {
			gotIDs[st.StationID] = true
		}
		if gotIDs["no-rent"] {
			t.Fatalf("closed station 'no-rent' (is_renting=false) must be excluded from min_bikes search")
		}
		if !gotIDs["open"] || !gotIDs["no-return"] || !gotIDs["unknown-flags"] {
			t.Fatalf("expected open, no-return, and unknown-flags in min_bikes results, got %v", gotIDs)
		}
		warnJoined := strings.Join(res.Warnings, " | ")
		if !strings.Contains(warnJoined, "is_renting") {
			t.Fatalf("expected warnings about non-renting exclusion / unknown is_renting, got %v", res.Warnings)
		}
	})

	t.Run("nearby min_docks excludes is_returning=false and warns on unknown", func(t *testing.T) {
		res, err := c.Nearby(context.Background(), 40.4168, -3.7038, NearbyOptions{
			RadiusKm: 1.0, System: "bicimad", MinDocks: &min1, Limit: 10,
		})
		if err != nil {
			t.Fatalf("Nearby min_docks failed: %v", err)
		}
		gotIDs := map[string]bool{}
		for _, st := range res.Stations {
			gotIDs[st.StationID] = true
		}
		if gotIDs["no-return"] {
			t.Fatalf("closed station 'no-return' (is_returning=false) must be excluded from min_docks search")
		}
		if !gotIDs["open"] || !gotIDs["no-rent"] || !gotIDs["unknown-flags"] {
			t.Fatalf("expected open, no-rent, and unknown-flags in min_docks results, got %v", gotIDs)
		}
		warnJoined := strings.Join(res.Warnings, " | ")
		if !strings.Contains(warnJoined, "is_returning") {
			t.Fatalf("expected warnings about non-returning exclusion / unknown is_returning, got %v", res.Warnings)
		}
	})

	t.Run("summary separates physical totals from usable totals", func(t *testing.T) {
		sum, err := c.Summary(context.Background(), "bicimad")
		if err != nil {
			t.Fatalf("Summary failed: %v", err)
		}
		// Physical bikes: 4 + 20 + 3 + 5 = 32; usable bikes (confirmed renting): 4 + 3 = 7
		if sum.TotalBikesAvailable == nil || *sum.TotalBikesAvailable != 32 {
			t.Fatalf("TotalBikesAvailable = %v, want 32", sum.TotalBikesAvailable)
		}
		if sum.UsableBikesAvailable == nil || *sum.UsableBikesAvailable != 7 {
			t.Fatalf("UsableBikesAvailable = %v, want 7", sum.UsableBikesAvailable)
		}
		// Physical docks: 6 + 2 + 23 + 5 = 36; usable docks (confirmed returning): 6 + 2 = 8
		if sum.TotalDocksAvailable == nil || *sum.TotalDocksAvailable != 36 {
			t.Fatalf("TotalDocksAvailable = %v, want 36", sum.TotalDocksAvailable)
		}
		if sum.UsableDocksAvailable == nil || *sum.UsableDocksAvailable != 8 {
			t.Fatalf("UsableDocksAvailable = %v, want 8", sum.UsableDocksAvailable)
		}
		if sum.StationsReportingRenting != 3 || sum.StationsReportingReturning != 3 {
			t.Fatalf("reporting flags = (%d, %d), want (3, 3)", sum.StationsReportingRenting, sum.StationsReportingReturning)
		}
	})
}

// H2: Discovery, information, and status TTL/timestamps must remain separated; zero TTL preserved;
// missing status timestamp stays empty; BaseURLOverride flagged.
func TestH2SeparateFreshnessMetadataAndZeroTTL(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/valenbisi/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","ttl":3600,"last_updated":"2026-12-17T19:00:00Z","data":{"feeds":[
				{"name":"station_information","url":"%s/valenbisi/info"},
				{"name":"station_status","url":"%s/valenbisi/status"}
			]}}`, srv.URL, srv.URL)
		case "/valenbisi/info":
			fmt.Fprint(w, `{"version":"3.0","ttl":600,"last_updated":"2026-12-17T18:55:00Z","data":{"stations":[
				{"station_id":"1","name":"Estacion 1","lat":39.47,"lon":-0.37,"capacity":10}
			]}}`)
		case "/valenbisi/status":
			// Explicit 0 TTL and missing last_updated!
			fmt.Fprint(w, `{"version":"3.0","ttl":0,"data":{"stations":[
				{"station_id":"1","num_vehicles_available":4,"num_docks_available":6,"is_installed":true,"is_renting":true,"is_returning":true}
			]}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	sum, err := c.Summary(context.Background(), "valenbisi")
	if err != nil {
		t.Fatalf("Summary failed: %v", err)
	}
	if !sum.Feed.BaseURLOverride {
		t.Fatalf("expected BaseURLOverride=true under WithBaseURL")
	}
	if sum.Feed.DiscoveryTTL == nil || *sum.Feed.DiscoveryTTL != 3600 {
		t.Fatalf("DiscoveryTTL = %v, want 3600", sum.Feed.DiscoveryTTL)
	}
	if sum.Feed.StationInfoTTL == nil || *sum.Feed.StationInfoTTL != 600 {
		t.Fatalf("StationInfoTTL = %v, want 600", sum.Feed.StationInfoTTL)
	}
	if sum.Feed.StationStatusTTL == nil || *sum.Feed.StationStatusTTL != 0 {
		t.Fatalf("StationStatusTTL = %v, want 0", sum.Feed.StationStatusTTL)
	}
	if sum.Feed.TTL == nil || *sum.Feed.TTL != 0 {
		t.Fatalf("Feed.TTL must match status TTL (0), not discovery TTL (3600); got %v", sum.Feed.TTL)
	}
	if sum.Feed.StationStatusUpdated != "" || sum.Feed.LastUpdated != "" {
		t.Fatalf("missing status timestamp must remain empty (not fall back to discovery/info); got status=%q last=%q",
			sum.Feed.StationStatusUpdated, sum.Feed.LastUpdated)
	}
}

// H3: Shared-host origins (gbfs.nextbike.net, api.cyclocity.fr, gbfs.partners.fifteen.eu) must enforce
// tenant path prefixes on discovery URLs and redirects while preserving legitimate language paths.
func TestH3SharedOriginTenantIsolation(t *testing.T) {
	t.Run("nextbike cross-city discovery substitution blocked", func(t *testing.T) {
		var hits atomic.Int32
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			hits.Add(1)
			if r.URL.String() == "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bs/gbfs.json" {
				// Maliciously or mistakenly returns Bibo (nextbike_by) feeds for AMBici (nextbike_bs)!
				return jsonHTTPResponse(200, `{
					"version":"2.3","last_updated":1700000100,"ttl":60,
					"data":{"es":{"feeds":[
						{"name":"station_information","url":"https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_by/es/station_information.json"},
						{"name":"station_status","url":"https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_by/es/station_status.json"}
					]}}
				}`), nil
			}
			return jsonHTTPResponse(500, `{}`), nil
		})
		c := NewClient(WithHTTPClient(&http.Client{Transport: rt}), WithRetryDelay(0))
		_, err := c.Summary(context.Background(), "ambici")
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError rejecting cross-city feed substitution, got %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 hit (discovery only, cross-city feeds never fetched), got %d", hits.Load())
		}
	})

	t.Run("cyclocity cross-contract redirect blocked", func(t *testing.T) {
		var hits atomic.Int32
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			hits.Add(1)
			if r.URL.Path == "/contracts/valence/gbfs/v3/gbfs.json" {
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://api.cyclocity.fr/contracts/seville/gbfs/v3/gbfs.json"}},
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			}
			return jsonHTTPResponse(200, `{}`), nil
		})
		c := NewClient(WithHTTPClient(&http.Client{Transport: rt}), WithRetryDelay(0))
		_, err := c.Summary(context.Background(), "valenbisi")
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError rejecting cross-contract redirect, got %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("cross-contract redirect target must never be fetched; hits=%d", hits.Load())
		}
	})

	t.Run("path traversal and legitimate language paths", func(t *testing.T) {
		c := NewClient()
		sys, err := ResolveSystem("ambici")
		if err != nil {
			t.Fatalf("ResolveSystem(ambici): %v", err)
		}
		_, pol, err := c.systemEndpointAndPolicy(sys)
		if err != nil {
			t.Fatalf("systemEndpointAndPolicy: %v", err)
		}
		if _, err := pol.validateURL("https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bs/ca/station_status.json", "station_status"); err != nil {
			t.Fatalf("legitimate language path /ca/ must be allowed: %v", err)
		}
		if _, err := pol.validateURL("https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bs/../nextbike_by/es/station_status.json", "station_status"); err == nil {
			t.Fatalf("dot-segment tenant escape must be blocked")
		}
		if _, err := pol.validateURL("https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bs/%2e%2e/nextbike_by/es/station_status.json", "station_status"); err == nil {
			t.Fatalf("percent-encoded traversal must be blocked")
		}
	})
}

// M1: Nearby results must carry per-system freshness keyed for every succeeded system, even with zero matches.
func TestM1NearbyPerSystemFreshness(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","ttl":60,"last_updated":"2026-12-17T19:00:00Z","data":{"feeds":[
				{"name":"station_information","url":"%s/bicimad/info"},
				{"name":"station_status","url":"%s/bicimad/status"}
			]}}`, srv.URL, srv.URL)
		case "/bicimad/info":
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[
				{"station_id":"far","name":"Far Station","lat":40.5000,"lon":-3.7000}
			]}}`)
		case "/bicimad/status":
			fmt.Fprint(w, `{"version":"3.0","ttl":0,"last_updated":"2026-12-17T19:05:00Z","data":{"stations":[
				{"station_id":"far","num_vehicles_available":5,"num_docks_available":5,"is_installed":true,"is_renting":true,"is_returning":true}
			]}}`)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.Nearby(context.Background(), 40.4168, -3.7038, NearbyOptions{RadiusKm: 0.5, Limit: 5})
	if err != nil {
		t.Fatalf("Nearby failed: %v", err)
	}
	if res.Count != 0 {
		t.Fatalf("expected 0 matching stations, got %d", res.Count)
	}
	sf, ok := res.SystemFeeds["bicimad"]
	if !ok {
		t.Fatalf("expected SystemFeeds[bicimad] even with 0 matches, got %+v", res.SystemFeeds)
	}
	if sf.StationStatusUpdated != "2026-12-17T19:05:00Z" {
		t.Fatalf("StationStatusUpdated = %q, want 2026-12-17T19:05:00Z", sf.StationStatusUpdated)
	}
	if sf.StationStatusTTL == nil || *sf.StationStatusTTL != 0 {
		t.Fatalf("StationStatusTTL = %v, want 0", sf.StationStatusTTL)
	}
	if _, failedPresent := res.SystemFeeds["bibo"]; failedPresent {
		t.Fatalf("failed system must not appear in SystemFeeds")
	}
}

// M2: Case variants must not override canonical nulls or fabricate values.
func TestM2CaseVariantDoesNotOverrideCanonicalNull(t *testing.T) {
	cases := []struct {
		name   string
		status string
	}{
		{
			name:   "canonical null before uppercase",
			status: `{"version":"3.0","data":{"stations":[{"station_id":"1","num_vehicles_available":null,"NUM_VEHICLES_AVAILABLE":0,"is_renting":null,"IS_RENTING":true}]}}`,
		},
		{
			name:   "uppercase before canonical null",
			status: `{"version":"3.0","data":{"stations":[{"station_id":"1","NUM_VEHICLES_AVAILABLE":0,"num_vehicles_available":null,"IS_RENTING":true,"is_renting":null}]}}`,
		},
		{
			name:   "uppercase only",
			status: `{"version":"3.0","data":{"stations":[{"station_id":"1","NUM_VEHICLES_AVAILABLE":7,"IS_RENTING":true}]}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			feed, err := decodeStationStatus([]byte(tc.status), "3.0")
			if err != nil {
				t.Fatalf("decodeStationStatus failed: %v", err)
			}
			st, ok := feed.ByID["1"]
			if !ok {
				t.Fatalf("station 1 missing")
			}
			if st.BikesAvailable != nil {
				t.Fatalf("BikesAvailable must remain nil, got %d", *st.BikesAvailable)
			}
			if st.IsRenting != nil {
				t.Fatalf("IsRenting must remain nil, got %v", *st.IsRenting)
			}
		})
	}
}

// M3: Field priority follows declared GBFS version; explicit null does not fall back to alias;
// conflicting aliases warn; mixed or unsupported versions are rejected.
func TestM3VersionAwareFieldsAndMixedVersions(t *testing.T) {
	t.Run("v2.3 prefers num_bikes_available over num_vehicles_available and warns on disagreement", func(t *testing.T) {
		body := `{"version":"2.3","data":{"stations":[{"station_id":"1","num_bikes_available":9,"num_vehicles_available":0}]}}`
		feed, err := decodeStationStatus([]byte(body), "2.3")
		if err != nil {
			t.Fatalf("decodeStationStatus: %v", err)
		}
		st := feed.ByID["1"]
		if st.BikesAvailable == nil || *st.BikesAvailable != 9 {
			t.Fatalf("v2.3 BikesAvailable = %v, want 9", st.BikesAvailable)
		}
		if len(feed.Warnings) == 0 {
			t.Fatalf("expected warning for disagreeing alias field")
		}
	})

	t.Run("v3.0 explicit null num_vehicles_available does not fall back to num_bikes_available", func(t *testing.T) {
		body := `{"version":"3.0","data":{"stations":[{"station_id":"1","num_vehicles_available":null,"num_bikes_available":9}]}}`
		feed, err := decodeStationStatus([]byte(body), "3.0")
		if err != nil {
			t.Fatalf("decodeStationStatus: %v", err)
		}
		st := feed.ByID["1"]
		if st.BikesAvailable != nil {
			t.Fatalf("v3.0 BikesAvailable must remain nil on explicit null, got %d", *st.BikesAvailable)
		}
		if len(feed.Warnings) == 0 {
			t.Fatalf("expected warning for disagreeing legacy alias")
		}
	})

	t.Run("mixed or unsupported versions rejected", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/bicimad/gbfs.json":
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
			case "/i":
				fmt.Fprint(w, `{"version":"2.3","data":{"stations":[{"station_id":"1","name":"A","lat":40.4,"lon":-3.7}]}}`)
			case "/s":
				fmt.Fprint(w, `{"version":"9.1","data":{"stations":[{"station_id":"1","num_vehicles_available":1}]}}`)
			}
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Summary(context.Background(), "bicimad")
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError for mixed/unsupported versions, got %v", err)
		}
	})
}

// M4: Duplicate/whitespace-colliding IDs, orphan status entries, empty info + nonempty status,
// and orphan station lookup must be handled honestly.
func TestM4JoinIntegrityDuplicatesAndOrphans(t *testing.T) {
	t.Run("duplicate and whitespace-colliding IDs rejected instead of synthesizing franken-row", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/bicimad/gbfs.json":
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
			case "/i":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[
					{"station_id":"1","name":"First","capacity":10,"lat":40.4,"lon":-3.7},
					{"station_id":" 1 ","name":"Second","capacity":20,"lat":40.4,"lon":-3.7}
				]}}`)
			case "/s":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[
					{"station_id":"1","num_vehicles_available":5},
					{"station_id":"1","num_vehicles_available":95}
				]}}`)
			}
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Stations(context.Background(), "bicimad", StationsOptions{Limit: 10})
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError when all records collide as duplicates, got %v", err)
		}
	})

	t.Run("empty station_information with nonempty station_status returns UpstreamError", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/bicimad/gbfs.json":
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
			case "/i":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[]}}`)
			case "/s":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"xyz","num_vehicles_available":5}]}}`)
			}
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Stations(context.Background(), "bicimad", StationsOptions{Limit: 10})
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError for empty info + nonempty status, got %v", err)
		}
	})

	t.Run("orphan status ID warns in list and returns UpstreamError on direct status lookup", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/bicimad/gbfs.json":
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
			case "/i":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"1","name":"Valid","lat":40.4,"lon":-3.7}]}}`)
			case "/s":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"1","num_vehicles_available":3},{"station_id":"xyz","num_vehicles_available":9}]}}`)
			}
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.Stations(context.Background(), "bicimad", StationsOptions{Limit: 10})
		if err != nil {
			t.Fatalf("Stations: %v", err)
		}
		if res.Count != 1 {
			t.Fatalf("must not invent metadata for orphan; got %d stations", res.Count)
		}
		if !strings.Contains(strings.Join(res.Warnings, " "), "station_status") {
			t.Fatalf("expected warning about unmatched station_status entry, got %v", res.Warnings)
		}
		_, err = c.StationStatus(context.Background(), "bicimad", "xyz")
		var ue *UpstreamError
		if !errors.As(err, &ue) {
			t.Fatalf("expected UpstreamError for status-only orphan lookup, got %T (%v)", err, err)
		}
	})
}

// M5 & M6: Partial/unknown summary coverage counters + checked non-negative integer overflow.
func TestM5M6SummaryCoverageAndOverflow(t *testing.T) {
	t.Run("all unknown flags vs partial capacity", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/bicimad/gbfs.json":
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
			case "/i":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[
					{"station_id":"1","name":"A","capacity":10,"lat":40.4,"lon":-3.7},
					{"station_id":"2","name":"B","lat":40.4,"lon":-3.7}
				]}}`)
			case "/s":
				fmt.Fprint(w, `{"version":"3.0","data":{"stations":[
					{"station_id":"1","num_vehicles_disabled":5},
					{"station_id":"2"}
				]}}`)
			}
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		sum, err := c.Summary(context.Background(), "bicimad")
		if err != nil {
			t.Fatalf("Summary: %v", err)
		}
		if sum.StationsReportingInstalled != 0 || sum.StationsReportingRenting != 0 || sum.StationsReportingReturning != 0 {
			t.Fatalf("expected 0 reporting flags, got inst=%d rent=%d ret=%d",
				sum.StationsReportingInstalled, sum.StationsReportingRenting, sum.StationsReportingReturning)
		}
		if sum.StationsReportingCapacity != 1 || sum.StationsReportingBikesDisabled != 1 {
			t.Fatalf("expected partial reporting counts (1,1), got cap=%d bikesDis=%d",
				sum.StationsReportingCapacity, sum.StationsReportingBikesDisabled)
		}
	})

	t.Run("exact MaxInt succeeds and MaxInt+1 omits total without wrapping negative", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/bicimad/gbfs.json":
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
			case "/i":
				fmt.Fprintf(w, `{"version":"3.0","data":{"stations":[
					{"station_id":"1","name":"A","capacity":%d,"lat":40.4,"lon":-3.7},
					{"station_id":"2","name":"B","capacity":1,"lat":40.4,"lon":-3.7}
				]}}`, math.MaxInt)
			case "/s":
				fmt.Fprintf(w, `{"version":"3.0","data":{"stations":[
					{"station_id":"1","num_vehicles_available":%d,"num_docks_available":%d,"is_installed":true,"is_renting":true,"is_returning":true},
					{"station_id":"2","num_vehicles_available":1,"num_docks_available":0,"is_installed":true,"is_renting":true,"is_returning":true}
				]}}`, math.MaxInt, math.MaxInt)
			}
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		sum, err := c.Summary(context.Background(), "bicimad")
		if err != nil {
			t.Fatalf("Summary: %v", err)
		}
		// Exact MaxInt + 0 = MaxInt must succeed!
		if sum.TotalDocksAvailable == nil || *sum.TotalDocksAvailable != math.MaxInt {
			t.Fatalf("TotalDocksAvailable = %v, want exact MaxInt", sum.TotalDocksAvailable)
		}
		// MaxInt + 1 must be omitted (nil) and warned, never negative!
		if sum.TotalBikesAvailable != nil {
			t.Fatalf("overflowed TotalBikesAvailable must be nil, got %d", *sum.TotalBikesAvailable)
		}
		if sum.TotalCapacity != nil {
			t.Fatalf("overflowed TotalCapacity must be nil, got %d", *sum.TotalCapacity)
		}
		if !strings.Contains(strings.Join(sum.Warnings, " "), "exceeded") {
			t.Fatalf("expected overflow warning, got %v", sum.Warnings)
		}
	})
}

// M7: Contradictory complete vehicle_types_available vs bikes_available flagged and warned.
func TestM7VehicleTypesMismatchQualification(t *testing.T) {
	body := `{"version":"3.0","data":{"stations":[
		{"station_id":"mismatch","num_vehicles_available":0,"vehicle_types_available":[{"vehicle_type_id":"EFIT","count":3}]},
		{"station_id":"incomplete","num_vehicles_available":5,"vehicle_types_available":[{"vehicle_type_id":"EFIT","count":2},{"vehicle_type_id":"","count":"bad"}]}
	]}}`
	feed, err := decodeStationStatus([]byte(body), "3.0")
	if err != nil {
		t.Fatalf("decodeStationStatus: %v", err)
	}
	mm := feed.ByID["mismatch"]
	if mm.BikesAvailable == nil || *mm.BikesAvailable != 0 {
		t.Fatalf("raw BikesAvailable must stay 0, got %v", mm.BikesAvailable)
	}
	if !mm.VehicleTypesMismatch {
		t.Fatalf("expected VehicleTypesMismatch=true for 0 vs 3")
	}
	inc := feed.ByID["incomplete"]
	if inc.VehicleTypesMismatch {
		t.Fatalf("incomplete breakdown must not be flagged as confirmed contradiction")
	}
	if !strings.Contains(strings.Join(feed.Warnings, " | "), "vehicle_types_available") {
		t.Fatalf("expected warnings for mismatch and malformed entry, got %v", feed.Warnings)
	}
}

// M8: Invalid lone coordinates, incomplete pairs, and (0,0) Null Island marked & omitted;
// valid longitude 0.0 accepted.
func TestM8CoordinateValidationAndNullIsland(t *testing.T) {
	body := `{"version":"3.0","data":{"stations":[
		{"station_id":"null-island","name":"Null","lat":0.0,"lon":0.0},
		{"station_id":"lone-lat","name":"LoneLat","lat":999},
		{"station_id":"lone-lon","name":"LoneLon","lon":-999},
		{"station_id":"half-valid","name":"HalfValid","lat":40.4},
		{"station_id":"zero-lon","name":"Castellon","lat":39.98,"lon":0.0}
	]}}`
	feed, err := decodeStationInformation([]byte(body))
	if err != nil {
		t.Fatalf("decodeStationInformation: %v", err)
	}
	byID := map[string]parsedStationInfo{}
	for _, s := range feed.Stations {
		byID[s.StationID] = s
	}
	if byID["null-island"].Lat != nil || byID["null-island"].Lon != nil || byID["null-island"].CoordsStatus != "placeholder_zero" {
		t.Fatalf("null-island coords not omitted/marked: %+v", byID["null-island"])
	}
	if byID["lone-lat"].Lat != nil || byID["lone-lat"].CoordsStatus != "invalid" {
		t.Fatalf("lone-lat 999 must be omitted/marked invalid: %+v", byID["lone-lat"])
	}
	if byID["lone-lon"].Lon != nil || byID["lone-lon"].CoordsStatus != "invalid" {
		t.Fatalf("lone-lon -999 must be omitted/marked invalid: %+v", byID["lone-lon"])
	}
	if byID["half-valid"].Lat != nil || byID["half-valid"].CoordsStatus != "incomplete" {
		t.Fatalf("half-valid must be omitted/marked incomplete: %+v", byID["half-valid"])
	}
	if byID["zero-lon"].Lat == nil || byID["zero-lon"].Lon == nil || *byID["zero-lon"].Lon != 0.0 || byID["zero-lon"].CoordsStatus != "" {
		t.Fatalf("valid longitude 0.0 must be preserved: %+v", byID["zero-lon"])
	}
}

// M9: Nearby ranks and limits by unrounded Haversine distance.
func TestM9UnroundedHaversineRanking(t *testing.T) {
	originLat, originLon := 40.4168, -3.7038
	// Construct station A at ~10.45m and station Z at ~9.55m north of origin.
	// 1 deg lat ~ 111,195 m.
	latZ := originLat + 0.0000859 // ~9.55 m
	latA := originLat + 0.0000940 // ~10.45 m
	if dZ, dA := HaversineKm(originLat, originLon, latZ, originLon)*1000, HaversineKm(originLat, originLon, latA, originLon)*1000; !(dZ < 10.0 && dA > 10.0 && math.Round(dZ) == math.Round(dA)) {
		t.Fatalf("test geometry precondition failed: dZ=%f dA=%f", dZ, dA)
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
		case "/i":
			fmt.Fprintf(w, `{"version":"3.0","data":{"stations":[
				{"station_id":"A","name":"A","lat":%.10f,"lon":%.10f},
				{"station_id":"Z","name":"Z","lat":%.10f,"lon":%.10f}
			]}}`, latA, originLon, latZ, originLon)
		case "/s":
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[
				{"station_id":"A","num_vehicles_available":5,"is_renting":true},
				{"station_id":"Z","num_vehicles_available":5,"is_renting":true}
			]}}`)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.Nearby(context.Background(), originLat, originLon, NearbyOptions{
		RadiusKm: 0.05, System: "bicimad", Limit: 1,
	})
	if err != nil {
		t.Fatalf("Nearby: %v", err)
	}
	if res.Count != 1 || res.Stations[0].StationID != "Z" {
		t.Fatalf("expected closer station Z (~9.55m) to beat A (~10.45m), got %+v", res.Stations)
	}
	if res.Stations[0].DistanceKm >= 0.010 {
		t.Fatalf("expected unrounded DistanceKm < 0.010, got %v", res.Stations[0].DistanceKm)
	}
}

// M10: 403/429 from one feed cancels sibling retry/timeout and preserves Blocked status in both orders.
func TestM10BlockedFeedCancelsSiblingAndWinsErrorPriority(t *testing.T) {
	for _, blockInfo := range []bool{false, true} {
		name := "status 429 cancels info 503 retry"
		if blockInfo {
			name = "info 403 cancels status slow timeout"
		}
		t.Run(name, func(t *testing.T) {
			var infoHits, statusHits atomic.Int32
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/bicimad/gbfs.json":
					fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
				case "/i":
					infoHits.Add(1)
					if blockInfo {
						w.Header().Set("Retry-After", "60")
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusServiceUnavailable)
				case "/s":
					statusHits.Add(1)
					if !blockInfo {
						w.Header().Set("Retry-After", "45")
						w.WriteHeader(http.StatusTooManyRequests)
						return
					}
					select {
					case <-r.Context().Done():
					case <-time.After(3 * time.Second):
					}
				}
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(300*time.Millisecond))
			start := time.Now()
			_, err := c.Summary(context.Background(), "bicimad")
			elapsed := time.Since(start)
			var ue *UpstreamError
			if !errors.As(err, &ue) || !ue.Blocked {
				t.Fatalf("expected Blocked UpstreamError, got %v", err)
			}
			if !blockInfo && (ue.StatusCode != 429 || ue.RetryAfter != "45") {
				t.Fatalf("expected 429 Retry-After=45, got %+v", ue)
			}
			if blockInfo && (ue.StatusCode != 403 || ue.RetryAfter != "60") {
				t.Fatalf("expected 403 Retry-After=60, got %+v", ue)
			}
			if elapsed > 1*time.Second {
				t.Fatalf("sibling was not canceled promptly: elapsed=%v", elapsed)
			}
			if !blockInfo && infoHits.Load() > 1 {
				t.Fatalf("info should not retry after status 429 canceled pair; infoHits=%d", infoHits.Load())
			}
		})
	}
}

// M11: Nearby returns context.Canceled when explicitly canceled even if one system succeeded.
func TestM11NearbyExplicitCancelNotMaskedAsPartialSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bicimadStatusServed := make(chan struct{})
	var closeOnce atomic.Bool

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
		case "/i":
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"1","name":"Sol","lat":40.4168,"lon":-3.7038}]}}`)
		case "/s":
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"1","num_vehicles_available":5,"is_renting":true}]}}`)
			if closeOnce.CompareAndSwap(false, true) {
				close(bicimadStatusServed)
			}
		default:
			// Wait until bicimad succeeds, then cancel while sibling candidate systems are in flight.
			<-bicimadStatusServed
			time.Sleep(25 * time.Millisecond)
			cancel()
			<-r.Context().Done()
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	_, err := c.Nearby(ctx, 40.4168, -3.7038, NearbyOptions{RadiusKm: 2.0, Limit: 5})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on explicit cancellation, got %v", err)
	}
}

// M12 & L4: Pre-trim length limits and non-empty filters that fold to empty must be rejected pre-I/O.
func TestM12AndL4PreTrimLengthsAndCollapsedFilters(t *testing.T) {
	paddedSys := strings.Repeat(" ", 195) + "bicimad" // 202 chars > 200
	if err := ValidateStationsOptions(paddedSys, StationsOptions{Limit: 10}); err == nil {
		t.Fatalf("expected ValidationError for 202-char space-padded system")
	}
	paddedID := "1" + strings.Repeat(" ", 128) // 129 chars > 128
	if err := ValidateStationStatusArgs("bicimad", paddedID); err == nil {
		t.Fatalf("expected ValidationError for 129-char space-padded station_id")
	}
	// Combining-mark-only and middle-dot-only filters must fail validation rather than folding to unfiltered!
	if err := ValidateSystemFilter(SystemFilter{City: "\u0301"}); err == nil {
		t.Fatalf("expected ValidationError for combining-mark-only city filter")
	}
	if err := ValidateSystemFilter(SystemFilter{Region: "·"}); err == nil {
		t.Fatalf("expected ValidationError for middle-dot-only region filter")
	}
	if err := ValidateStationsOptions("bicimad", StationsOptions{Query: "\u0301", Limit: 10}); err == nil {
		t.Fatalf("expected ValidationError for combining-mark-only query")
	}
}

// M13: Streaming array cap rejects >20,000 null entries without materializing full array;
// oversized station text field is bounded/rejected.
func TestM13StreamingArrayAndFieldCaps(t *testing.T) {
	var buf bytes.Buffer
	buf.WriteString(`{"version":"3.0","data":{"stations":[`)
	for i := 0; i < maxStationsPerSystem+5; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString("null")
	}
	buf.WriteString(`]}}`)
	if err := validateUpstreamJSON(buf.Bytes(), maxUpstreamJSONDepth); err == nil {
		t.Fatalf("expected streaming validator to reject array exceeding %d elements", maxStationsPerSystem)
	}
}

// M14: bizkaibizi4 classified as demo and excluded from unscoped nearby; lovesharing classified commercial.
func TestM14SystemClassificationAndDefaultNearby(t *testing.T) {
	demo, err := ResolveSystem("bizkaibizi4")
	if err != nil {
		t.Fatalf("ResolveSystem(bizkaibizi4): %v", err)
	}
	if demo.AccessType != "demo" || demo.DefaultNearby {
		t.Fatalf("bizkaibizi4 must have AccessType=demo and DefaultNearby=false, got %+v", demo)
	}
	love, err := ResolveSystem("lovesharing")
	if err != nil {
		t.Fatalf("ResolveSystem(lovesharing): %v", err)
	}
	if love.AccessType != "commercial" {
		t.Fatalf("lovesharing must have AccessType=commercial, got %+v", love)
	}
	// Unscoped candidates near BizkaiBizi Demo coords (43.29124, -2.874014) must NOT include bizkaibizi4!
	cands := SelectNearbyCandidates(43.29124, -2.874014, 1.0)
	for _, s := range cands {
		if s.ID == "bizkaibizi4" {
			t.Fatalf("unscoped SelectNearbyCandidates must exclude demo system bizkaibizi4")
		}
	}
}

// L2 & L3: Salvage valid localized text, reject out-of-range millisecond epoch, consistent 1970 sentinel,
// reject overlong/control station_id so admitted IDs round-trip.
func TestL2AndL3MalformedOptionalFieldsAndStationIDRoundTrip(t *testing.T) {
	infoBody := fmt.Sprintf(`{"version":"3.0","data":{"stations":[
		{"station_id":"valid-1","name":[{"text":123,"language":"en"},{"text":"Estacion Sol","language":"es"}],"lat":40.41,"lon":-3.70,"capacity":"bad","is_virtual_station":"nope"},
		{"station_id":%q,"name":"TooLong","lat":40.41,"lon":-3.70},
		{"station_id":"bad\u0007ctrl","name":"Ctrl","lat":40.41,"lon":-3.70}
	]}}`, strings.Repeat("x", maxStationIDLen+1))
	infoFeed, err := decodeStationInformation([]byte(infoBody))
	if err != nil {
		t.Fatalf("decodeStationInformation: %v", err)
	}
	if len(infoFeed.Stations) != 1 || infoFeed.Stations[0].StationID != "valid-1" {
		t.Fatalf("expected only round-trippable station valid-1, got %+v", infoFeed.Stations)
	}
	if infoFeed.Stations[0].Name != "Estacion Sol" {
		t.Fatalf("expected salvaged Spanish translation 'Estacion Sol', got %q", infoFeed.Stations[0].Name)
	}
	if len(infoFeed.Warnings) == 0 {
		t.Fatalf("expected warnings for malformed optional fields and rejected station_ids")
	}

	// Millisecond-like epoch and literal 1970-01-01 sentinel.
	if ts, malformed := parseGBFSTimestamp([]byte("1700000000000")); ts != "" || !malformed {
		t.Fatalf("millisecond epoch must be rejected as malformed, got ts=%q malformed=%v", ts, malformed)
	}
	if ts, malformed := parseGBFSTimestamp([]byte(`"1970-01-01T00:00:00Z"`)); ts != "" || malformed {
		t.Fatalf("1970 epoch sentinel string should be omitted consistently with 0, got ts=%q malformed=%v", ts, malformed)
	}
}

// L5: WithBaseURL must fail closed when called directly with empty or non-loopback URL, with 0 transport hits.
func TestL5WithBaseURLFailsClosedWithoutEntrypoint(t *testing.T) {
	for _, raw := range []string{"", "   ", "https://evil.example.com"} {
		t.Run("raw="+raw, func(t *testing.T) {
			var hits atomic.Int32
			rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				hits.Add(1)
				return jsonHTTPResponse(200, `{}`), nil
			})
			c := NewClient(WithBaseURL(raw), WithHTTPClient(&http.Client{Transport: rt}))
			_, err := c.Summary(context.Background(), "bicimad")
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("expected ValidationError for WithBaseURL(%q), got %v", raw, err)
			}
			if hits.Load() != 0 {
				t.Fatalf("expected 0 transport hits for invalid WithBaseURL(%q), got %d", raw, hits.Load())
			}
		})
	}
}

// L6: Duplicate-key diagnostic must not reflect untrusted upstream keys or secret markers.
func TestL6DuplicateKeyDoesNotReflectUntrustedString(t *testing.T) {
	payload := []byte(`{"https://evil.invalid/?token=SELF_TEST_SECRET":1,"https://evil.invalid/?token=SELF_TEST_SECRET":2}`)
	err := validateUpstreamJSON(payload, maxUpstreamJSONDepth)
	if err == nil {
		t.Fatal("expected duplicate key error")
	}
	if strings.Contains(err.Error(), "SELF_TEST_SECRET") || strings.Contains(err.Error(), "evil.invalid") {
		t.Fatalf("duplicate key error reflected untrusted key: %q", err.Error())
	}
}

// L7: Explicitly empty Retry-After header fails closed (no retry), while absent header retries.
func TestL7EmptyRetryAfterFailsClosed(t *testing.T) {
	for _, val := range []string{"", "\t", "   "} {
		t.Run("empty_header", func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Retry-After", val)
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.Summary(context.Background(), "bicimad")
			if err == nil {
				t.Fatal("expected error on 503 with empty Retry-After")
			}
			if hits.Load() != 1 {
				t.Fatalf("expected 1 attempt (fail closed) for empty Retry-After %q, got %d", val, hits.Load())
			}
		})
	}
}

// L11: Conflicting duplicate definitions for a selected feed in discovery must be rejected.
func TestL11DuplicateSelectedFeedDefinitionRejected(t *testing.T) {
	disc := `{"version":"3.0","data":{"feeds":[
		{"name":"station_information","url":"https://madrid.publicbikesystem.net/customer/gbfs/v3.0/station_information"},
		{"name":"station_information","url":"https://evil.example.com/other_info"},
		{"name":"station_status","url":"https://madrid.publicbikesystem.net/customer/gbfs/v3.0/station_status"}
	]}}`
	if _, err := decodeDiscovery([]byte(disc)); err == nil {
		t.Fatalf("expected error for conflicting duplicate station_information feed definition")
	}
}
