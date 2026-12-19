package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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

const initRequest = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}`

func newMCPTestServer(t *testing.T, slowDelay time.Duration) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slowDelay > 0 && strings.HasPrefix(r.URL.Path, "/valenbisi/") {
			select {
			case <-time.After(slowDelay):
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/bicimad/gbfs.json", "/valenbisi/gbfs.json":
			prefix := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")[0]
			fmt.Fprintf(w, `{"version":"3.0","ttl":15,"last_updated":"2026-12-17T19:00:00Z","data":{"feeds":[
				{"name":"station_information","url":"%s/%s/info"},
				{"name":"station_status","url":"%s/%s/status"}
			]}}`, srv.URL, prefix, srv.URL, prefix)
		case "/bicimad/info", "/valenbisi/info":
			fmt.Fprint(w, `{"version":"3.0","ttl":15,"last_updated":"2026-12-17T19:00:00Z","data":{"stations":[
				{"station_id":"1406","name":[{"text":"Metro Callao","language":"es"}],"address":"Calle Miguel Moya, 1","lat":40.4204,"lon":-3.70569,"capacity":47}
			]}}`)
		case "/bicimad/status", "/valenbisi/status":
			fmt.Fprint(w, `{"version":"3.0","ttl":5,"last_updated":"2026-12-17T19:00:01Z","data":{"stations":[
				{"station_id":"1406","num_vehicles_available":12,"num_docks_available":35,"is_installed":true,"is_renting":true,"is_returning":true,"last_reported":"2026-12-17T18:59:50Z"}
			]}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	return srv
}

type decodedResp struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

func runSession(t *testing.T, client *bicis.Client, lines []string, opts serveOptions) []decodedResp {
	t.Helper()
	var stdout bytes.Buffer
	in := strings.NewReader(strings.Join(lines, "\n") + "\n")
	if err := serveStdio(context.Background(), client, "0.1.0", in, &stdout, opts); err != nil {
		t.Fatalf("serveStdio failed: %v", err)
	}
	var out []decodedResp
	sc := bufio.NewScanner(&stdout)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var r decodedResp
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("invalid response JSON %q: %v", line, err)
		}
		out = append(out, r)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scanner error reading MCP stdout: %v", err)
	}
	return out
}

func TestMCPLifecycleAndAllFiveTools(t *testing.T) {
	srv := newMCPTestServer(t, 0)
	defer srv.Close()
	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	resps := runSession(t, client, []string{
		initRequest,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bicis_list_systems","arguments":{"version":"3.0"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"bicis_list_stations","arguments":{"system":"bicimad","limit":5}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"bicis_station_status","arguments":{"system":"bicimad","station_id":"1406"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"bicis_nearby_stations","arguments":{"lat":40.4204,"lon":-3.70569,"radius_km":1.0,"system":"bicimad"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad"}}}`,
	}, defaultServeOptions())

	if len(resps) != 7 {
		t.Fatalf("expected 7 responses, got %d", len(resps))
	}

	byID := map[string]decodedResp{}
	for _, r := range resps {
		byID[string(r.ID)] = r
	}

	// Verify tools/list metadata and read-only annotations on all 5 tools.
	var listRes struct {
		Tools []toolDefinition `json:"tools"`
	}
	if err := json.Unmarshal(byID["2"].Result, &listRes); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if len(listRes.Tools) != 5 {
		t.Fatalf("expected 5 tools, got %d", len(listRes.Tools))
	}
	for _, td := range listRes.Tools {
		if !td.Annotations.ReadOnlyHint || td.Annotations.DestructiveHint || !td.Annotations.IdempotentHint || !td.Annotations.OpenWorldHint {
			t.Fatalf("tool %s has incorrect read-only annotations: %+v", td.Name, td.Annotations)
		}
		if td.InputSchema["additionalProperties"] != false {
			t.Fatalf("tool %s schema must set additionalProperties=false", td.Name)
		}
	}

	for _, id := range []string{"3", "4", "5", "6", "7"} {
		r := byID[id]
		if r.Error != nil {
			t.Fatalf("tool call id=%s returned RPC error: %+v", id, r.Error)
		}
		var tc toolCallResult
		if err := json.Unmarshal(r.Result, &tc); err != nil {
			t.Fatalf("decode tool result id=%s: %v", id, err)
		}
		if tc.IsError || len(tc.Content) != 1 {
			t.Fatalf("unexpected tool result id=%s: %+v", id, tc)
		}
	}
}

func TestMCPHardeningValidationAndErrors(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	resps := runSession(t, client, []string{
		// Uninitialized call rejected
		`{"jsonrpc":"2.0","id":10,"method":"tools/list"}`,
		// Initialize cleanly
		initRequest,
		// Double initialize rejected
		`{"jsonrpc":"2.0","id":11,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"a","version":"1"}}}`,
		// Nested duplicate keys rejected
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"bicis_list_systems","arguments":{"city":"Madrid","city":"Sevilla"}}}`,
		// Unpaired UTF-16 surrogate rejected
		`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"bicis_list_systems","arguments":{"city":"\uD800"}}}`,
		// Pre-I/O validation failure (swapped coordinates) -> -32602 with ZERO upstream hits!
		`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"bicis_nearby_stations","arguments":{"lat":-3.7038,"lon":40.4168}}}`,
		// Unknown argument rejected
		`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad","extra":true}}}`,
		// Unknown system -> tool isError: true (not_found) with ZERO upstream hits!
		`{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"nonexistent"}}}`,
	}, defaultServeOptions())

	if hits.Load() != 0 {
		t.Fatalf("expected 0 upstream HTTP hits on pre-I/O rejections, got %d", hits.Load())
	}

	byID := map[string]decodedResp{}
	for _, r := range resps {
		byID[string(r.ID)] = r
	}

	if byID["10"].Error == nil || byID["10"].Error.Code != -32600 {
		t.Fatalf("expected -32600 for uninitialized call, got %+v", byID["10"])
	}
	if byID["11"].Error == nil || byID["11"].Error.Code != -32600 {
		t.Fatalf("expected -32600 for double initialize, got %+v", byID["11"])
	}
	if byID["12"].Error == nil || byID["12"].Error.Code != -32602 {
		t.Fatalf("expected -32602 for nested duplicate keys, got %+v", byID["12"])
	}
	if byID["13"].Error == nil || byID["13"].Error.Code != -32602 {
		t.Fatalf("expected -32602 for unpaired surrogate, got %+v", byID["13"])
	}
	if byID["14"].Error == nil || byID["14"].Error.Code != -32602 || !strings.Contains(byID["14"].Error.Message, "swapped") {
		t.Fatalf("expected -32602 swapped hint, got %+v", byID["14"])
	}
	if byID["15"].Error == nil || byID["15"].Error.Code != -32602 {
		t.Fatalf("expected -32602 for unknown arg, got %+v", byID["15"])
	}
	var tc16 toolCallResult
	if err := json.Unmarshal(byID["16"].Result, &tc16); err != nil || !tc16.IsError {
		t.Fatalf("expected isError=true for unknown system, got %+v", byID["16"])
	}
}

func TestMCPInflightIDCollisionCancellationAndTimeout(t *testing.T) {
	reqStarted := make(chan struct{})
	reqCanceled := make(chan struct{})
	var startOnce, cancelOnce atomic.Bool
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/valenbisi/") {
			if startOnce.CompareAndSwap(false, true) {
				close(reqStarted)
			}
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
				if cancelOnce.CompareAndSwap(false, true) {
					close(reqCanceled)
				}
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	// 1. In-flight duplicate ID collision (42 vs 42.0) AND client cancellation suppression
	// driven via explicit channel synchronization (no fragile sleep timing).
	pr, pw := io.Pipe()
	var stdout bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), client, "0.1.0", pr, &stdout, serveOptions{
			toolTimeout:          2 * time.Second,
			eofDrainTimeout:      2 * time.Second,
			writeShutdownTimeout: 100 * time.Millisecond,
		})
	}()

	writeLine := func(s string) {
		_, _ = io.WriteString(pw, s+"\n")
	}
	writeLine(initRequest)
	writeLine(`{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"valenbisi"}}}`)
	<-reqStarted
	// Equivalent numeric ID 42.0 while 42 is in-flight -> must reject with null-ID -32600 (never attributing a second reply to 42)!
	writeLine(`{"jsonrpc":"2.0","id":42.0,"method":"ping"}`)
	// Cancel 42 -> server must cancel upstream request and suppress 42's tool response!
	writeLine(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":42,"reason":"user abort"}}`)
	select {
	case <-reqCanceled:
	case <-time.After(2 * time.Second):
		t.Fatalf("upstream request for id=42 was not canceled")
	}
	_ = pw.Close()

	if err := <-done; err != nil {
		t.Fatalf("serveStdio returned error: %v", err)
	}

	var gotCollision bool
	var gotResp42Tool bool
	sc := bufio.NewScanner(&stdout)
	for sc.Scan() {
		var r decodedResp
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatalf("invalid JSON response: %v", err)
		}
		if string(r.ID) == "null" && r.Error != nil && r.Error.Code == -32600 {
			gotCollision = true
		}
		if string(r.ID) == "42" || string(r.ID) == "42.0" {
			gotResp42Tool = true
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scanner error: %v", err)
	}
	if !gotCollision {
		t.Fatalf("expected duplicate active ID collision error (id=null, -32600); stdout=%s", stdout.String())
	}
	if gotResp42Tool {
		t.Fatalf("expected zero responses attributable to canceled request 42; stdout=%s", stdout.String())
	}

	// 2. Explicit tool timeout produces isError: true timeout response (NOT suppressed!).
	slowSrv := newMCPTestServer(t, 400*time.Millisecond)
	defer slowSrv.Close()
	slowClient := bicis.NewClient(bicis.WithBaseURL(slowSrv.URL), bicis.WithRetryDelay(0))
	resps := runSession(t, slowClient, []string{
		initRequest,
		`{"jsonrpc":"2.0","id":99,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"valenbisi"}}}`,
	}, serveOptions{
		toolTimeout:          80 * time.Millisecond,
		eofDrainTimeout:      1 * time.Second,
		writeShutdownTimeout: 100 * time.Millisecond,
	})
	var foundTimeout bool
	for _, r := range resps {
		if string(r.ID) == "99" {
			var tc toolCallResult
			if json.Unmarshal(r.Result, &tc) == nil && tc.IsError && strings.Contains(tc.Content[0].Text, "timeout") {
				foundTimeout = true
			}
		}
	}
	if !foundTimeout {
		t.Fatalf("expected explicit timeout tool error for id=99, got %+v", resps)
	}
}
