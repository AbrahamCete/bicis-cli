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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/bicis-cli/internal/bicis"
)

// blockingWriter blocks Write calls until released or context/gate closes, simulating an undrained pipe.
type blockingWriter struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	blockAt int // block once total written bytes would exceed this threshold
	unblock chan struct{}
	blocked chan struct{}
	once    sync.Once
}

func newBlockingWriter(blockAt int) *blockingWriter {
	return &blockingWriter{
		blockAt: blockAt,
		unblock: make(chan struct{}),
		blocked: make(chan struct{}),
	}
}

func (bw *blockingWriter) Write(p []byte) (int, error) {
	bw.mu.Lock()
	shouldBlock := bw.buf.Len()+len(p) > bw.blockAt
	bw.mu.Unlock()
	if shouldBlock {
		bw.once.Do(func() { close(bw.blocked) })
		<-bw.unblock
	}
	bw.mu.Lock()
	defer bw.mu.Unlock()
	return bw.buf.Write(p)
}

func (bw *blockingWriter) Release() {
	select {
	case <-bw.unblock:
	default:
		close(bw.unblock)
	}
}

func (bw *blockingWriter) String() string {
	bw.mu.Lock()
	defer bw.mu.Unlock()
	return bw.buf.String()
}

// H4: Duplicate active ID must NOT produce two terminal replies for the same logical ID,
// and under stdout backpressure a queued tool ID remains reserved until writer confirms delivery
// (so a second tool call with the same ID causes zero HTTP GETs).
func TestH4IDReservationAndNoDuplicateTerminalReplies(t *testing.T) {
	t.Run("non-canceled collision emits single correlated reply and null-id rejection", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/bicimad/gbfs.json" {
				select {
				case <-started:
				default:
					close(started)
				}
				<-release
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
				return
			}
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[]}}`)
		}))
		defer srv.Close()

		client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))
		pr, pw := io.Pipe()
		var stdout bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "0.1.0", pr, &stdout, defaultServeOptions())
		}()

		_, _ = io.WriteString(pw, initRequest+"\n")
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad"}}}`+"\n")
		<-started
		// Colliding numeric alias 42.0 while 42 is still running:
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":42.0,"method":"ping"}`+"\n")
		// Give server loop a brief moment to process 42.0 before releasing 42.
		time.Sleep(30 * time.Millisecond)
		close(release)
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio failed: %v", err)
		}

		sc := bufio.NewScanner(&stdout)
		correlated42 := 0
		nullCollisionErr := 0
		for sc.Scan() {
			var r decodedResp
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				t.Fatalf("invalid json: %v", err)
			}
			if string(r.ID) == "42" || string(r.ID) == "42.0" {
				correlated42++
			}
			if string(r.ID) == "null" && r.Error != nil && r.Error.Code == -32600 {
				nullCollisionErr++
			}
		}
		if err := sc.Err(); err != nil {
			t.Fatalf("scanner error: %v", err)
		}
		if correlated42 != 1 {
			t.Fatalf("expected exactly 1 terminal response attributable to ID 42, got %d (stdout=%s)", correlated42, stdout.String())
		}
		if nullCollisionErr != 1 {
			t.Fatalf("expected 1 null-id -32600 collision rejection, got %d (stdout=%s)", nullCollisionErr, stdout.String())
		}
	})

	t.Run("queued reply under backpressure keeps ID reserved and blocks second tool GETs", func(t *testing.T) {
		var gets atomic.Int32
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gets.Add(1)
			if r.URL.Path == "/bicimad/gbfs.json" {
				fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
				return
			}
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[]}}`)
		}))
		defer srv.Close()

		client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))
		// Block writer after initialize response (~160 bytes) so tool id=8's reply blocks in writer!
		bw := newBlockingWriter(220)
		pr, pw := io.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "0.1.0", pr, bw, serveOptions{
				toolTimeout:          2 * time.Second,
				eofDrainTimeout:      2 * time.Second,
				writeShutdownTimeout: 100 * time.Millisecond,
			})
		}()

		_, _ = io.WriteString(pw, initRequest+"\n")
		// First tool call with id=8: runs 3 GETs, then blocks while writing reply to bw!
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad"}}}`+"\n")
		select {
		case <-bw.blocked:
		case <-time.After(2 * time.Second):
			t.Fatalf("writer never blocked on first id=8 reply")
		}
		hitsAfterFirst := gets.Load()
		// Second tool call with SAME id=8 while first reply is blocked in writer:
		// MUST be rejected as duplicate active ID with ZERO extra GETs!
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad"}}}`+"\n")
		time.Sleep(40 * time.Millisecond)
		bw.Release()
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio failed: %v", err)
		}
		if gets.Load() != hitsAfterFirst {
			t.Fatalf("second colliding call id=8 executed HTTP GETs while first reply was blocked: before=%d after=%d", hitsAfterFirst, gets.Load())
		}
		sc := bufio.NewScanner(strings.NewReader(bw.String()))
		id8Count := 0
		for sc.Scan() {
			var r decodedResp
			if err := json.Unmarshal(sc.Bytes(), &r); err == nil && string(r.ID) == "8" {
				id8Count++
			}
		}
		if err := sc.Err(); err != nil {
			t.Fatalf("scanner error: %v", err)
		}
		if id8Count != 1 {
			t.Fatalf("expected exactly 1 correlated reply for id=8, got %d", id8Count)
		}
	})

	t.Run("inline request ID remains reserved until writer confirms delivery", func(t *testing.T) {
		bw := newBlockingWriter(220)
		pr, pw := io.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), bicis.NewClient(), "0.1.0", pr, bw, serveOptions{
				toolTimeout:          1 * time.Second,
				eofDrainTimeout:      1 * time.Second,
				writeShutdownTimeout: 100 * time.Millisecond,
			})
		}()

		_, _ = io.WriteString(pw, initRequest+"\n")
		// Inline tools/list id=77 will exceed 220 bytes and block in writer!
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":77,"method":"tools/list"}`+"\n")
		select {
		case <-bw.blocked:
		case <-time.After(1 * time.Second):
			t.Fatalf("writer never blocked on inline id=77")
		}
		// Second inline ping with same id=77 while first reply is blocked in writer:
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":77,"method":"ping"}`+"\n")
		time.Sleep(30 * time.Millisecond)
		bw.Release()
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio failed: %v", err)
		}
		sc := bufio.NewScanner(strings.NewReader(bw.String()))
		id77Count := 0
		nullCollision := 0
		for sc.Scan() {
			var r decodedResp
			if err := json.Unmarshal(sc.Bytes(), &r); err == nil {
				if string(r.ID) == "77" {
					id77Count++
				}
				if string(r.ID) == "null" && r.Error != nil && r.Error.Code == -32600 {
					nullCollision++
				}
			}
		}
		if err := sc.Err(); err != nil {
			t.Fatalf("scanner error: %v", err)
		}
		if id77Count != 1 || nullCollision != 1 {
			t.Fatalf("expected 1 correlated id=77 reply and 1 null-id collision error, got id77=%d null=%d", id77Count, nullCollision)
		}
	})
}

// H5: Backpressure must not prevent EOF shutdown, undelivered output must return non-nil error,
// and worker drain expiration must NOT be mislabeled as stdout flush failure.
func TestH5BoundedBackpressureEOFAndWorkerDrainDistinction(t *testing.T) {
	t.Run("unread blocked stdout with 45 tools/list and stdin EOF exits within EOF budget with error", func(t *testing.T) {
		bw := newBlockingWriter(100)
		defer bw.Release()

		var inBuf strings.Builder
		inBuf.WriteString(initRequest + "\n")
		for i := 2; i <= 46; i++ {
			fmt.Fprintf(&inBuf, `{"jsonrpc":"2.0","id":%d,"method":"tools/list"}`+"\n", i)
		}

		start := time.Now()
		err := serveStdio(context.Background(), bicis.NewClient(), "0.1.0", strings.NewReader(inBuf.String()), bw, serveOptions{
			toolTimeout:          1 * time.Second,
			eofDrainTimeout:      250 * time.Millisecond,
			writeShutdownTimeout: 50 * time.Millisecond,
		})
		elapsed := time.Since(start)
		if err == nil {
			t.Fatalf("expected non-nil error for undelivered stdout backpressure on EOF")
		}
		if elapsed > 1*time.Second {
			t.Fatalf("EOF shutdown hung under backpressure: elapsed=%v", elapsed)
		}
	})

	t.Run("delayed tool with stdin EOF and healthy writer reports worker drain timeout, not stdout flush failure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
		}))
		defer srv.Close()

		client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))
		var stdout bytes.Buffer
		in := strings.NewReader(initRequest + "\n" +
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad"}}}` + "\n")

		err := serveStdio(context.Background(), client, "0.1.0", in, &stdout, serveOptions{
			toolTimeout:          2 * time.Second,
			eofDrainTimeout:      120 * time.Millisecond,
			writeShutdownTimeout: 50 * time.Millisecond,
		})
		if err == nil {
			t.Fatalf("expected non-nil error when tool worker did not complete before EOF drain timeout")
		}
		if strings.Contains(strings.ToLower(err.Error()), "stdout flush") {
			t.Fatalf("healthy writer must not be mislabeled as stdout flush failure: %v", err)
		}
	})

	t.Run("ctx cancel while stdout is blocked reports undelivered data error", func(t *testing.T) {
		bw := newBlockingWriter(100)
		defer bw.Release()

		ctx, cancel := context.WithCancel(context.Background())
		pr, pw := io.Pipe()
		defer pw.Close()

		done := make(chan error, 1)
		go func() {
			done <- serveStdio(ctx, bicis.NewClient(), "0.1.0", pr, bw, serveOptions{
				toolTimeout:           2 * time.Second,
				eofDrainTimeout:       2 * time.Second,
				writeAdmissionTimeout: 2 * time.Second,
				writeShutdownTimeout:  50 * time.Millisecond,
			})
		}()

		_, _ = io.WriteString(pw, initRequest+"\n")
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`+"\n")
		select {
		case <-bw.blocked:
		case <-time.After(1 * time.Second):
			t.Fatalf("writer did not block as expected")
		}
		cancel()

		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("expected non-nil error when canceled with undelivered blocked stdout")
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("serveStdio did not stop promptly on context cancel")
		}
	})
}

// M12, L8, L9: Pre-trim length limits, exact depth 64/65 boundary, raw-frame unpaired surrogate
// rejection (including extensions and _meta), and display-control escaping in embedded tool JSON text.
func TestM12L8L9SchemaLengthsDepthSurrogatesAndDisplayControls(t *testing.T) {
	var hits atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/bicimad/gbfs.json":
			fmt.Fprintf(w, `{"version":"3.0","data":{"feeds":[{"name":"station_information","url":"%s/i"},{"name":"station_status","url":"%s/s"}]}}`, srv.URL, srv.URL)
		case "/i":
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"1","name":"Sol \u202eBIDI \u009bCSI","lat":40.41,"lon":-3.70}]}}`)
		case "/s":
			fmt.Fprint(w, `{"version":"3.0","data":{"stations":[{"station_id":"1","num_vehicles_available":5,"is_renting":true}]}}`)
		}
	}))
	defer srv.Close()

	client := bicis.NewClient(bicis.WithBaseURL(srv.URL), bicis.WithRetryDelay(0))

	// Construct exact depth 64 (root object = 1 + 63 nested arrays = 64 -> accepted)
	// and depth 65 (root object = 1 + 64 nested arrays = 65 -> rejected).
	depth64Ext := strings.Repeat("[", 63) + strings.Repeat("]", 63)
	depth65Ext := strings.Repeat("[", 64) + strings.Repeat("]", 64)

	paddedSys := strings.Repeat(" ", 201) + "bicimad"
	paddedStation := "1" + strings.Repeat(" ", 128)

	resps := runSession(t, client, []string{
		initRequest,
		// M12: space-padded >200 system and >128 station_id must fail -32602 with ZERO HTTP hits!
		fmt.Sprintf(`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":%q}}}`, paddedSys),
		fmt.Sprintf(`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"bicis_station_status","arguments":{"system":"bicimad","station_id":%q}}}`, paddedStation),
		// L8: depth 64 accepted, depth 65 rejected.
		fmt.Sprintf(`{"jsonrpc":"2.0","id":12,"method":"ping","ext":%s}`, depth64Ext),
		fmt.Sprintf(`{"jsonrpc":"2.0","id":13,"method":"ping","ext":%s}`, depth65Ext),
		// L8: unpaired surrogate in extension and in tool _meta rejected with ZERO HTTP hits!
		`{"jsonrpc":"2.0","id":14,"method":"ping","ext":"\uD800"}`,
		`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"bicis_system_summary","arguments":{"system":"bicimad"},"_meta":{"x":"\uD800"}}}`,
		// L9: valid call returning BiDi U+202E and C1 U+009B must escape display controls in embedded text!
		`{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"bicis_station_status","arguments":{"system":"bicimad","station_id":"1"}}}`,
	}, defaultServeOptions())

	byID := map[string]decodedResp{}
	for _, r := range resps {
		byID[string(r.ID)] = r
	}

	// Only id=16 should have performed HTTP (3 GETs)!
	if hits.Load() != 3 {
		t.Fatalf("expected exactly 3 HTTP hits (only id=16), got %d", hits.Load())
	}
	if byID["10"].Error == nil || byID["10"].Error.Code != -32602 {
		t.Fatalf("M12 padded system must fail -32602, got %+v", byID["10"])
	}
	if byID["11"].Error == nil || byID["11"].Error.Code != -32602 {
		t.Fatalf("M12 padded station_id must fail -32602, got %+v", byID["11"])
	}
	if byID["12"].Error != nil {
		t.Fatalf("L8 total depth 64 must be accepted, got %+v", byID["12"])
	}
	if byID["13"].Error == nil || byID["13"].Error.Code != -32600 {
		t.Fatalf("L8 total depth 65 must be rejected -32600, got %+v", byID["13"])
	}
	if byID["14"].Error == nil || byID["14"].Error.Code != -32600 {
		t.Fatalf("L8 unpaired surrogate in extension must be rejected -32600, got %+v", byID["14"])
	}
	if byID["15"].Error == nil || byID["15"].Error.Code != -32602 {
		t.Fatalf("L8 unpaired surrogate in _meta must be rejected -32602, got %+v", byID["15"])
	}

	var tc toolCallResult
	if err := json.Unmarshal(byID["16"].Result, &tc); err != nil || tc.IsError || len(tc.Content) != 1 {
		t.Fatalf("id=16 failed: %+v", byID["16"])
	}
	text := tc.Content[0].Text
	if strings.ContainsRune(text, '\u202e') || strings.ContainsRune(text, '\u009b') {
		t.Fatalf("L9 embedded tool JSON text must escape raw display controls (U+202E, U+009B): %q", text)
	}
	var stRes bicis.StationStatusResult
	if err := json.Unmarshal([]byte(text), &stRes); err != nil {
		t.Fatalf("L9 escaped text must remain valid JSON: %v", err)
	}
	if stRes.Station.Name != "Sol \u202eBIDI \u009bCSI" {
		t.Fatalf("L9 machine consumer must recover exact decoded name, got %q", stRes.Station.Name)
	}
}

// M13: Serialized MCP response exceeding response byte cap returns clean isError JSON tool error instead of giant payload.
func TestM13MCPResponseByteCapReturnsCleanToolError(t *testing.T) {
	giant := map[string]string{"blob": strings.Repeat("A", maxMCPResponseBytes+1024)}
	resp := toolJSONResponse(json.RawMessage("1"), giant, false)
	tc, ok := resp.Result.(toolCallResult)
	if !ok || !tc.IsError || len(tc.Content) != 1 {
		t.Fatalf("expected clean isError toolCallResult for oversized response, got %+v", resp)
	}
	if !strings.Contains(tc.Content[0].Text, "response_too_large") {
		t.Fatalf("expected response_too_large code, got %q", tc.Content[0].Text)
	}
}
