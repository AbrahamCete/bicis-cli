package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/bicis-cli/internal/bicis"
)

const (
	defaultProtocolVersion      = "2025-06-18"
	maxFrameBytes               = 10 << 20 // 10 MiB JSON payload per line (excluding trailing LF/CRLF)
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteAdmissionWait   = 2 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxMCPResponseBytes         = 4 << 20 // 4 MiB serialized response cap
	maxQueuedBytes              = 8 << 20 // 8 MiB total outbound queue byte cap
	maxJSONValidationDepth      = 64
	defaultMCPStationsLimit     = 50
	defaultMCPNearbyLimit       = 10
	defaultMCPNearbyRadiusKm    = 1.0
	maxMCPQueryLen              = 200
	maxMCPStationIDLen          = 128
)

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-06-18": true,
}

var mcpAllowedVersions = map[string]bool{
	"2.3": true,
	"3.0": true,
}

var mcpAllowedSorts = map[string]bool{
	"name":     true,
	"bikes":    true,
	"docks":    true,
	"capacity": true,
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

type toolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations toolAnnotations `json:"annotations"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type readEvent struct {
	line     []byte
	tooLarge bool
	err      error
}

type inflightEntry struct {
	token          uint64
	cancel         context.CancelFunc
	clientCanceled *atomic.Bool
	isTool         bool
}

type outboundMsg struct {
	payload   []byte
	releaseID string
	token     uint64
}

type outboundQueue struct {
	mu          sync.Mutex
	items       []outboundMsg
	queuedBytes int
	maxMsgs     int
	maxBytes    int
	closed      bool
	undelivered int
	notEmpty    chan struct{}
	notFull     chan struct{}
}

func newOutboundQueue(maxMsgs, maxBytes int) *outboundQueue {
	return &outboundQueue{
		maxMsgs:  maxMsgs,
		maxBytes: maxBytes,
		notEmpty: make(chan struct{}),
		notFull:  make(chan struct{}),
	}
}

func (q *outboundQueue) notifyNotEmptyLocked() {
	close(q.notEmpty)
	q.notEmpty = make(chan struct{})
}

func (q *outboundQueue) notifyNotFullLocked() {
	close(q.notFull)
	q.notFull = make(chan struct{})
}

func (q *outboundQueue) enqueue(ctx context.Context, msg outboundMsg, waitBudget time.Duration, writerDone <-chan struct{}, getWriteErr func() error) error {
	if len(msg.payload) > q.maxBytes {
		q.mu.Lock()
		q.undelivered++
		q.mu.Unlock()
		return errors.New("outbound response exceeded queue byte cap")
	}
	var deadline time.Time
	if waitBudget > 0 {
		deadline = time.Now().Add(waitBudget)
	}
	for {
		q.mu.Lock()
		if q.closed {
			q.undelivered++
			q.mu.Unlock()
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		}
		if len(q.items) < q.maxMsgs && (len(q.items) == 0 || q.queuedBytes+len(msg.payload) <= q.maxBytes) {
			q.items = append(q.items, msg)
			q.queuedBytes += len(msg.payload)
			q.notifyNotEmptyLocked()
			q.mu.Unlock()
			return nil
		}
		waitCh := q.notFull
		q.mu.Unlock()

		var timer *time.Timer
		var timerCh <-chan time.Time
		if waitBudget > 0 {
			rem := time.Until(deadline)
			if rem <= 0 {
				q.mu.Lock()
				q.undelivered++
				q.mu.Unlock()
				return errors.New("stdout backpressure: output queue full (undelivered responses)")
			}
			timer = time.NewTimer(rem)
			timerCh = timer.C
		}

		select {
		case <-waitCh:
			if timer != nil {
				timer.Stop()
			}
		case <-writerDone:
			if timer != nil {
				timer.Stop()
			}
			q.mu.Lock()
			q.undelivered++
			q.mu.Unlock()
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			q.mu.Lock()
			q.undelivered++
			q.mu.Unlock()
			if err := getWriteErr(); err != nil {
				return err
			}
			return errors.New("stdout write canceled with undelivered response")
		case <-timerCh:
			q.mu.Lock()
			q.undelivered++
			q.mu.Unlock()
			return errors.New("stdout backpressure: output queue full (undelivered responses)")
		}
	}
}

func (q *outboundQueue) pop() (outboundMsg, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			msg := q.items[0]
			q.items[0] = outboundMsg{}
			q.items = q.items[1:]
			q.queuedBytes -= len(msg.payload)
			q.notifyNotFullLocked()
			q.mu.Unlock()
			return msg, true
		}
		if q.closed {
			q.mu.Unlock()
			return outboundMsg{}, false
		}
		waitCh := q.notEmpty
		q.mu.Unlock()
		<-waitCh
	}
}

func (q *outboundQueue) close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.notifyNotEmptyLocked()
		q.notifyNotFullLocked()
	}
	q.mu.Unlock()
}

func (q *outboundQueue) drainRemaining() []outboundMsg {
	q.mu.Lock()
	defer q.mu.Unlock()
	rem := q.items
	if len(rem) > 0 {
		q.undelivered += len(rem)
	}
	q.items = nil
	q.queuedBytes = 0
	q.notifyNotFullLocked()
	return rem
}

func (q *outboundQueue) hasUndelivered() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.undelivered > 0 || len(q.items) > 0
}

type serveOptions struct {
	toolTimeout           time.Duration
	eofDrainTimeout       time.Duration
	writeAdmissionTimeout time.Duration
	writeShutdownTimeout  time.Duration
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:           defaultToolTimeout,
		eofDrainTimeout:       eofDrainTimeout,
		writeAdmissionTimeout: defaultWriteAdmissionWait,
		writeShutdownTimeout:  defaultWriteShutdownTimeout,
	}
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *bicis.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
}

func serveStdio(ctx context.Context, client *bicis.Client, version string, stdin io.Reader, stdout io.Writer, opts serveOptions) error {
	if client == nil {
		client = bicis.NewClient()
	}
	if version == "" {
		version = "dev"
	}
	if opts.toolTimeout <= 0 {
		opts.toolTimeout = defaultToolTimeout
	}
	if opts.eofDrainTimeout <= 0 {
		opts.eofDrainTimeout = eofDrainTimeout
	}
	if opts.writeAdmissionTimeout <= 0 {
		opts.writeAdmissionTimeout = defaultWriteAdmissionWait
		if opts.eofDrainTimeout < opts.writeAdmissionTimeout {
			opts.writeAdmissionTimeout = opts.eofDrainTimeout
		}
	}
	if opts.writeShutdownTimeout <= 0 {
		opts.writeShutdownTimeout = defaultWriteShutdownTimeout
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	var writeErrMu sync.Mutex
	var fatalWriteErr error
	setWriteErr := func(err error) {
		writeErrMu.Lock()
		if fatalWriteErr == nil {
			fatalWriteErr = err
		}
		writeErrMu.Unlock()
	}
	getWriteErr := func() error {
		writeErrMu.Lock()
		defer writeErrMu.Unlock()
		return fatalWriteErr
	}

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	inflightToolCount := 0
	var tokenSeq atomic.Uint64

	releaseID := func(idKey string, tok uint64) {
		if idKey == "" || tok == 0 {
			return
		}
		inflightMu.Lock()
		if cur, exists := inflight[idKey]; exists && cur.token == tok {
			delete(inflight, idKey)
			if cur.isTool && inflightToolCount > 0 {
				inflightToolCount--
			}
		}
		inflightMu.Unlock()
	}

	reserveID := func(idKey string, cancel context.CancelFunc, clientCanceled *atomic.Bool, isTool bool) (uint64, int, bool) {
		inflightMu.Lock()
		defer inflightMu.Unlock()
		if _, dup := inflight[idKey]; dup {
			return 0, -32600, false
		}
		if isTool && inflightToolCount >= maxInflightToolCalls {
			return 0, -32000, false
		}
		tok := tokenSeq.Add(1)
		inflight[idKey] = inflightEntry{
			token:          tok,
			cancel:         cancel,
			clientCanceled: clientCanceled,
			isTool:         isTool,
		}
		if isTool {
			inflightToolCount++
		}
		return tok, 0, true
	}

	outQ := newOutboundQueue(writerQueueCapacity, maxQueuedBytes)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			msg, ok := outQ.pop()
			if !ok {
				return
			}
			_, err := stdout.Write(msg.payload)
			releaseID(msg.releaseID, msg.token)
			if err != nil {
				setWriteErr(err)
				sessionCancel()
				for _, rem := range outQ.drainRemaining() {
					releaseID(rem.releaseID, rem.token)
				}
				return
			}
		}
	}()

	encodeResp := func(resp rpcResponse) ([]byte, error) {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return nil, err
		}
		return bicis.EscapeJSONDisplayControls(buf.Bytes()), nil
	}

	sendWithRelease := func(resp rpcResponse, idKey string, tok uint64) error {
		if err := getWriteErr(); err != nil {
			releaseID(idKey, tok)
			return err
		}
		payload, err := encodeResp(resp)
		if err != nil {
			releaseID(idKey, tok)
			return err
		}
		err = outQ.enqueue(sessionCtx, outboundMsg{
			payload:   payload,
			releaseID: idKey,
			token:     tok,
		}, opts.writeAdmissionTimeout, writerDone, getWriteErr)
		if err != nil {
			releaseID(idKey, tok)
			return err
		}
		return nil
	}

	sendNull := func(resp rpcResponse) error {
		return sendWithRelease(resp, "", 0)
	}

	// sendInline reserves idKey until the writer finishes delivering resp.
	// If idKey collides with an already-active request, emits a null-ID -32600 rejection instead.
	sendInline := func(idKey string, resp rpcResponse) error {
		tok, code, ok := reserveID(idKey, nil, nil, false)
		if !ok {
			if code == -32600 {
				return sendNull(rpcResponse{
					JSONRPC: "2.0",
					ID:      json.RawMessage("null"),
					Error:   &rpcError{Code: -32600, Message: "invalid request: duplicate active request id"},
				})
			}
		}
		return sendWithRelease(resp, idKey, tok)
	}

	events := make(chan readEvent, 1)
	go readFrames(sessionCtx, stdin, events)

	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

	waitWorkers := func(deadline time.Time, boundedDrain bool) (timedOut bool) {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		if !boundedDrain {
			sessionCancel()
			<-done
			return false
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			sessionCancel()
			<-done
			return true
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		select {
		case <-done:
			return false
		case <-ctx.Done():
			sessionCancel()
			<-done
			return false
		case <-timer.C:
			sessionCancel()
			<-done
			return true
		}
	}

	shutdown := func(drain time.Duration) error {
		boundedDrain := drain > 0
		var deadline time.Time
		if boundedDrain {
			deadline = time.Now().Add(drain)
		}
		workersTimedOut := waitWorkers(deadline, boundedDrain)
		outQ.close()

		flushWait := opts.writeShutdownTimeout
		if boundedDrain && ctx.Err() == nil {
			if rem := time.Until(deadline); rem > flushWait {
				flushWait = rem
			}
		}

		writerFinished := false
		timer := time.NewTimer(flushWait)
		defer timer.Stop()
		select {
		case <-writerDone:
			writerFinished = true
		case <-ctx.Done():
			// Give a brief grace window for writer if it is not blocked.
			grace := time.NewTimer(opts.writeShutdownTimeout)
			defer grace.Stop()
			select {
			case <-writerDone:
				writerFinished = true
			case <-grace.C:
			}
		case <-timer.C:
		}

		if werr := getWriteErr(); werr != nil {
			return werr
		}
		if !writerFinished {
			sessionCancel()
			for _, rem := range outQ.drainRemaining() {
				releaseID(rem.releaseID, rem.token)
			}
			return errors.New("stdout flush timed out during shutdown with undelivered data")
		}
		if outQ.hasUndelivered() {
			return errors.New("shutdown aborted with undelivered stdout data")
		}
		if workersTimedOut {
			return errors.New("in-flight tool call did not complete before EOF drain timeout")
		}
		return nil
	}

	failAndShutdown := func(err error) error {
		sessionCancel()
		if werr := shutdown(0); werr != nil && err == nil {
			return werr
		}
		if err != nil {
			return err
		}
		return getWriteErr()
	}

	const maxChildDepth = maxJSONValidationDepth - 1

	for {
		var ev readEvent
		var ok bool
		select {
		case <-sessionCtx.Done():
			return shutdown(0)
		case ev, ok = <-events:
			if !ok {
				return shutdown(opts.eofDrainTimeout)
			}
		}

		if ev.err != nil {
			if werr := shutdown(0); werr != nil {
				return werr
			}
			return ev.err
		}
		if ev.tooLarge {
			if err := sendNull(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: frame exceeds %d-byte limit", maxFrameBytes)},
			}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}

		trimmed := trimJSONWhitespace(ev.line)
		if len(trimmed) == 0 {
			continue
		}
		if !utf8.Valid(trimmed) {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}
		if !json.Valid(trimmed) {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: malformed JSON"}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}
		if trimmed[0] != '{' {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: expected JSON object"}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}

		raw, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}

		idRaw, hasID := raw["id"]
		var idKey string
		var validID bool
		if hasID {
			idKey, validID = canonicalRequestID(idRaw)
		}

		// Validate non-params extension members uniformly (nesting depth <= 64 from root + no unpaired surrogates).
		extErr := error(nil)
		for k, v := range raw {
			if k == "jsonrpc" || k == "method" || k == "id" || k == "params" {
				continue
			}
			if bicis.HasUnpairedSurrogateEscape(v) {
				extErr = errors.New("unpaired UTF-16 surrogate escape")
				break
			}
			if err := validateJSONStreaming(sessionCtx, v, maxChildDepth); err != nil {
				if sessionCtx.Err() != nil {
					return shutdown(0)
				}
				extErr = err
				break
			}
		}
		if extErr != nil {
			if hasID && validID {
				if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: " + extErr.Error()}}); err != nil {
					return failAndShutdown(err)
				}
			} else {
				if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + extErr.Error()}}); err != nil {
					return failAndShutdown(err)
				}
			}
			continue
		}

		var jrpc string
		if rawJrpc, ok := raw["jsonrpc"]; !ok || bicis.HasUnpairedSurrogateEscape(rawJrpc) || json.Unmarshal(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: jsonrpc must be \"2.0\""}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || bicis.HasUnpairedSurrogateEscape(rawMethod) || json.Unmarshal(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}

		if !hasID {
			if method == "notifications/cancelled" {
				if p, ok := raw["params"]; ok && !bicis.HasUnpairedSurrogateEscape(p) {
					if err := validateJSONStreaming(sessionCtx, p, maxChildDepth); err == nil {
						if key, ok := parseCancelledNotificationParams(p); ok {
							inflightMu.Lock()
							if entry, exists := inflight[key]; exists && entry.isTool {
								if entry.clientCanceled != nil {
									entry.clientCanceled.Store(true)
								}
								if entry.cancel != nil {
									entry.cancel()
								}
							}
							inflightMu.Unlock()
						}
					}
				}
			}
			continue
		}

		if !validID {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a string or integer"}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}

		// Reject collisions against any active (in-flight or queued) request ID with a null-ID -32600 error
		// so the server NEVER emits a second terminal response attributable to the first ID.
		inflightMu.Lock()
		_, dupInflight := inflight[idKey]
		inflightMu.Unlock()
		if dupInflight {
			if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate active request id"}}); err != nil {
				return failAndShutdown(err)
			}
			continue
		}

		params, hasParams := raw["params"]
		if hasParams {
			if bicis.HasUnpairedSurrogateEscape(params) {
				if serr := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: unpaired UTF-16 surrogate escape"}}); serr != nil {
					return failAndShutdown(serr)
				}
				continue
			}
			if err := validateJSONStreaming(sessionCtx, params, maxChildDepth); err != nil {
				if sessionCtx.Err() != nil {
					return shutdown(0)
				}
				if serr := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}); serr != nil {
					return failAndShutdown(serr)
				}
				continue
			}
		}

		switch method {
		case "initialize":
			if initialized {
				if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}); err != nil {
					return failAndShutdown(err)
				}
				continue
			}
			resp, okInit := handleInitialize(idRaw, version, params, hasParams)
			if okInit {
				initialized = true
			}
			if err := sendInline(idKey, resp); err != nil {
				return failAndShutdown(err)
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}); serr != nil {
						return failAndShutdown(serr)
					}
					continue
				}
			}
			if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}); err != nil {
				return failAndShutdown(err)
			}

		case "tools/list":
			if !initialized {
				if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					return failAndShutdown(err)
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}); serr != nil {
						return failAndShutdown(serr)
					}
					continue
				}
			}
			if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}); err != nil {
				return failAndShutdown(err)
			}

		case "tools/call":
			if !initialized {
				if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					return failAndShutdown(err)
				}
				continue
			}
			if !hasParams {
				if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}); err != nil {
					return failAndShutdown(err)
				}
				continue
			}

			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			clientCanceled := &atomic.Bool{}

			tok, errCode, okReserve := reserveID(idKey, cancel, clientCanceled, true)
			if !okReserve {
				cancel()
				if errCode == -32600 {
					if err := sendNull(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate active request id"}}); err != nil {
						return failAndShutdown(err)
					}
					continue
				}
				if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}); err != nil {
					return failAndShutdown(err)
				}
				continue
			}

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				handedToWriter := false
				defer func() {
					cancel()
					if !handedToWriter {
						releaseID(idKey, tok)
					}
				}()

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						if sendWithRelease(toolJSONResponse(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true), idKey, tok) == nil {
							handedToWriter = true
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					if sendWithRelease(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true), idKey, tok) == nil {
						handedToWriter = true
					}
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				if sendWithRelease(resp, idKey, tok) == nil {
					handedToWriter = true
				}
			}()

		default:
			if err := sendInline(idKey, rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", method)}}); err != nil {
				return failAndShutdown(err)
			}
		}
	}
}

func readFrames(ctx context.Context, r io.Reader, out chan<- readEvent) {
	defer close(out)
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer

	for {
		buf.Reset()
		tooLarge := false
		for {
			chunk, err := br.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes+2 {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				continue
			}
			if err != nil {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				if errors.Is(err, io.EOF) {
					if tooLarge {
						select {
						case out <- readEvent{tooLarge: true}:
						case <-ctx.Done():
						}
					} else if buf.Len() > 0 {
						line := append([]byte(nil), buf.Bytes()...)
						select {
						case out <- readEvent{line: line}:
						case <-ctx.Done():
						}
					}
					return
				}
				select {
				case out <- readEvent{err: err}:
				case <-ctx.Done():
				}
				return
			}

			if !tooLarge {
				if len(chunk) > 0 && chunk[len(chunk)-1] == '\n' {
					chunk = chunk[:len(chunk)-1]
				}
				if buf.Len()+len(chunk) > maxFrameBytes+1 {
					tooLarge = true
					buf.Reset()
				} else {
					buf.Write(chunk)
					b := buf.Bytes()
					if len(b) > 0 && b[len(b)-1] == '\r' {
						buf.Truncate(len(b) - 1)
					}
					if buf.Len() > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					}
				}
			}

			ev := readEvent{tooLarge: tooLarge}
			if !tooLarge {
				ev.line = append([]byte(nil), buf.Bytes()...)
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			break
		}
	}
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && isJSONWhitespace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONWhitespace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	if trimmed[0] == '"' {
		if bicis.HasUnpairedSurrogateEscape(trimmed) {
			return "", false
		}
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return "", false
		}
		return "s:" + s, true
	}
	if (trimmed[0] >= '0' && trimmed[0] <= '9') || trimmed[0] == '-' {
		n, err := bicis.ParseExactJSONInt64(trimmed)
		if err != nil {
			return "", false
		}
		return "n:" + strconv.FormatInt(n, 10), true
	}
	return "", false
}

func parseCancelledNotificationParams(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return "", false
	}
	var reqIDRaw json.RawMessage
	var hasReqID bool
	for k, v := range fields {
		switch k {
		case "requestId":
			reqIDRaw = v
			hasReqID = true
		case "reason":
			if _, err := decodeString(v, "reason"); err != nil {
				return "", false
			}
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return "", false
			}
		default:
			return "", false
		}
	}
	if !hasReqID {
		return "", false
	}
	return canonicalRequestID(reqIDRaw)
}

func parseObjectNoDuplicateKeys(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected string key")
		}
		if _, exists := fields[key]; exists {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("unterminated JSON object")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("unexpected trailing tokens")
	}
	return fields, nil
}

type jsonContainerFrame struct {
	kind      byte // '{' or '['
	expectKey bool
	seenKeys  map[string]struct{}
}

func validateJSONStreaming(ctx context.Context, raw []byte, maxDepth int) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var stack []jsonContainerFrame
	tokensSeen := 0
	sawRoot := false

	for {
		if ctx != nil && tokensSeen&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if !sawRoot || len(stack) != 0 {
				return errors.New("unexpected EOF in JSON value")
			}
			return nil
		}
		if err != nil {
			return err
		}
		tokensSeen++

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{
					kind:      '{',
					expectKey: true,
					seenKeys:  make(map[string]struct{}),
				})
			case '[':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{kind: '['})
			case '}':
				if len(stack) == 0 || stack[len(stack)-1].kind != '{' {
					return errors.New("mismatched closing brace")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
				}
			case ']':
				if len(stack) == 0 || stack[len(stack)-1].kind != '[' {
					return errors.New("mismatched closing bracket")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
				}
			default:
				return fmt.Errorf("unexpected JSON delimiter %q", delim)
			}
			continue
		}

		sawRoot = true
		if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
			top := &stack[len(stack)-1]
			if top.expectKey {
				key, ok := tok.(string)
				if !ok {
					return errors.New("expected string key")
				}
				if _, dup := top.seenKeys[key]; dup {
					return fmt.Errorf("duplicate key %q", key)
				}
				top.seenKeys[key] = struct{}{}
				top.expectKey = false
			} else {
				top.expectKey = true
			}
		}
	}
}

func validateMetaObject(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("_meta must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	if v, ok := fields["progressToken"]; ok && !isValidProgressToken(v) {
		return errors.New("_meta.progressToken must be a string or integer")
	}
	return nil
}

func isValidProgressToken(raw json.RawMessage) bool {
	tv := trimJSONWhitespace(raw)
	if len(tv) == 0 {
		return false
	}
	if tv[0] == '"' {
		if bicis.HasUnpairedSurrogateEscape(tv) {
			return false
		}
		var s string
		return json.Unmarshal(tv, &s) == nil
	}
	if (tv[0] >= '0' && tv[0] <= '9') || tv[0] == '-' {
		_, err := bicis.ParseExactJSONInt64(tv)
		return err == nil
	}
	return false
}

func validateEmptyObjectParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if k != "_meta" {
			return fmt.Errorf("unexpected parameter %q", k)
		}
		if err := validateMetaObject(v); err != nil {
			return err
		}
	}
	return nil
}

func validateToolsListParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		switch k {
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return err
			}
		case "cursor":
			s, err := decodeString(v, "cursor")
			if err != nil {
				return errors.New("cursor must be a string")
			}
			if s != "" {
				return errors.New("invalid cursor: tools/list does not support pagination")
			}
		default:
			return fmt.Errorf("unexpected parameter %q", k)
		}
	}
	return nil
}

func validateClientCapabilities(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("capabilities must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	if rawRoots, ok := fields["roots"]; ok {
		tr := trimJSONWhitespace(rawRoots)
		if len(tr) == 0 || tr[0] != '{' {
			return errors.New("capabilities.roots must be a JSON object")
		}
		rootsFields, err := parseObjectNoDuplicateKeys(tr)
		if err != nil {
			return fmt.Errorf("capabilities.roots: %w", err)
		}
		if rawLC, okLC := rootsFields["listChanged"]; okLC {
			tlc := trimJSONWhitespace(rawLC)
			if !bytes.Equal(tlc, []byte("true")) && !bytes.Equal(tlc, []byte("false")) {
				return errors.New("capabilities.roots.listChanged must be a boolean")
			}
		}
	}
	for _, key := range []string{"sampling", "elicitation", "experimental"} {
		if rawVal, ok := fields[key]; ok {
			tv := trimJSONWhitespace(rawVal)
			if len(tv) == 0 || tv[0] != '{' {
				return fmt.Errorf("capabilities.%s must be a JSON object", key)
			}
		}
	}
	return nil
}

func handleInitialize(id json.RawMessage, version string, rawParams json.RawMessage, hasParams bool) (rpcResponse, bool) {
	if !hasParams {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: params object is required"}}, false
	}
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: expected JSON object"}}, false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	if rawMeta, ok := fields["_meta"]; ok {
		if err := validateMetaObject(rawMeta); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
		}
	}
	rawProto, okProto := fields["protocolVersion"]
	if !okProto {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	protoReq, err := decodeString(rawProto, "protocolVersion")
	if err != nil || strings.TrimSpace(protoReq) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	rawCaps, okCaps := fields["capabilities"]
	if !okCaps {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities must be a JSON object"}}, false
	}
	if err := validateClientCapabilities(rawCaps); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	rawClient, okClient := fields["clientInfo"]
	trimmedClient := trimJSONWhitespace(rawClient)
	if !okClient || len(trimmedClient) == 0 || trimmedClient[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo must be a JSON object"}}, false
	}
	clientFields, err := parseObjectNoDuplicateKeys(trimmedClient)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	rn, okN := clientFields["name"]
	if !okN {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	clientName, err := decodeString(rn, "clientInfo.name")
	if err != nil || strings.TrimSpace(clientName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	rv, okV := clientFields["version"]
	if !okV {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}
	clientVer, err := decodeString(rv, "clientInfo.version")
	if err != nil || strings.TrimSpace(clientVer) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}

	proto := defaultProtocolVersion
	if supportedProtocolVersions[protoReq] {
		proto = protoReq
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: map[string]any{
			"protocolVersion": proto,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "bicis-cli", "version": version},
		},
	}, true
}

func listTools() []toolDefinition {
	ro := toolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: false,
		IdempotentHint:  true,
		OpenWorldHint:   true,
	}

	return []toolDefinition{
		{
			Name:        "bicis_list_systems",
			Description: "List the 25 Spanish GBFS bike-sharing systems in the embedded MobilityData registry (offline; 23 municipal/metropolitan services, lovesharing commercial Canarias network, and bizkaibizi4 demo feed excluded from unscoped nearby; Barcelona Bicing excluded per issue #267). Optionally filter by city, region, or GBFS version.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"city":    map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "Optional city or system name filter (accent-insensitive substring)."},
					"region":  map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "Optional autonomous community filter (accent-insensitive substring, e.g. 'Pais Vasco', 'Andalucia')."},
					"version": map[string]any{"type": "string", "enum": bicis.ValidGBFSVersions, "description": "Optional GBFS version filter: '2.3' or '3.0'."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "bicis_list_stations",
			Description: "Fetch live stations and real-time bike/dock availability for one Spanish public bike-sharing system (merging GBFS station_information and station_status across v2.3 and v3.0 feeds), with optional filtering, sorting, and pagination.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"system"},
				"properties": map[string]any{
					"system":       map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "System ID or name (e.g. 'bicimad', 'valenbisi', 'bizi', 'sevici', 'ambici', 'mugibike')."},
					"query":        map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "Optional accent-insensitive substring filter on station name, address, short_name, or station_id."},
					"min_bikes":    map[string]any{"type": "integer", "minimum": 0, "maximum": 100000, "description": "Optional minimum bikes/vehicles available."},
					"min_docks":    map[string]any{"type": "integer", "minimum": 0, "maximum": 100000, "description": "Optional minimum docks available."},
					"renting_only": map[string]any{"type": "boolean", "description": "When true, only include stations with is_renting=true."},
					"sort":         map[string]any{"type": "string", "enum": bicis.ValidStationSorts, "description": "Sort order: name (default), bikes, docks, or capacity."},
					"limit":        map[string]any{"type": "integer", "minimum": 0, "maximum": 5000, "description": "Maximum stations to return (default 50; 0 returns all matching rows after offset; positive max 5000)."},
					"offset":       map[string]any{"type": "integer", "minimum": 0, "maximum": 100000, "description": "Client-side pagination offset (default 0)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "bicis_station_status",
			Description: "Fetch live merged metadata and availability status (bikes, docks, capacity, renting/returning flags, vehicle types, and timestamp) for one specific station_id within a Spanish public bike-sharing system.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"system", "station_id"},
				"properties": map[string]any{
					"system":     map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "System ID or name (e.g. 'bicimad', 'valenbisi')."},
					"station_id": map[string]any{"type": "string", "minLength": 1, "maxLength": 128, "description": "Exact station_id returned by bicis_list_stations or bicis_nearby_stations."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "bicis_nearby_stations",
			Description: "Find the nearest live public bike-sharing stations around Spain WGS84 coordinates (lat [26, 45], lon [-20, 6]) using full-precision Haversine distance. Queries only candidate systems near the requested area unless a single system is specified.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"lat", "lon"},
				"properties": map[string]any{
					"lat":       map[string]any{"type": "number", "minimum": 26, "maximum": 45, "description": "Latitude in WGS84 degrees within Spain bounds [26, 45]."},
					"lon":       map[string]any{"type": "number", "minimum": -20, "maximum": 6, "description": "Longitude in WGS84 degrees within Spain bounds [-20, 6]."},
					"radius_km": map[string]any{"type": "number", "exclusiveMinimum": 0, "maximum": 50, "description": "Search radius in kilometers (default 1.0, max 50)."},
					"system":    map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "Optional system ID to restrict search to one system."},
					"min_bikes": map[string]any{"type": "integer", "minimum": 0, "maximum": 100000, "description": "Optional minimum bikes/vehicles available."},
					"min_docks": map[string]any{"type": "integer", "minimum": 0, "maximum": 100000, "description": "Optional minimum docks available."},
					"limit":     map[string]any{"type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum nearby stations to return (default 10, range 1..200)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "bicis_system_summary",
			Description: "Fetch live aggregate availability statistics for one Spanish public bike-sharing system (total stations, active renting/returning counts, total bikes/docks available, disabled counts, total capacity, and feed TTL/freshness).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"system"},
				"properties": map[string]any{
					"system": map[string]any{"type": "string", "minLength": 1, "maxLength": 200, "description": "System ID or name (e.g. 'bicimad', 'valenbisi', 'ambici')."},
				},
			},
			Annotations: ro,
		},
	}
}

func parseStrictArgs(raw json.RawMessage, allowed map[string]bool) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	if trimmed[0] != '{' {
		return nil, errors.New("arguments must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return nil, err
	}
	for k, v := range fields {
		if !allowed[k] {
			return nil, fmt.Errorf("unknown argument %q", k)
		}
		if bytes.Equal(trimJSONWhitespace(v), []byte("null")) {
			return nil, fmt.Errorf("argument %q must not be null", k)
		}
	}
	return fields, nil
}

func decodeString(raw json.RawMessage, name string) (string, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", fmt.Errorf("argument %q must be a string", name)
	}
	if bicis.HasUnpairedSurrogateEscape(trimmed) {
		return "", fmt.Errorf("argument %q contains an unpaired UTF-16 surrogate escape", name)
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", fmt.Errorf("argument %q must be a string", name)
	}
	return s, nil
}

func decodeRequiredNonBlank(fields map[string]json.RawMessage, name string, maxLen int) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("%s is required", name)
	}
	s, err := decodeString(raw, name)
	if err != nil {
		return "", err
	}
	if bicis.HasInvalidInputText(s) {
		return "", fmt.Errorf("%s must not contain control characters", name)
	}
	if maxLen > 0 && utf8.RuneCountInString(s) > maxLen {
		return "", fmt.Errorf("%s must be at most %d characters", name, maxLen)
	}
	if strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("%s must not be blank", name)
	}
	return s, nil
}

func decodeOptionalNonBlank(fields map[string]json.RawMessage, name string, maxLen int) (string, bool, error) {
	raw, ok := fields[name]
	if !ok {
		return "", false, nil
	}
	s, err := decodeString(raw, name)
	if err != nil {
		return "", false, err
	}
	if bicis.HasInvalidInputText(s) {
		return "", false, fmt.Errorf("%s must not contain control characters", name)
	}
	if maxLen > 0 && utf8.RuneCountInString(s) > maxLen {
		return "", false, fmt.Errorf("%s must be at most %d characters", name, maxLen)
	}
	if strings.TrimSpace(s) == "" {
		return "", false, fmt.Errorf("%s must not be blank", name)
	}
	return s, true, nil
}

func decodeIntegral(raw json.RawMessage, name string, minVal, maxVal int) (int, error) {
	trimmed := trimJSONWhitespace(raw)
	n, err := bicis.ParseExactJSONInt64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be an integer", name)
	}
	if n < int64(minVal) || n > int64(maxVal) {
		return 0, fmt.Errorf("argument %q must be an integer between %d and %d", name, minVal, maxVal)
	}
	return int(n), nil
}

func decodeNumber(raw json.RawMessage, name string) (float64, error) {
	trimmed := trimJSONWhitespace(raw)
	v, err := bicis.ParseExactJSONFloat64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be a finite number", name)
	}
	return v, nil
}

func decodeBool(raw json.RawMessage, name string) (bool, error) {
	trimmed := trimJSONWhitespace(raw)
	if bytes.Equal(trimmed, []byte("true")) {
		return true, nil
	}
	if bytes.Equal(trimmed, []byte("false")) {
		return false, nil
	}
	return false, fmt.Errorf("argument %q must be a boolean", name)
}

func invalidParamsError(id json.RawMessage, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + msg}}
}

func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	safeBytes := bicis.EscapeJSONDisplayControls(b)
	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: string(safeBytes)}},
			IsError: isError,
		},
	}
	if !isError {
		if len(safeBytes) > maxMCPResponseBytes {
			return oversizedToolError(id)
		}
		if wire, merr := json.Marshal(resp); merr != nil || len(wire) > maxMCPResponseBytes {
			return oversizedToolError(id)
		}
	}
	return resp
}

func oversizedToolError(id json.RawMessage) rpcResponse {
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "response_too_large",
			"message": fmt.Sprintf("tool response exceeded %d-byte safety limit (use limit/offset or narrower filters)", maxMCPResponseBytes),
		},
	}, true)
}

func mapDomainError(id json.RawMessage, err error) rpcResponse {
	var valErr *bicis.ValidationError
	if errors.As(err, &valErr) {
		return invalidParamsError(id, valErr.Message)
	}
	var nfErr *bicis.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    nfErr.ErrorCode(),
				"message": nfErr.Message,
			},
		}, true)
	}
	var upErr *bicis.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		errObj := map[string]any{
			"code":    code,
			"message": upErr.Error(),
		}
		if upErr.StatusCode > 0 {
			errObj["status_code"] = upErr.StatusCode
		}
		if upErr.RetryAfter != "" {
			errObj["retry_after"] = upErr.RetryAfter
		}
		return toolJSONResponse(id, map[string]any{"error": errObj}, true)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": "request timed out",
			},
		}, true)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": err.Error(),
		},
	}, true)
}

func handleToolCall(ctx context.Context, client *bicis.Client, id json.RawMessage, rawParams json.RawMessage) rpcResponse {
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: expected JSON object"}}
	}
	topFields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
	}
	for k, v := range topFields {
		switch k {
		case "name", "arguments":
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
			}
		default:
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", k)}}
		}
	}
	rawName, okName := topFields["name"]
	if !okName {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	toolName, err := decodeString(rawName, "name")
	if err != nil || strings.TrimSpace(toolName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	rawArgs := topFields["arguments"]

	switch toolName {
	case "bicis_list_systems":
		fields, err := parseStrictArgs(rawArgs, map[string]bool{"city": true, "region": true, "version": true})
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		var filter bicis.SystemFilter
		if v, ok, err := decodeOptionalNonBlank(fields, "city", maxMCPQueryLen); err != nil {
			return invalidParamsError(id, err.Error())
		} else if ok {
			filter.City = v
		}
		if v, ok, err := decodeOptionalNonBlank(fields, "region", maxMCPQueryLen); err != nil {
			return invalidParamsError(id, err.Error())
		} else if ok {
			filter.Region = v
		}
		if r, ok := fields["version"]; ok {
			v, err := decodeString(r, "version")
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			if !mcpAllowedVersions[v] {
				return invalidParamsError(id, "version must be 2.3 or 3.0")
			}
			filter.Version = v
		}
		res, err := client.Systems(filter)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "bicis_list_stations":
		allowed := map[string]bool{
			"system": true, "query": true, "min_bikes": true, "min_docks": true,
			"renting_only": true, "sort": true, "limit": true, "offset": true,
		}
		fields, err := parseStrictArgs(rawArgs, allowed)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		system, err := decodeRequiredNonBlank(fields, "system", maxMCPQueryLen)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		opts := bicis.StationsOptions{Sort: "name", Limit: defaultMCPStationsLimit}
		if v, ok, err := decodeOptionalNonBlank(fields, "query", maxMCPQueryLen); err != nil {
			return invalidParamsError(id, err.Error())
		} else if ok {
			opts.Query = v
		}
		if r, ok := fields["min_bikes"]; ok {
			v, err := decodeIntegral(r, "min_bikes", 0, 100000)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.MinBikes = &v
		}
		if r, ok := fields["min_docks"]; ok {
			v, err := decodeIntegral(r, "min_docks", 0, 100000)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.MinDocks = &v
		}
		if r, ok := fields["renting_only"]; ok {
			v, err := decodeBool(r, "renting_only")
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.RentingOnly = v
		}
		if r, ok := fields["sort"]; ok {
			v, err := decodeString(r, "sort")
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			if !mcpAllowedSorts[v] {
				return invalidParamsError(id, "sort must be name, bikes, docks, or capacity")
			}
			opts.Sort = v
		}
		if r, ok := fields["limit"]; ok {
			v, err := decodeIntegral(r, "limit", 0, 5000)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.Limit = v
		}
		if r, ok := fields["offset"]; ok {
			v, err := decodeIntegral(r, "offset", 0, 100000)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.Offset = v
		}
		if err := bicis.ValidateStationsOptions(system, opts); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.Stations(ctx, system, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "bicis_station_status":
		fields, err := parseStrictArgs(rawArgs, map[string]bool{"system": true, "station_id": true})
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		system, err := decodeRequiredNonBlank(fields, "system", maxMCPQueryLen)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		stationID, err := decodeRequiredNonBlank(fields, "station_id", maxMCPStationIDLen)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if err := bicis.ValidateStationStatusArgs(system, stationID); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.StationStatus(ctx, system, stationID)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "bicis_nearby_stations":
		allowed := map[string]bool{
			"lat": true, "lon": true, "radius_km": true, "system": true,
			"min_bikes": true, "min_docks": true, "limit": true,
		}
		fields, err := parseStrictArgs(rawArgs, allowed)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		rawLat, okLat := fields["lat"]
		if !okLat {
			return invalidParamsError(id, "lat is required")
		}
		lat, err := decodeNumber(rawLat, "lat")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		rawLon, okLon := fields["lon"]
		if !okLon {
			return invalidParamsError(id, "lon is required")
		}
		lon, err := decodeNumber(rawLon, "lon")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		opts := bicis.NearbyOptions{
			RadiusKm: defaultMCPNearbyRadiusKm,
			Limit:    defaultMCPNearbyLimit,
		}
		if r, ok := fields["radius_km"]; ok {
			v, err := decodeNumber(r, "radius_km")
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.RadiusKm = v
		}
		if v, ok, err := decodeOptionalNonBlank(fields, "system", maxMCPQueryLen); err != nil {
			return invalidParamsError(id, err.Error())
		} else if ok {
			opts.System = v
		}
		if r, ok := fields["min_bikes"]; ok {
			v, err := decodeIntegral(r, "min_bikes", 0, 100000)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.MinBikes = &v
		}
		if r, ok := fields["min_docks"]; ok {
			v, err := decodeIntegral(r, "min_docks", 0, 100000)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.MinDocks = &v
		}
		if r, ok := fields["limit"]; ok {
			v, err := decodeIntegral(r, "limit", 1, 200)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			opts.Limit = v
		}
		if err := bicis.ValidateNearbyOptions(lat, lon, opts); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.Nearby(ctx, lat, lon, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "bicis_system_summary":
		fields, err := parseStrictArgs(rawArgs, map[string]bool{"system": true})
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		system, err := decodeRequiredNonBlank(fields, "system", maxMCPQueryLen)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Summary(ctx, system)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", toolName)}}
	}
}
