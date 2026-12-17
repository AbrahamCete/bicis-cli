package bicis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPTimeout   = 20 * time.Second
	defaultRetryDelay    = 400 * time.Millisecond
	maxRetryAfterSecs    = 5
	maxRetryAfterDelay   = time.Duration(maxRetryAfterSecs) * time.Second
	maxRetryAfterHintLen = 64
	maxRedirects         = 4
	maxResponseBytes     = 16 << 20 // 16 MiB decompressed cap
	maxNearbyConcurrency = 4
	userAgent            = "bicis-cli/0.1 (+https://github.com/AbrahamCete/bicis-cli)"
)

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL configures a loopback-only base URL override for local offline testing.
// When set, system `<id>` discovery routes to `<baseURL>/<id>/gbfs.json` and all feed URLs
// and redirects are constrained strictly to that loopback origin with proxies disabled.
// Invalid or empty values fail closed with a ValidationError on any network call.
func WithBaseURL(raw string) ClientOption {
	return func(c *Client) {
		canon, err := ValidateLoopbackBaseURL(raw)
		if err != nil {
			c.baseURL = ""
			c.baseURLErr = err
			return
		}
		c.baseURL = canon
		c.baseURLErr = nil
	}
}

// WithHTTPClient injects a custom *http.Client (tests/custom transport).
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.customHTTPClient = hc
		}
	}
}

// WithRetryDelay overrides transient retry backoff (0 disables sleep in tests).
func WithRetryDelay(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.retryDelay = d
		}
	}
}

// WithNowFunc overrides the current clock for deterministic Retry-After tests.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.nowFunc = fn
		}
	}
}

// Client is a hardened read-only HTTP client for Spain's 25 public GBFS bike-sharing feeds.
type Client struct {
	baseURL          string
	baseURLErr       error
	baseTransport    http.RoundTripper
	customHTTPClient *http.Client
	retryDelay       time.Duration
	nowFunc          func() time.Time
}

// NewClient constructs a hardened read-only GBFS client.
func NewClient(opts ...ClientOption) *Client {
	c := &Client{
		retryDelay: defaultRetryDelay,
		nowFunc:    time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}

	if c.customHTTPClient != nil {
		if c.customHTTPClient.Transport != nil {
			c.baseTransport = c.customHTTPClient.Transport
		} else {
			c.baseTransport = http.DefaultTransport
		}
		return c
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	if c.baseURL != "" && isLoopbackURL(c.baseURL) {
		// Loopback overrides must never leak through HTTP_PROXY/HTTPS_PROXY
		// and must only dial verified loopback addresses on every hop.
		tr.Proxy = nil
		tr.DialContext = makeLoopbackDialContext(tr.DialContext)
	}
	c.baseTransport = tr
	return c
}

func isLoopbackURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	return isLoopbackHost(u.Hostname())
}

func makeLoopbackDialContext(baseDial func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if baseDial == nil {
		d := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		baseDial = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || !isLoopbackHost(host) {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback transport refused non-loopback dial target"}}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback transport refused non-loopback IP"}}
			}
			return baseDial(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, "localhost")
		if err != nil {
			return nil, err
		}
		var lastErr error
		dialed := false
		for _, ipAddr := range ips {
			if !ipAddr.IP.IsLoopback() {
				continue
			}
			dialed = true
			conn, derr := baseDial(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		if !dialed {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "localhost did not resolve to a loopback IP"}}
		}
		return nil, lastErr
	}
}

func canonicalPort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if equalFoldASCII(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

type originPolicy struct {
	allowedScheme       string
	allowedPort         string
	allowedHosts        []string
	allowedPathPrefixes []string
	loopbackMode        bool
}

func (p originPolicy) validateTenantPath(u *url.URL) bool {
	if len(p.allowedPathPrefixes) == 0 {
		return true
	}
	if strings.Contains(u.Path, "\\") || strings.Contains(u.RawPath, "\\") {
		return false
	}
	escapedLower := strings.ToLower(u.EscapedPath())
	if strings.Contains(escapedLower, "%2e") || strings.Contains(escapedLower, "%2f") || strings.Contains(escapedLower, "%5c") {
		return false
	}
	for _, seg := range strings.Split(u.Path, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	for _, prefix := range p.allowedPathPrefixes {
		if strings.HasPrefix(u.Path, prefix) {
			return true
		}
	}
	return false
}

func (p originPolicy) validateURL(raw string, label string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || HasInvalidInputText(trimmed) {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("invalid %s URL from upstream discovery", label)}}
	}
	if strings.Contains(trimmed, "#") {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream %s URL contained fragment (blocked)", label)}}
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("malformed %s URL from upstream discovery", label)}}
	}
	if u.User != nil {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream %s URL contained credentials (blocked)", label)}}
	}
	if !equalFoldASCII(u.Scheme, p.allowedScheme) {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream %s URL used disallowed scheme (blocked)", label)}}
	}
	if canonicalPort(u) != p.allowedPort {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream %s URL used disallowed port (blocked)", label)}}
	}
	host := u.Hostname()
	hostAllowed := false
	for _, ah := range p.allowedHosts {
		if equalFoldASCII(host, ah) {
			hostAllowed = true
			break
		}
	}
	if !hostAllowed {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream %s URL targeted unverified origin host (blocked)", label)}}
	}
	if !p.validateTenantPath(u) {
		return nil, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream %s URL targeted unverified system path on shared origin (blocked)", label)}}
	}

	u.Scheme = strings.ToLower(u.Scheme)
	if p.loopbackMode {
		canonHost := canonicalLoopbackHost(host)
		if port := u.Port(); port != "" {
			u.Host = net.JoinHostPort(canonHost, port)
		} else if strings.Contains(canonHost, ":") {
			u.Host = "[" + canonHost + "]"
		} else {
			u.Host = canonHost
		}
	}
	return u, nil
}

func (p originPolicy) checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) > maxRedirects {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream exceeded redirect limit"}}
	}
	if req.URL == nil {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect target could not be verified"}}
	}
	if req.URL.User != nil {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained credentials (blocked)"}}
	}
	if !equalFoldASCII(req.URL.Scheme, p.allowedScheme) {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-scheme redirect (blocked)"}}
	}
	if canonicalPort(req.URL) != p.allowedPort {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
	}
	host := req.URL.Hostname()
	hostAllowed := false
	for _, ah := range p.allowedHosts {
		if equalFoldASCII(host, ah) {
			hostAllowed = true
			break
		}
	}
	if !hostAllowed {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
	}
	if !p.validateTenantPath(req.URL) {
		return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-system redirect on shared origin (blocked)"}}
	}

	req.URL.Scheme = strings.ToLower(req.URL.Scheme)
	if p.loopbackMode {
		canonHost := canonicalLoopbackHost(host)
		if port := req.URL.Port(); port != "" {
			req.URL.Host = net.JoinHostPort(canonHost, port)
		} else if strings.Contains(canonHost, ":") {
			req.URL.Host = "[" + canonHost + "]"
		} else {
			req.URL.Host = canonHost
		}
	}
	return nil
}

func (c *Client) systemEndpointAndPolicy(sys SystemInfo) (string, originPolicy, error) {
	if c.baseURLErr != nil {
		return "", originPolicy{}, c.baseURLErr
	}
	if c.baseURL != "" {
		baseU, err := url.Parse(c.baseURL)
		if err != nil || baseU.Host == "" {
			return "", originPolicy{}, &ValidationError{Message: "invalid BICIS_BASE_URL"}
		}
		host := canonicalLoopbackHost(baseU.Hostname())
		pol := originPolicy{
			allowedScheme: strings.ToLower(baseU.Scheme),
			allowedPort:   canonicalPort(baseU),
			allowedHosts:  []string{host},
			loopbackMode:  isLoopbackHost(host),
		}
		discURL := c.baseURL + "/" + sys.ID + "/gbfs.json"
		return discURL, pol, nil
	}

	discU, err := url.Parse(sys.DiscoveryURL)
	if err != nil || discU.Host == "" || !equalFoldASCII(discU.Scheme, "https") {
		return "", originPolicy{}, &UpstreamError{Message: fmt.Sprintf("registry discovery URL for %s is invalid", sys.ID)}
	}
	allowedHosts := make([]string, 0, len(sys.AllowedHosts)+1)
	seen := make(map[string]bool)
	addHost := func(h string) {
		h = strings.ToLower(strings.TrimSpace(h))
		if h != "" && !seen[h] {
			seen[h] = true
			allowedHosts = append(allowedHosts, h)
		}
	}
	addHost(discU.Hostname())
	for _, h := range sys.AllowedHosts {
		addHost(h)
	}
	pol := originPolicy{
		allowedScheme:       "https",
		allowedPort:         canonicalPort(discU),
		allowedHosts:        allowedHosts,
		allowedPathPrefixes: append([]string(nil), sys.AllowedPathPrefixes...),
		loopbackMode:        false,
	}
	return sys.DiscoveryURL, pol, nil
}

// Systems returns the filtered static registry of Spain's 25 public bike-sharing systems (no network I/O).
func (c *Client) Systems(filter SystemFilter) (*SystemsResult, error) {
	return ListSystems(filter)
}

type systemSnapshot struct {
	System          SystemInfo
	Feed            FeedMetadata
	Stations        []Station
	OrphanStatusIDs map[string]bool
	Warnings        []string
}

func isBlockedError(err error) bool {
	var ue *UpstreamError
	return errors.As(err, &ue) && ue.Blocked
}

func isRentingExplicitlyClosed(st Station) bool {
	return (st.IsInstalled != nil && !*st.IsInstalled) || (st.IsRenting != nil && !*st.IsRenting)
}

func isReturningExplicitlyClosed(st Station) bool {
	return (st.IsInstalled != nil && !*st.IsInstalled) || (st.IsReturning != nil && !*st.IsReturning)
}

func resolveConsistentGBFSVersion(sysID, discVer, infoVer, statusVer, fallback string) (string, error) {
	declared := ""
	for _, v := range []string{discVer, infoVer, statusVer} {
		if v == "" {
			continue
		}
		if !isSupportedGBFSVersion(v) {
			return "", &UpstreamError{Message: fmt.Sprintf("GBFS feeds for %s declared unsupported version %q", sysID, v)}
		}
		if declared != "" && declared != v {
			return "", &UpstreamError{Message: fmt.Sprintf("GBFS feeds for %s declared conflicting versions (%s vs %s)", sysID, declared, v)}
		}
		declared = v
	}
	if declared != "" {
		return declared, nil
	}
	return fallback, nil
}

func (c *Client) fetchSystemSnapshot(ctx context.Context, sys SystemInfo) (*systemSnapshot, error) {
	discURL, policy, err := c.systemEndpointAndPolicy(sys)
	if err != nil {
		return nil, err
	}

	discBody, err := c.getJSON(ctx, discURL, policy, sys.ID+"/gbfs.json")
	if err != nil {
		return nil, err
	}
	disc, err := decodeDiscovery(discBody)
	if err != nil {
		return nil, err
	}

	infoRawURL, okInfo := disc.Feeds["station_information"]
	if !okInfo {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS discovery for %s omitted station_information feed", sys.ID)}
	}
	statusRawURL, okStatus := disc.Feeds["station_status"]
	if !okStatus {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS discovery for %s omitted station_status feed", sys.ID)}
	}

	infoU, err := policy.validateURL(infoRawURL, "station_information")
	if err != nil {
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		return nil, err
	}
	statusU, err := policy.validateURL(statusRawURL, "station_status")
	if err != nil {
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		return nil, err
	}

	pairCtx, pairCancel := context.WithCancel(ctx)
	defer pairCancel()

	var (
		infoBody   []byte
		statusBody []byte
		infoErr    error
		statusErr  error
		wg         sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		infoBody, infoErr = c.getJSON(pairCtx, infoU.String(), policy, sys.ID+"/station_information")
		if infoErr != nil {
			pairCancel()
		}
	}()
	go func() {
		defer wg.Done()
		statusBody, statusErr = c.getJSON(pairCtx, statusU.String(), policy, sys.ID+"/station_status")
		if statusErr != nil {
			pairCancel()
		}
	}()
	wg.Wait()

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if isBlockedError(infoErr) {
		return nil, infoErr
	}
	if isBlockedError(statusErr) {
		return nil, statusErr
	}
	if infoErr != nil {
		return nil, infoErr
	}
	if statusErr != nil {
		return nil, statusErr
	}

	infoFeed, err := decodeStationInformation(infoBody)
	if err != nil {
		return nil, err
	}
	fallbackVer := disc.Version
	if fallbackVer == "" {
		fallbackVer = infoFeed.Version
	}
	if fallbackVer == "" {
		fallbackVer = sys.GBFSVersion
	}
	statusFeed, err := decodeStationStatus(statusBody, fallbackVer)
	if err != nil {
		return nil, err
	}

	ver, err := resolveConsistentGBFSVersion(sys.ID, disc.Version, infoFeed.Version, statusFeed.Version, sys.GBFSVersion)
	if err != nil {
		return nil, err
	}
	if len(infoFeed.Stations) == 0 && len(statusFeed.ByID) > 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS snapshot for %s is unusable: station_information is empty while station_status reported %d station(s)", sys.ID, len(statusFeed.ByID))}
	}

	stations, orphanStatusIDs, mergeWarnings := mergeStations(sys, infoFeed, statusFeed)
	warnings := make([]string, 0, len(disc.Warnings)+len(mergeWarnings))
	warnings = append(warnings, disc.Warnings...)
	warnings = append(warnings, mergeWarnings...)

	feedMeta := FeedMetadata{
		GBFSVersion:          ver,
		TTL:                  statusFeed.TTL,
		LastUpdated:          statusFeed.LastUpdated,
		DiscoveryUpdated:     disc.LastUpdated,
		DiscoveryTTL:         disc.TTL,
		StationInfoUpdated:   infoFeed.LastUpdated,
		StationInfoTTL:       infoFeed.TTL,
		StationStatusUpdated: statusFeed.LastUpdated,
		StationStatusTTL:     statusFeed.TTL,
		DiscoveryURL:         sys.DiscoveryURL,
		BaseURLOverride:      c.baseURL != "",
	}

	return &systemSnapshot{
		System:          sys,
		Feed:            feedMeta,
		Stations:        stations,
		OrphanStatusIDs: orphanStatusIDs,
		Warnings:        warnings,
	}, nil
}

// Stations fetches live merged station information and availability for one Spanish system,
// applying client-side filtering, sorting, and pagination while warning if filters skip
// stations with missing availability counts or explicitly closed service flags.
func (c *Client) Stations(ctx context.Context, system string, opts StationsOptions) (*StationsResult, error) {
	if err := ValidateStationsOptions(system, opts); err != nil {
		return nil, err
	}
	if c.baseURLErr != nil {
		return nil, c.baseURLErr
	}
	sortKey, err := NormalizeStationSort(opts.Sort)
	if err != nil {
		return nil, err
	}
	sys, err := ResolveSystem(system)
	if err != nil {
		return nil, err
	}

	snap, err := c.fetchSystemSnapshot(ctx, sys)
	if err != nil {
		return nil, err
	}

	queryFold := FoldText(opts.Query)
	warnings := append([]string(nil), snap.Warnings...)
	matched := make([]Station, 0, len(snap.Stations))

	missingBikesFiltered := 0
	missingDocksFiltered := 0
	missingRentingFiltered := 0
	closedRentingFiltered := 0
	closedReturningFiltered := 0
	unknownRentingMatched := 0
	unknownReturningMatched := 0

	for _, st := range snap.Stations {
		if queryFold != "" {
			if !strings.Contains(FoldText(st.Name), queryFold) &&
				!strings.Contains(FoldText(st.Address), queryFold) &&
				!strings.Contains(FoldText(st.ShortName), queryFold) &&
				!strings.Contains(FoldText(st.StationID), queryFold) {
				continue
			}
		}
		if opts.RentingOnly {
			if st.IsRenting == nil {
				missingRentingFiltered++
				continue
			}
			if isRentingExplicitlyClosed(st) {
				continue
			}
		}
		if opts.MinBikes != nil {
			if st.BikesAvailable == nil {
				missingBikesFiltered++
				continue
			}
			if *st.BikesAvailable < *opts.MinBikes {
				continue
			}
			if *opts.MinBikes > 0 && isRentingExplicitlyClosed(st) {
				closedRentingFiltered++
				continue
			}
		}
		if opts.MinDocks != nil {
			if st.DocksAvailable == nil {
				missingDocksFiltered++
				continue
			}
			if *st.DocksAvailable < *opts.MinDocks {
				continue
			}
			if *opts.MinDocks > 0 && isReturningExplicitlyClosed(st) {
				closedReturningFiltered++
				continue
			}
		}
		if opts.MinBikes != nil && *opts.MinBikes > 0 && st.IsRenting == nil {
			unknownRentingMatched++
		}
		if opts.MinDocks != nil && *opts.MinDocks > 0 && st.IsReturning == nil {
			unknownReturningMatched++
		}
		matched = append(matched, st)
	}

	if missingRentingFiltered > 0 {
		warnings = append(warnings, formatStationMismatchWarning("is_renting", missingRentingFiltered))
	}
	if missingBikesFiltered > 0 {
		warnings = append(warnings, formatStationMismatchWarning("bikes_available", missingBikesFiltered))
	}
	if missingDocksFiltered > 0 {
		warnings = append(warnings, formatStationMismatchWarning("docks_available", missingDocksFiltered))
	}
	if closedRentingFiltered > 0 {
		warnings = append(warnings, fmt.Sprintf("excluded %d station(s) with physical bikes because is_renting=false or is_installed=false", closedRentingFiltered))
	}
	if closedReturningFiltered > 0 {
		warnings = append(warnings, fmt.Sprintf("excluded %d station(s) with physical docks because is_returning=false or is_installed=false", closedReturningFiltered))
	}
	if unknownRentingMatched > 0 {
		warnings = append(warnings, fmt.Sprintf("%d matched station(s) had unknown is_renting status", unknownRentingMatched))
	}
	if unknownReturningMatched > 0 {
		warnings = append(warnings, fmt.Sprintf("%d matched station(s) had unknown is_returning status", unknownReturningMatched))
	}

	sortStations(matched, sortKey)
	totalMatching := len(matched)

	start := opts.Offset
	if start > totalMatching {
		start = totalMatching
	}
	page := matched[start:]
	if opts.Limit > 0 && len(page) > opts.Limit {
		page = page[:opts.Limit]
	}
	if page == nil {
		page = []Station{}
	}

	return &StationsResult{
		System:        sys,
		Feed:          snap.Feed,
		Sort:          sortKey,
		TotalStations: len(snap.Stations),
		TotalMatching: totalMatching,
		Offset:        opts.Offset,
		Limit:         opts.Limit,
		Count:         len(page),
		Stations:      page,
		Warnings:      warnings,
		Source:        SourceRegistry,
	}, nil
}

// StationStatus fetches live merged status for one specific station_id within a system.
func (c *Client) StationStatus(ctx context.Context, system, stationID string) (*StationStatusResult, error) {
	if err := ValidateStationStatusArgs(system, stationID); err != nil {
		return nil, err
	}
	if c.baseURLErr != nil {
		return nil, c.baseURLErr
	}
	sys, err := ResolveSystem(system)
	if err != nil {
		return nil, err
	}
	targetID := strings.TrimSpace(stationID)

	snap, err := c.fetchSystemSnapshot(ctx, sys)
	if err != nil {
		return nil, err
	}
	for _, st := range snap.Stations {
		if st.StationID == targetID {
			return &StationStatusResult{
				System:   sys,
				Feed:     snap.Feed,
				Station:  st,
				Warnings: snap.Warnings,
				Source:   SourceRegistry,
			}, nil
		}
	}
	if snap.OrphanStatusIDs[targetID] {
		return nil, &UpstreamError{
			Message: fmt.Sprintf("station %q appeared in station_status without matching station_information in system %q", targetID, sys.ID),
		}
	}
	return nil, &NotFoundError{
		Code:    "not_found",
		Message: fmt.Sprintf("station %q not found in system %q", targetID, sys.ID),
	}
}

// Nearby searches for live stations within radiusKm of (lat, lon) across either one specified
// system or all eligible candidate Spanish systems intersecting radiusKm + coverage radius.
// Per-system errors are reported honestly in Warnings; if all candidate systems fail or the
// caller explicitly cancels the context, an error is returned.
func (c *Client) Nearby(ctx context.Context, lat, lon float64, opts NearbyOptions) (*NearbyResult, error) {
	if opts.RadiusKm == 0 {
		opts.RadiusKm = 1.0
	}
	if opts.Limit == 0 {
		opts.Limit = 10
	}
	if err := ValidateNearbyOptions(lat, lon, opts); err != nil {
		return nil, err
	}
	if c.baseURLErr != nil {
		return nil, c.baseURLErr
	}

	var candidates []SystemInfo
	var notes []string
	if strings.TrimSpace(opts.System) != "" {
		sys, err := ResolveSystem(opts.System)
		if err != nil {
			return nil, err
		}
		candidates = []SystemInfo{sys}
	} else {
		candidates = SelectNearbyCandidates(lat, lon, opts.RadiusKm)
		if excluded := SelectExcludedNearbySystems(lat, lon, opts.RadiusKm); len(excluded) > 0 {
			notes = append(notes, fmt.Sprintf("excluded non-default demo/pilot system(s) from unscoped nearby discovery: %s (pass --system <id> to query explicitly)", strings.Join(excluded, ", ")))
		}
	}

	candIDs := make([]string, len(candidates))
	for i, s := range candidates {
		candIDs[i] = s.ID
	}

	if len(candidates) == 0 {
		notes = append(notes, "no registered public bike-sharing system operates near these coordinates (note: Barcelona Bicing is excluded per issue #267)")
		return &NearbyResult{
			Lat:              lat,
			Lon:              lon,
			RadiusKm:         opts.RadiusKm,
			CandidateSystems: []string{},
			SystemsQueried:   0,
			SystemsSucceeded: 0,
			SystemsFailed:    0,
			TotalMatching:    0,
			Limit:            opts.Limit,
			Count:            0,
			Stations:         []NearbyStation{},
			Notes:            notes,
			Source:           SourceRegistry,
		}, nil
	}

	type fetchOutcome struct {
		sys  SystemInfo
		snap *systemSnapshot
		err  error
	}
	outcomes := make([]fetchOutcome, len(candidates))
	sem := make(chan struct{}, maxNearbyConcurrency)
	var wg sync.WaitGroup
	for i, sys := range candidates {
		wg.Add(1)
		go func(idx int, s SystemInfo) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				outcomes[idx] = fetchOutcome{sys: s, err: ctx.Err()}
				return
			}
			snap, err := c.fetchSystemSnapshot(ctx, s)
			outcomes[idx] = fetchOutcome{sys: s, snap: snap, err: err}
		}(i, sys)
	}
	wg.Wait()

	// Explicit caller cancellation (e.g. SIGTERM/SIGINT) must never masquerade as partial success.
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err()
	}

	var (
		warnings                []string
		matched                 []NearbyStation
		succeeded               int
		failed                  int
		firstErr                error
		skippedInvalidCoords    int
		missingBikesFiltered    int
		missingDocksFiltered    int
		closedRentingFiltered   int
		closedReturningFiltered int
		unknownRentingMatched   int
		unknownReturningMatched int
	)
	systemFeeds := make(map[string]SystemFeedSummary, len(candidates))

	for _, oc := range outcomes {
		if oc.err != nil {
			failed++
			if firstErr == nil {
				firstErr = oc.err
			}
			warnings = append(warnings, fmt.Sprintf("system %s failed: %s", oc.sys.ID, oc.err.Error()))
			continue
		}
		succeeded++
		systemFeeds[oc.sys.ID] = SystemFeedSummary{
			SystemID:             oc.sys.ID,
			GBFSVersion:          oc.snap.Feed.GBFSVersion,
			StationStatusUpdated: oc.snap.Feed.StationStatusUpdated,
			StationStatusTTL:     oc.snap.Feed.StationStatusTTL,
			StationInfoUpdated:   oc.snap.Feed.StationInfoUpdated,
			StationInfoTTL:       oc.snap.Feed.StationInfoTTL,
			DiscoveryUpdated:     oc.snap.Feed.DiscoveryUpdated,
			DiscoveryTTL:         oc.snap.Feed.DiscoveryTTL,
			BaseURLOverride:      oc.snap.Feed.BaseURLOverride,
		}
		for _, w := range oc.snap.Warnings {
			warnings = append(warnings, fmt.Sprintf("%s: %s", oc.sys.ID, w))
		}
		for _, st := range oc.snap.Stations {
			if st.Lat == nil || st.Lon == nil || !isStationCoordInSpain(*st.Lat, *st.Lon) {
				skippedInvalidCoords++
				continue
			}
			distKm := HaversineKm(lat, lon, *st.Lat, *st.Lon)
			if distKm > opts.RadiusKm {
				continue
			}
			if opts.MinBikes != nil {
				if st.BikesAvailable == nil {
					missingBikesFiltered++
					continue
				}
				if *st.BikesAvailable < *opts.MinBikes {
					continue
				}
				if *opts.MinBikes > 0 && isRentingExplicitlyClosed(st) {
					closedRentingFiltered++
					continue
				}
			}
			if opts.MinDocks != nil {
				if st.DocksAvailable == nil {
					missingDocksFiltered++
					continue
				}
				if *st.DocksAvailable < *opts.MinDocks {
					continue
				}
				if *opts.MinDocks > 0 && isReturningExplicitlyClosed(st) {
					closedReturningFiltered++
					continue
				}
			}
			if opts.MinBikes != nil && *opts.MinBikes > 0 && st.IsRenting == nil {
				unknownRentingMatched++
			}
			if opts.MinDocks != nil && *opts.MinDocks > 0 && st.IsReturning == nil {
				unknownReturningMatched++
			}
			matched = append(matched, NearbyStation{
				Station:    st,
				DistanceKm: distKm,
				DistanceM:  int(math.Round(distKm * 1000)),
			})
		}
	}

	if succeeded == 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(candidates) == 1 && firstErr != nil {
			return nil, firstErr
		}
		return nil, &UpstreamError{
			Message: fmt.Sprintf("all %d candidate bike-sharing system(s) failed (%s)", failed, strings.Join(warnings, "; ")),
		}
	}

	if skippedInvalidCoords > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d station(s) with missing or out-of-Spain coordinates during nearby calculation", skippedInvalidCoords))
	}
	if missingBikesFiltered > 0 {
		warnings = append(warnings, formatStationMismatchWarning("bikes_available", missingBikesFiltered))
	}
	if missingDocksFiltered > 0 {
		warnings = append(warnings, formatStationMismatchWarning("docks_available", missingDocksFiltered))
	}
	if closedRentingFiltered > 0 {
		warnings = append(warnings, fmt.Sprintf("excluded %d station(s) with physical bikes because is_renting=false or is_installed=false", closedRentingFiltered))
	}
	if closedReturningFiltered > 0 {
		warnings = append(warnings, fmt.Sprintf("excluded %d station(s) with physical docks because is_returning=false or is_installed=false", closedReturningFiltered))
	}
	if unknownRentingMatched > 0 {
		warnings = append(warnings, fmt.Sprintf("%d matched station(s) had unknown is_renting status", unknownRentingMatched))
	}
	if unknownReturningMatched > 0 {
		warnings = append(warnings, fmt.Sprintf("%d matched station(s) had unknown is_returning status", unknownReturningMatched))
	}

	// Rank and limit by full-precision unrounded Haversine distance.
	sort.SliceStable(matched, func(i, j int) bool {
		if matched[i].DistanceKm != matched[j].DistanceKm {
			return matched[i].DistanceKm < matched[j].DistanceKm
		}
		if matched[i].SystemID != matched[j].SystemID {
			return matched[i].SystemID < matched[j].SystemID
		}
		return matched[i].StationID < matched[j].StationID
	})

	totalMatching := len(matched)
	if len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}
	if matched == nil {
		matched = []NearbyStation{}
	}

	return &NearbyResult{
		Lat:              lat,
		Lon:              lon,
		RadiusKm:         opts.RadiusKm,
		CandidateSystems: candIDs,
		SystemsQueried:   len(candidates),
		SystemsSucceeded: succeeded,
		SystemsFailed:    failed,
		SystemFeeds:      systemFeeds,
		TotalMatching:    totalMatching,
		Limit:            opts.Limit,
		Count:            len(matched),
		Stations:         matched,
		Warnings:         warnings,
		Notes:            notes,
		Source:           SourceRegistry,
	}, nil
}

// Summary fetches live feeds for one system and computes honest aggregate statistics,
// separating physical inventory from usable (actively renting/returning) availability,
// exposing per-metric reporting coverage, and checking all sums against integer overflow.
func (c *Client) Summary(ctx context.Context, system string) (*SystemSummary, error) {
	if err := validateSystemToken(system); err != nil {
		return nil, err
	}
	if c.baseURLErr != nil {
		return nil, c.baseURLErr
	}
	sys, err := ResolveSystem(system)
	if err != nil {
		return nil, err
	}
	snap, err := c.fetchSystemSnapshot(ctx, sys)
	if err != nil {
		return nil, err
	}

	sum := &SystemSummary{
		System:        sys,
		Feed:          snap.Feed,
		TotalStations: len(snap.Stations),
		Warnings:      append([]string(nil), snap.Warnings...),
		Source:        SourceRegistry,
	}

	var (
		bikesAvailSum       int
		bikesAvailOverflow  bool
		usableBikesSum      int
		usableBikesOverflow bool
		bikesDisSum         int
		bikesDisOverflow    bool
		docksAvailSum       int
		docksAvailOverflow  bool
		usableDocksSum      int
		usableDocksOverflow bool
		docksDisSum         int
		docksDisOverflow    bool
		capSum              int
		capOverflow         bool
		nonRentingStations  int
		nonReturningStation int
	)

	for _, st := range snap.Stations {
		if st.HasStatus {
			sum.StationsWithStatus++
		}
		if st.IsInstalled != nil {
			sum.StationsReportingInstalled++
			if *st.IsInstalled {
				sum.StationsInstalled++
			}
		}
		if st.IsRenting != nil {
			sum.StationsReportingRenting++
			if *st.IsRenting {
				sum.StationsRenting++
			}
		}
		if st.IsReturning != nil {
			sum.StationsReportingReturning++
			if *st.IsReturning {
				sum.StationsReturning++
			}
		}
		if st.BikesAvailable != nil {
			sum.StationsReportingBikes++
			if !bikesAvailOverflow {
				if next, ok := checkedAddNonNeg(bikesAvailSum, *st.BikesAvailable); ok {
					bikesAvailSum = next
				} else {
					bikesAvailOverflow = true
				}
			}
			if *st.BikesAvailable > 0 {
				sum.StationsWithBikes++
			}
		}
		if isRentingExplicitlyClosed(st) {
			sum.StationsReportingUsableBikes++
			if st.BikesAvailable != nil && *st.BikesAvailable > 0 {
				nonRentingStations++
			}
		} else if st.IsRenting != nil && *st.IsRenting && st.BikesAvailable != nil {
			sum.StationsReportingUsableBikes++
			if !usableBikesOverflow {
				if next, ok := checkedAddNonNeg(usableBikesSum, *st.BikesAvailable); ok {
					usableBikesSum = next
				} else {
					usableBikesOverflow = true
				}
			}
			if *st.BikesAvailable > 0 {
				sum.StationsWithUsableBikes++
			}
		}

		if st.BikesDisabled != nil {
			sum.StationsReportingBikesDisabled++
			if !bikesDisOverflow {
				if next, ok := checkedAddNonNeg(bikesDisSum, *st.BikesDisabled); ok {
					bikesDisSum = next
				} else {
					bikesDisOverflow = true
				}
			}
		}

		if st.DocksAvailable != nil {
			sum.StationsReportingDocks++
			if !docksAvailOverflow {
				if next, ok := checkedAddNonNeg(docksAvailSum, *st.DocksAvailable); ok {
					docksAvailSum = next
				} else {
					docksAvailOverflow = true
				}
			}
			if *st.DocksAvailable > 0 {
				sum.StationsWithDocks++
			}
		}
		if isReturningExplicitlyClosed(st) {
			sum.StationsReportingUsableDocks++
			if st.DocksAvailable != nil && *st.DocksAvailable > 0 {
				nonReturningStation++
			}
		} else if st.IsReturning != nil && *st.IsReturning && st.DocksAvailable != nil {
			sum.StationsReportingUsableDocks++
			if !usableDocksOverflow {
				if next, ok := checkedAddNonNeg(usableDocksSum, *st.DocksAvailable); ok {
					usableDocksSum = next
				} else {
					usableDocksOverflow = true
				}
			}
			if *st.DocksAvailable > 0 {
				sum.StationsWithUsableDocks++
			}
		}

		if st.DocksDisabled != nil {
			sum.StationsReportingDocksDisabled++
			if !docksDisOverflow {
				if next, ok := checkedAddNonNeg(docksDisSum, *st.DocksDisabled); ok {
					docksDisSum = next
				} else {
					docksDisOverflow = true
				}
			}
		}
		if st.Capacity != nil {
			sum.StationsReportingCapacity++
			if !capOverflow {
				if next, ok := checkedAddNonNeg(capSum, *st.Capacity); ok {
					capSum = next
				} else {
					capOverflow = true
				}
			}
		}
	}

	if sum.StationsReportingBikes > 0 {
		if bikesAvailOverflow {
			sum.Warnings = append(sum.Warnings, "omitted total_bikes_available because aggregate count exceeded representable integer range")
		} else {
			sum.TotalBikesAvailable = &bikesAvailSum
		}
	}
	if sum.StationsReportingUsableBikes > 0 {
		if usableBikesOverflow {
			sum.Warnings = append(sum.Warnings, "omitted usable_bikes_available because aggregate count exceeded representable integer range")
		} else {
			sum.UsableBikesAvailable = &usableBikesSum
		}
	}
	if sum.StationsReportingBikesDisabled > 0 {
		if bikesDisOverflow {
			sum.Warnings = append(sum.Warnings, "omitted total_bikes_disabled because aggregate count exceeded representable integer range")
		} else {
			sum.TotalBikesDisabled = &bikesDisSum
		}
	}
	if sum.StationsReportingDocks > 0 {
		if docksAvailOverflow {
			sum.Warnings = append(sum.Warnings, "omitted total_docks_available because aggregate count exceeded representable integer range")
		} else {
			sum.TotalDocksAvailable = &docksAvailSum
		}
	}
	if sum.StationsReportingUsableDocks > 0 {
		if usableDocksOverflow {
			sum.Warnings = append(sum.Warnings, "omitted usable_docks_available because aggregate count exceeded representable integer range")
		} else {
			sum.UsableDocksAvailable = &usableDocksSum
		}
	}
	if sum.StationsReportingDocksDisabled > 0 {
		if docksDisOverflow {
			sum.Warnings = append(sum.Warnings, "omitted total_docks_disabled because aggregate count exceeded representable integer range")
		} else {
			sum.TotalDocksDisabled = &docksDisSum
		}
	}
	if sum.StationsReportingCapacity > 0 {
		if capOverflow {
			sum.Warnings = append(sum.Warnings, "omitted total_capacity because aggregate count exceeded representable integer range")
		} else {
			sum.TotalCapacity = &capSum
		}
	}
	if nonRentingStations > 0 {
		sum.Warnings = append(sum.Warnings, fmt.Sprintf("%d non-renting/uninstalled station(s) hold physical bikes excluded from usable_bikes_available", nonRentingStations))
	}
	if nonReturningStation > 0 {
		sum.Warnings = append(sum.Warnings, fmt.Sprintf("%d non-returning/uninstalled station(s) hold physical docks excluded from usable_docks_available", nonReturningStation))
	}

	return sum, nil
}

func (c *Client) getJSON(ctx context.Context, endpoint string, policy originPolicy, routeLabel string) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHTTPTimeout)
		defer cancel()
	}

	hc := &http.Client{
		Transport:     c.baseTransport,
		CheckRedirect: policy.checkRedirect,
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, retryWait, err := c.doSingleGET(ctx, hc, endpoint, routeLabel)
		if err == nil {
			return body, nil
		}
		lastErr = err

		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == 0 {
			wait := retryWait
			if wait < 0 {
				return nil, err
			}
			if wait == 0 {
				wait = c.retryDelay
			}
			if wait > 0 {
				if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= wait {
					return nil, err
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				}
			}
		}
	}
	return nil, lastErr
}

func (c *Client) doSingleGET(ctx context.Context, hc *http.Client, endpoint, routeLabel string) ([]byte, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("failed to build request for %s", routeLabel)}}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)

	resp, err := hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, -1, nr
		}
		if isMalformedRedirectError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream returned malformed redirect target on %s", routeLabel)}}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, 0, context.DeadlineExceeded
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("network error fetching %s", routeLabel)}
	}
	defer resp.Body.Close()

	// Classify 403/429 immediately at headers with zero retries.
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		raHint, _, _ := parseRetryAfterHeaders(resp.Header.Values("Retry-After"), c.nowFunc())
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("upstream blocked or rate-limited %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		raHint, wait, ok := parseRetryAfterHeaders(resp.Header.Values("Retry-After"), c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: raHint,
				Message:    fmt.Sprintf("upstream service unavailable on %s (HTTP 503)", routeLabel),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("upstream service unavailable on %s (HTTP 503)", routeLabel),
		}
	}

	if resp.StatusCode == http.StatusInternalServerError || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
		return nil, 0, &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("upstream server error on %s (HTTP %d)", routeLabel, resp.StatusCode),
		}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("upstream returned unexpected HTTP %d on %s", resp.StatusCode, routeLabel),
		}}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", routeLabel)}
	}
	if len(body) > maxResponseBytes {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream response for %s exceeded %d-byte safety limit", routeLabel, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream response for %s contained invalid UTF-8", routeLabel)}}
	}

	trimmed := trimJSONWhitespace(body)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream response for %s was not valid JSON", routeLabel)}}
	}
	if HasUnpairedSurrogateEscape(trimmed) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream response for %s contained unpaired UTF-16 surrogate escape", routeLabel)}}
	}
	return trimmed, 0, nil
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n') {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n') {
		end--
	}
	return b[start:end]
}

func isMalformedRedirectError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		msg := strings.ToLower(urlErr.Err.Error())
		if strings.Contains(msg, "location") || strings.Contains(msg, "invalid url escape") || strings.Contains(msg, "missing protocol scheme") || strings.Contains(msg, "invalid port") {
			return true
		}
	}
	return false
}

// parseRetryAfterHeaders inspects all Retry-After header values per RFC 9110 §10.2.3.
// Fails closed on multiple/conflicting headers or invalid/oversized values.
func parseRetryAfterHeaders(values []string, now time.Time) (string, time.Duration, bool) {
	if len(values) == 0 {
		return "", 0, true
	}
	if len(values) > 1 {
		return "", -1, false
	}
	val := strings.TrimSpace(values[0])
	if val == "" {
		return "", -1, false
	}
	if len(val) > maxRetryAfterHintLen || HasInvalidInputText(val) {
		return "", -1, false
	}
	if isAllASCIIDigits(val) {
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return "", -1, false
		}
		if secs > maxRetryAfterSecs {
			return val, -1, false
		}
		return val, time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return val, 0, true
		}
		if d > maxRetryAfterDelay {
			return val, -1, false
		}
		return val, d, true
	}
	return "", -1, false
}
