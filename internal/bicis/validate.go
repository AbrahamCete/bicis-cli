package bicis

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// Spain geographic bounding box (including Canary Islands, Balearic Islands, Ceuta, and Melilla).
	SpainMinLat = 26.0
	SpainMaxLat = 45.0
	SpainMinLon = -20.0
	SpainMaxLon = 6.0

	maxQueryLen     = 200
	maxStationIDLen = 128
	maxLimitValue   = 5000
	maxOffsetValue  = 100000
	maxNearbyLimit  = 200
	maxNearbyRadius = 50.0
	maxAvailability = 100000
	earthRadiusKm   = 6371.0088
)

// HasInvalidInputText reports whether s contains invalid UTF-8 or ASCII/C1 control characters.
func HasInvalidInputText(s string) bool {
	if !utf8.ValidString(s) {
		return true
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return true
		}
	}
	return false
}

// EscapeJSONDisplayControls escapes C1 controls, DEL, BiDi directional overrides/isolates/marks,
// and Unicode line/paragraph separators inside already-encoded JSON bytes so terminal viewers
// cannot be spoofed while machine JSON decoders still recover the exact original string values.
func EscapeJSONDisplayControls(raw []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(raw))
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRune(raw[i:])
		if shouldEscapeDisplayRune(r) {
			fmt.Fprintf(&out, "\\u%04x", r)
		} else {
			out.Write(raw[i : i+size])
		}
		i += size
	}
	return out.Bytes()
}

func shouldEscapeDisplayRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

// HasUnpairedSurrogateEscape scans raw JSON bytes for unpaired UTF-16 surrogate escapes
// (\uD800..\uDBFF without a following \uDC00..\uDFFF, or a lone low surrogate \uDC00..\uDFFF).
func HasUnpairedSurrogateEscape(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !inString {
			if c == '"' {
				inString = true
			}
			continue
		}
		if c == '"' {
			inString = false
			continue
		}
		if c != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return false
		}
		next := raw[i+1]
		if next != 'u' {
			i++
			continue
		}
		if i+6 > len(raw) {
			return false
		}
		code, ok := parseHex4(raw[i+2 : i+6])
		if !ok {
			i++
			continue
		}
		if code >= 0xD800 && code <= 0xDBFF {
			// High surrogate: must be immediately followed by \uDC00..\uDFFF.
			if i+12 <= len(raw) && raw[i+6] == '\\' && raw[i+7] == 'u' {
				low, okLow := parseHex4(raw[i+8 : i+12])
				if okLow && low >= 0xDC00 && low <= 0xDFFF {
					i += 11
					continue
				}
			}
			return true
		}
		if code >= 0xDC00 && code <= 0xDFFF {
			return true
		}
		i += 5
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= uint16(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

// ParseExactJSONInt64 parses a JSON number token strictly into an exact int64,
// supporting exact integral exponents (e.g. 1e2 -> 100, 1.0 -> 1) while rejecting
// fractional values, huge exponents, non-numeric tokens, and int64 overflow.
func ParseExactJSONInt64(raw []byte) (int64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || len(s) > 64 {
		return 0, errors.New("invalid JSON integer")
	}
	if !isStrictJSONNumber(s) {
		return 0, errors.New("invalid JSON number syntax")
	}
	// Reject absurdly large exponents before big.Rat allocation.
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		expVal, err := strconv.Atoi(s[idx+1:])
		if err != nil || expVal > 30 || expVal < -30 {
			return 0, errors.New("JSON integer exponent out of bounds")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok || !rat.IsInt() {
		return 0, errors.New("expected exact integer")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, errors.New("integer out of int64 range")
	}
	return num.Int64(), nil
}

// ParseExactJSONFloat64 parses a strict JSON number token into a finite float64.
func ParseExactJSONFloat64(raw []byte) (float64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || len(s) > 64 || !isStrictJSONNumber(s) {
		return 0, errors.New("invalid JSON number")
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("number out of range")
	}
	if v == 0 {
		v = 0 // normalize -0.0 to 0.0
	}
	return v, nil
}

// ParseStrictDecimal parses a CLI decimal string strictly (base-10 decimal, optional leading '-',
// no NaN/Inf/hex/underscores/leading '+', finite float64).
func ParseStrictDecimal(raw, name string) (float64, error) {
	if HasInvalidInputText(raw) {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid %s: contains invalid UTF-8 or control characters", name)}
	}
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 64 {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid %s: must be a finite decimal number", name)}
	}
	if !isStrictJSONNumber(s) {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid %s %q: expected decimal number", name, raw)}
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid %s %q: number out of range", name, raw)}
	}
	if v == 0 {
		v = 0
	}
	return v, nil
}

// isStrictJSONNumber enforces RFC 8259 JSON number grammar.
func isStrictJSONNumber(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
		if i >= len(s) {
			return false
		}
	}
	if s[i] == '0' {
		i++
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return false
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return false
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	return i == len(s)
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// FoldText normalizes Spanish/Catalan/Basque/Galician text for accent-insensitive matching
// without external dependencies (handles both NFC precomposed and NFD combining marks).
func FoldText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		r = foldLatinRune(unicode.ToLower(r))
		if unicode.IsSpace(r) {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return strings.TrimSpace(b.String())
}

func foldLatinRune(r rune) rune {
	switch r {
	case 'á', 'à', 'ä', 'â', 'ã', 'å':
		return 'a'
	case 'é', 'è', 'ë', 'ê':
		return 'e'
	case 'í', 'ì', 'ï', 'î':
		return 'i'
	case 'ó', 'ò', 'ö', 'ô', 'õ':
		return 'o'
	case 'ú', 'ù', 'ü', 'û':
		return 'u'
	case 'ñ':
		return 'n'
	case 'ç':
		return 'c'
	case '·':
		return ' '
	default:
		return r
	}
}

// ValidateSpainCoords validates WGS84 coordinates against Spain bounds (peninsula, Balearics,
// Canaries, Ceuta, Melilla) and provides an explicit hint when lat and lon appear swapped.
func ValidateSpainCoords(lat, lon float64) error {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lon) || math.IsInf(lon, 0) {
		return &ValidationError{Message: "coordinates must be finite numbers"}
	}
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return &ValidationError{Message: fmt.Sprintf("coordinates out of WGS84 range (lat=%.6f, lon=%.6f)", lat, lon)}
	}
	inSpain := lat >= SpainMinLat && lat <= SpainMaxLat && lon >= SpainMinLon && lon <= SpainMaxLon
	if !inSpain {
		swappedInSpain := lon >= SpainMinLat && lon <= SpainMaxLat && lat >= SpainMinLon && lat <= SpainMaxLon
		if swappedInSpain {
			return &ValidationError{
				Message: fmt.Sprintf("coordinates (lat=%.6f, lon=%.6f) are outside Spain bounds (lat [%.0f, %.0f], lon [%.0f, %.0f]); lat and lon appear swapped — try --lat %.6f --lon %.6f",
					lat, lon, SpainMinLat, SpainMaxLat, SpainMinLon, SpainMaxLon, lon, lat),
			}
		}
		return &ValidationError{
			Message: fmt.Sprintf("coordinates (lat=%.6f, lon=%.6f) are outside Spain bounds (lat [%.0f, %.0f], lon [%.0f, %.0f])",
				lat, lon, SpainMinLat, SpainMaxLat, SpainMinLon, SpainMaxLon),
		}
	}
	return nil
}

// isStationCoordInSpain checks if a station's reported coordinates are finite and inside Spain bounds
// (excluding Null Island (0, 0) and out-of-country placeholder records).
func isStationCoordInSpain(lat, lon float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lon) || math.IsInf(lon, 0) {
		return false
	}
	return lat >= SpainMinLat && lat <= SpainMaxLat && lon >= SpainMinLon && lon <= SpainMaxLon
}

// HaversineKm computes full-precision great-circle distance in kilometers between two WGS84 points.
func HaversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const degToRad = math.Pi / 180.0
	dLat := (lat2 - lat1) * degToRad
	dLon := (lon2 - lon1) * degToRad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*degToRad)*math.Cos(lat2*degToRad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	if a < 0 {
		a = 0
	}
	if a > 1 {
		a = 1
	}
	return 2 * earthRadiusKm * math.Asin(math.Sqrt(a))
}

// ValidateLoopbackBaseURL strictly validates a BICIS_BASE_URL override for local testing only.
// Rejects empty/whitespace, non-loopback hosts, Unicode lookalikes, unbracketed IPv6 authorities,
// userinfo, queries, ForceQuery, fragments, empty ports, and invalid UTF-8/controls.
// Canonicalizes scheme and loopback host to lowercase ASCII so proxy/origin checks are uniform.
func ValidateLoopbackBaseURL(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "BICIS_BASE_URL must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "BICIS_BASE_URL must not be empty"}
	}
	if strings.Contains(trimmed, "#") {
		return "", &ValidationError{Message: "BICIS_BASE_URL must not contain a fragment"}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", &ValidationError{Message: "BICIS_BASE_URL is not a valid URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Message: "BICIS_BASE_URL must use http or https"}
	}
	if u.User != nil {
		return "", &ValidationError{Message: "BICIS_BASE_URL must not include credentials"}
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", &ValidationError{Message: "BICIS_BASE_URL must not include query parameters"}
	}
	if u.Fragment != "" {
		return "", &ValidationError{Message: "BICIS_BASE_URL must not include a fragment"}
	}
	if u.Host == "" {
		return "", &ValidationError{Message: "BICIS_BASE_URL must include a loopback host"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", &ValidationError{Message: "BICIS_BASE_URL must not contain an empty port"}
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", &ValidationError{Message: "BICIS_BASE_URL IPv6 addresses must be enclosed in brackets"}
	}
	host := u.Hostname()
	port := u.Port()
	if port != "" {
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: "BICIS_BASE_URL has an invalid port"}
		}
	}
	if !isLoopbackHost(host) {
		return "", &ValidationError{Message: "BICIS_BASE_URL is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
	}

	canonHost := canonicalLoopbackHost(host)
	u.Scheme = scheme
	if port != "" {
		u.Host = net.JoinHostPort(canonHost, port)
	} else if strings.Contains(canonHost, ":") {
		u.Host = "[" + canonHost + "]"
	} else {
		u.Host = canonHost
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func canonicalLoopbackHost(host string) string {
	if equalFoldASCII(host, "localhost") {
		return "localhost"
	}
	if ip := net.ParseIP(host); ip != nil {
		return strings.ToLower(ip.String())
	}
	return strings.ToLower(host)
}

func isLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// ValidateSystemFilter validates offline `systems` filter options.
func ValidateSystemFilter(f SystemFilter) error {
	if HasInvalidInputText(f.City) || utf8.RuneCountInString(f.City) > maxQueryLen {
		return &ValidationError{Message: "city filter must be valid UTF-8 (<= 200 chars) without control characters"}
	}
	if strings.TrimSpace(f.City) != "" && FoldText(f.City) == "" {
		return &ValidationError{Message: "city filter contains no searchable characters"}
	}
	if HasInvalidInputText(f.Region) || utf8.RuneCountInString(f.Region) > maxQueryLen {
		return &ValidationError{Message: "region filter must be valid UTF-8 (<= 200 chars) without control characters"}
	}
	if strings.TrimSpace(f.Region) != "" && FoldText(f.Region) == "" {
		return &ValidationError{Message: "region filter contains no searchable characters"}
	}
	if HasInvalidInputText(f.Version) {
		return &ValidationError{Message: "version filter must be valid UTF-8 without control characters"}
	}
	if v := strings.TrimSpace(f.Version); v != "" && v != "2.3" && v != "3.0" {
		return &ValidationError{Message: "version must be 2.3 or 3.0"}
	}
	return nil
}

// NormalizeStationSort validates and normalizes the sort key for `stations`.
func NormalizeStationSort(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "sort must be valid UTF-8 without control characters"}
	}
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "name", nil
	}
	switch s {
	case "name", "bikes", "docks", "capacity":
		return s, nil
	default:
		return "", &ValidationError{Message: "sort must be name, bikes, docks, or capacity"}
	}
}

// ValidateStationsOptions validates all arguments for `stations` pre-I/O.
func ValidateStationsOptions(system string, opts StationsOptions) error {
	if err := validateSystemToken(system); err != nil {
		return err
	}
	if HasInvalidInputText(opts.Query) || utf8.RuneCountInString(opts.Query) > maxQueryLen {
		return &ValidationError{Message: "query must be valid UTF-8 (<= 200 chars) without control characters"}
	}
	if strings.TrimSpace(opts.Query) != "" && FoldText(opts.Query) == "" {
		return &ValidationError{Message: "query filter contains no searchable characters"}
	}
	if opts.MinBikes != nil && (*opts.MinBikes < 0 || *opts.MinBikes > maxAvailability) {
		return &ValidationError{Message: fmt.Sprintf("min_bikes must be between 0 and %d", maxAvailability)}
	}
	if opts.MinDocks != nil && (*opts.MinDocks < 0 || *opts.MinDocks > maxAvailability) {
		return &ValidationError{Message: fmt.Sprintf("min_docks must be between 0 and %d", maxAvailability)}
	}
	if _, err := NormalizeStationSort(opts.Sort); err != nil {
		return err
	}
	if opts.Limit < 0 || opts.Limit > maxLimitValue {
		return &ValidationError{Message: fmt.Sprintf("limit must be between 0 and %d", maxLimitValue)}
	}
	if opts.Offset < 0 || opts.Offset > maxOffsetValue {
		return &ValidationError{Message: fmt.Sprintf("offset must be between 0 and %d", maxOffsetValue)}
	}
	return nil
}

// ValidateStationStatusArgs validates arguments for `status` pre-I/O.
func ValidateStationStatusArgs(system, stationID string) error {
	if err := validateSystemToken(system); err != nil {
		return err
	}
	if HasInvalidInputText(stationID) {
		return &ValidationError{Message: "station_id must be valid UTF-8 without control characters"}
	}
	if utf8.RuneCountInString(stationID) > maxStationIDLen {
		return &ValidationError{Message: fmt.Sprintf("station_id must be at most %d characters", maxStationIDLen)}
	}
	trimmed := strings.TrimSpace(stationID)
	if trimmed == "" {
		return &ValidationError{Message: fmt.Sprintf("station_id must be 1..%d non-blank characters", maxStationIDLen)}
	}
	return nil
}

// ValidateNearbyOptions validates coordinates and options for `nearby` pre-I/O.
func ValidateNearbyOptions(lat, lon float64, opts NearbyOptions) error {
	if err := ValidateSpainCoords(lat, lon); err != nil {
		return err
	}
	if math.IsNaN(opts.RadiusKm) || math.IsInf(opts.RadiusKm, 0) || opts.RadiusKm <= 0 || opts.RadiusKm > maxNearbyRadius {
		return &ValidationError{Message: fmt.Sprintf("radius_km must be greater than 0 and at most %.0f", maxNearbyRadius)}
	}
	if opts.System != "" {
		if err := validateSystemToken(opts.System); err != nil {
			return err
		}
	}
	if opts.MinBikes != nil && (*opts.MinBikes < 0 || *opts.MinBikes > maxAvailability) {
		return &ValidationError{Message: fmt.Sprintf("min_bikes must be between 0 and %d", maxAvailability)}
	}
	if opts.MinDocks != nil && (*opts.MinDocks < 0 || *opts.MinDocks > maxAvailability) {
		return &ValidationError{Message: fmt.Sprintf("min_docks must be between 0 and %d", maxAvailability)}
	}
	if opts.Limit < 1 || opts.Limit > maxNearbyLimit {
		return &ValidationError{Message: fmt.Sprintf("limit must be between 1 and %d", maxNearbyLimit)}
	}
	return nil
}

func validateSystemToken(system string) error {
	if HasInvalidInputText(system) {
		return &ValidationError{Message: "system must be valid UTF-8 without control characters"}
	}
	if utf8.RuneCountInString(system) > maxQueryLen {
		return &ValidationError{Message: fmt.Sprintf("system must be at most %d characters", maxQueryLen)}
	}
	trimmed := strings.TrimSpace(system)
	if trimmed == "" {
		return &ValidationError{Message: "system is required (run 'bicis systems' to list valid system IDs)"}
	}
	if FoldText(trimmed) == "" {
		return &ValidationError{Message: "system contains no searchable characters"}
	}
	return nil
}
