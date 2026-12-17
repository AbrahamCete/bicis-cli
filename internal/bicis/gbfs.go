package bicis

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	maxUpstreamJSONDepth = 32
	maxStationsPerSystem = 20000
)

type jsonStackFrame struct {
	kind      byte // '{' or '['
	expectKey bool
	seenKeys  map[string]struct{}
}

// validateUpstreamJSON performs a single-pass O(N) check enforcing max nesting depth
// and rejecting duplicate keys at every object depth.
func validateUpstreamJSON(raw []byte, maxDepth int) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var stack []jsonStackFrame
	sawRoot := false

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if !sawRoot || len(stack) != 0 {
				return errors.New("truncated JSON payload")
			}
			return nil
		}
		if err != nil {
			return err
		}

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonStackFrame{
					kind:      '{',
					expectKey: true,
					seenKeys:  make(map[string]struct{}),
				})
			case '[':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonStackFrame{kind: '['})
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
					return fmt.Errorf("duplicate JSON key %q", key)
				}
				top.seenKeys[key] = struct{}{}
				top.expectKey = false
			} else {
				top.expectKey = true
			}
		}
	}
}

type gbfsEnvelope struct {
	LastUpdated json.RawMessage `json:"last_updated"`
	TTL         json.RawMessage `json:"ttl"`
	Version     string          `json:"version"`
	Data        json.RawMessage `json:"data"`
}

type gbfsFeedEntry struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

type parsedDiscovery struct {
	Version     string
	TTL         *int
	LastUpdated string
	Feeds       map[string]string
}

// decodeDiscovery parses a GBFS auto-discovery `gbfs.json` document supporting both:
//   - GBFS v3.0: data.feeds[]
//   - GBFS v2.3: data.<lang>.feeds[] (preferring "es", then "en", then first alphabetical language)
func decodeDiscovery(body []byte) (*parsedDiscovery, error) {
	if err := validateUpstreamJSON(body, maxUpstreamJSONDepth); err != nil {
		return nil, &UpstreamError{Message: "GBFS discovery document is invalid JSON: " + err.Error()}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: "GBFS discovery document must be a JSON object"}
	}
	var env gbfsEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, &UpstreamError{Message: "failed to decode GBFS discovery envelope"}
	}
	dataTrim := trimJSONWhitespace(env.Data)
	if len(dataTrim) == 0 || dataTrim[0] != '{' {
		return nil, &UpstreamError{Message: "GBFS discovery document missing 'data' object"}
	}

	var dataObj map[string]json.RawMessage
	if err := json.Unmarshal(dataTrim, &dataObj); err != nil {
		return nil, &UpstreamError{Message: "GBFS discovery 'data' is not a valid JSON object"}
	}

	var feedList []gbfsFeedEntry
	if rawFeeds, ok := dataObj["feeds"]; ok {
		// GBFS v3.0 shape: data.feeds[]
		if err := json.Unmarshal(rawFeeds, &feedList); err != nil {
			return nil, &UpstreamError{Message: "GBFS v3.0 discovery 'data.feeds' is not a valid array"}
		}
	} else {
		// GBFS v2.3 shape: data.<lang>.feeds[]
		langKeys := make([]string, 0, len(dataObj))
		for k := range dataObj {
			langKeys = append(langKeys, k)
		}
		sort.Strings(langKeys)

		preferred := []string{"es", "en"}
		ordered := make([]string, 0, len(langKeys))
		seen := make(map[string]bool, len(langKeys))
		for _, p := range preferred {
			for _, k := range langKeys {
				if equalFoldASCII(k, p) && !seen[k] {
					ordered = append(ordered, k)
					seen[k] = true
				}
			}
		}
		for _, k := range langKeys {
			if !seen[k] {
				ordered = append(ordered, k)
				seen[k] = true
			}
		}

		found := false
		for _, lang := range ordered {
			rawLang := trimJSONWhitespace(dataObj[lang])
			if len(rawLang) == 0 || rawLang[0] != '{' {
				continue
			}
			var langObj struct {
				Feeds []gbfsFeedEntry `json:"feeds"`
			}
			if err := json.Unmarshal(rawLang, &langObj); err == nil && len(langObj.Feeds) > 0 {
				feedList = langObj.Feeds
				found = true
				break
			}
		}
		if !found {
			return nil, &UpstreamError{Message: "GBFS discovery document contains no feeds array"}
		}
	}

	feeds := make(map[string]string, len(feedList))
	for _, f := range feedList {
		name := strings.TrimSpace(f.Name)
		u := strings.TrimSpace(f.URL)
		if name == "" || u == "" {
			continue
		}
		if _, exists := feeds[name]; !exists {
			feeds[name] = u
		}
	}

	ttl, _ := parseOptionalNonNegInt(env.TTL)
	lastUpd, _ := parseGBFSTimestamp(env.LastUpdated)

	return &parsedDiscovery{
		Version:     strings.TrimSpace(env.Version),
		TTL:         ttl,
		LastUpdated: lastUpd,
		Feeds:       feeds,
	}, nil
}

type parsedStationInfo struct {
	StationID   string
	ShortName   string
	Name        string
	Address     string
	CrossStreet string
	PostCode    string
	Lat         *float64
	Lon         *float64
	Capacity    *int
	IsVirtual   *bool
	IsCharging  *bool
}

type parsedStationInfoFeed struct {
	Version     string
	TTL         *int
	LastUpdated string
	Stations    []parsedStationInfo
	Warnings    []string
}

type rawStationInfoItem struct {
	StationID   json.RawMessage `json:"station_id"`
	Name        json.RawMessage `json:"name"`
	ShortName   json.RawMessage `json:"short_name"`
	Address     json.RawMessage `json:"address"`
	CrossStreet json.RawMessage `json:"cross_street"`
	PostCode    json.RawMessage `json:"post_code"`
	Lat         json.RawMessage `json:"lat"`
	Lon         json.RawMessage `json:"lon"`
	Capacity    json.RawMessage `json:"capacity"`
	IsVirtual   json.RawMessage `json:"is_virtual_station"`
	IsCharging  json.RawMessage `json:"is_charging_station"`
}

func decodeStationInformation(body []byte) (*parsedStationInfoFeed, error) {
	if err := validateUpstreamJSON(body, maxUpstreamJSONDepth); err != nil {
		return nil, &UpstreamError{Message: "GBFS station_information is invalid JSON: " + err.Error()}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: "GBFS station_information must be a JSON object"}
	}
	var env gbfsEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, &UpstreamError{Message: "failed to decode GBFS station_information envelope"}
	}
	var data struct {
		Stations []json.RawMessage `json:"stations"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return nil, &UpstreamError{Message: "GBFS station_information missing valid 'data.stations' array"}
	}
	if data.Stations == nil {
		return nil, &UpstreamError{Message: "GBFS station_information missing 'data.stations' array"}
	}
	if len(data.Stations) > maxStationsPerSystem {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS station_information exceeded %d-station safety limit", maxStationsPerSystem)}
	}

	out := make([]parsedStationInfo, 0, len(data.Stations))
	var warnings []string
	skippedMalformed := 0
	badCoords := 0

	for _, rawElem := range data.Stations {
		trimmed := trimJSONWhitespace(rawElem)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			skippedMalformed++
			continue
		}
		var item rawStationInfoItem
		if err := json.Unmarshal(trimmed, &item); err != nil {
			skippedMalformed++
			continue
		}
		sid, ok := parseRequiredStringField(item.StationID)
		if !ok {
			skippedMalformed++
			continue
		}
		name := parseLocalizedText(item.Name)
		shortName := parseLocalizedText(item.ShortName)
		addr := parseLocalizedText(item.Address)
		cross := parseLocalizedText(item.CrossStreet)
		post := parseLocalizedText(item.PostCode)

		lat, latValid, latPresent := parseOptionalFloat(item.Lat)
		lon, lonValid, lonPresent := parseOptionalFloat(item.Lon)
		if (latPresent && !latValid) || (lonPresent && !lonValid) {
			badCoords++
			lat, lon = nil, nil
		} else if lat != nil && lon != nil {
			if *lat < -90 || *lat > 90 || *lon < -180 || *lon > 180 {
				badCoords++
				lat, lon = nil, nil
			}
		}

		capVal, _ := parseOptionalNonNegInt(item.Capacity)
		isVirt, _ := parseOptionalGBFSBool(item.IsVirtual)
		isChrg, _ := parseOptionalGBFSBool(item.IsCharging)

		out = append(out, parsedStationInfo{
			StationID:   sid,
			ShortName:   shortName,
			Name:        name,
			Address:     addr,
			CrossStreet: cross,
			PostCode:    post,
			Lat:         lat,
			Lon:         lon,
			Capacity:    capVal,
			IsVirtual:   isVirt,
			IsCharging:  isChrg,
		})
	}

	if len(data.Stations) > 0 && len(out) == 0 {
		return nil, &UpstreamError{Message: "GBFS station_information contained no usable station records"}
	}
	if skippedMalformed > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed station_information record(s) missing valid station_id", skippedMalformed))
	}
	if badCoords > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted invalid coordinates on %d station_information record(s)", badCoords))
	}

	ttl, _ := parseOptionalNonNegInt(env.TTL)
	lastUpd, _ := parseGBFSTimestamp(env.LastUpdated)
	return &parsedStationInfoFeed{
		Version:     strings.TrimSpace(env.Version),
		TTL:         ttl,
		LastUpdated: lastUpd,
		Stations:    out,
		Warnings:    warnings,
	}, nil
}

type parsedStationStatus struct {
	StationID             string
	BikesAvailable        *int
	BikesDisabled         *int
	DocksAvailable        *int
	DocksDisabled         *int
	IsInstalled           *bool
	IsRenting             *bool
	IsReturning           *bool
	LastReported          string
	VehicleTypesAvailable []VehicleTypeCount
}

type parsedStationStatusFeed struct {
	Version     string
	TTL         *int
	LastUpdated string
	ByID        map[string]parsedStationStatus
	Warnings    []string
}

type rawStationStatusItem struct {
	StationID             json.RawMessage `json:"station_id"`
	NumBikesAvailable     json.RawMessage `json:"num_bikes_available"`
	NumVehiclesAvailable  json.RawMessage `json:"num_vehicles_available"`
	NumBikesDisabled      json.RawMessage `json:"num_bikes_disabled"`
	NumVehiclesDisabled   json.RawMessage `json:"num_vehicles_disabled"`
	NumDocksAvailable     json.RawMessage `json:"num_docks_available"`
	NumDocksDisabled      json.RawMessage `json:"num_docks_disabled"`
	IsInstalled           json.RawMessage `json:"is_installed"`
	IsRenting             json.RawMessage `json:"is_renting"`
	IsReturning           json.RawMessage `json:"is_returning"`
	LastReported          json.RawMessage `json:"last_reported"`
	VehicleTypesAvailable json.RawMessage `json:"vehicle_types_available"`
}

func decodeStationStatus(body []byte) (*parsedStationStatusFeed, error) {
	if err := validateUpstreamJSON(body, maxUpstreamJSONDepth); err != nil {
		return nil, &UpstreamError{Message: "GBFS station_status is invalid JSON: " + err.Error()}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: "GBFS station_status must be a JSON object"}
	}
	var env gbfsEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, &UpstreamError{Message: "failed to decode GBFS station_status envelope"}
	}
	var data struct {
		Stations []json.RawMessage `json:"stations"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return nil, &UpstreamError{Message: "GBFS station_status missing valid 'data.stations' array"}
	}
	if data.Stations == nil {
		return nil, &UpstreamError{Message: "GBFS station_status missing 'data.stations' array"}
	}
	if len(data.Stations) > maxStationsPerSystem {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS station_status exceeded %d-station safety limit", maxStationsPerSystem)}
	}

	byID := make(map[string]parsedStationStatus, len(data.Stations))
	var warnings []string
	skippedMalformed := 0
	malformedCounts := 0

	for _, rawElem := range data.Stations {
		trimmed := trimJSONWhitespace(rawElem)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			skippedMalformed++
			continue
		}
		var item rawStationStatusItem
		if err := json.Unmarshal(trimmed, &item); err != nil {
			skippedMalformed++
			continue
		}
		sid, ok := parseRequiredStringField(item.StationID)
		if !ok {
			skippedMalformed++
			continue
		}

		// GBFS v3.0 uses num_vehicles_available; v2.3 uses num_bikes_available.
		// Never fabricate 0 when absent or null.
		var bikesAvail *int
		var bikesErr bool
		if isPresentNonNull(item.NumVehiclesAvailable) {
			bikesAvail, bikesErr = parseOptionalNonNegInt(item.NumVehiclesAvailable)
		} else if isPresentNonNull(item.NumBikesAvailable) {
			bikesAvail, bikesErr = parseOptionalNonNegInt(item.NumBikesAvailable)
		}
		if bikesErr {
			malformedCounts++
		}

		var bikesDis *int
		var bikesDisErr bool
		if isPresentNonNull(item.NumVehiclesDisabled) {
			bikesDis, bikesDisErr = parseOptionalNonNegInt(item.NumVehiclesDisabled)
		} else if isPresentNonNull(item.NumBikesDisabled) {
			bikesDis, bikesDisErr = parseOptionalNonNegInt(item.NumBikesDisabled)
		}
		if bikesDisErr {
			malformedCounts++
		}

		docksAvail, docksErr := parseOptionalNonNegInt(item.NumDocksAvailable)
		if docksErr {
			malformedCounts++
		}
		docksDis, docksDisErr := parseOptionalNonNegInt(item.NumDocksDisabled)
		if docksDisErr {
			malformedCounts++
		}

		isInst, _ := parseOptionalGBFSBool(item.IsInstalled)
		isRent, _ := parseOptionalGBFSBool(item.IsRenting)
		isRet, _ := parseOptionalGBFSBool(item.IsReturning)
		lastRep, _ := parseGBFSTimestamp(item.LastReported)
		vTypes := parseVehicleTypesAvailable(item.VehicleTypesAvailable)

		byID[sid] = parsedStationStatus{
			StationID:             sid,
			BikesAvailable:        bikesAvail,
			BikesDisabled:         bikesDis,
			DocksAvailable:        docksAvail,
			DocksDisabled:         docksDis,
			IsInstalled:           isInst,
			IsRenting:             isRent,
			IsReturning:           isRet,
			LastReported:          lastRep,
			VehicleTypesAvailable: vTypes,
		}
	}

	if len(data.Stations) > 0 && len(byID) == 0 {
		return nil, &UpstreamError{Message: "GBFS station_status contained no usable station records"}
	}
	if skippedMalformed > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed station_status record(s) missing valid station_id", skippedMalformed))
	}
	if malformedCounts > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted %d unparseable availability count field(s) in station_status", malformedCounts))
	}

	ttl, _ := parseOptionalNonNegInt(env.TTL)
	lastUpd, _ := parseGBFSTimestamp(env.LastUpdated)
	return &parsedStationStatusFeed{
		Version:     strings.TrimSpace(env.Version),
		TTL:         ttl,
		LastUpdated: lastUpd,
		ByID:        byID,
		Warnings:    warnings,
	}, nil
}

// mergeStations joins station_information and station_status by station_id while preserving
// missing availability counts as nil and warning honestly about unmatched rows.
func mergeStations(sys SystemInfo, info *parsedStationInfoFeed, status *parsedStationStatusFeed) ([]Station, []string) {
	warnings := make([]string, 0, len(info.Warnings)+len(status.Warnings)+2)
	warnings = append(warnings, info.Warnings...)
	warnings = append(warnings, status.Warnings...)

	merged := make([]Station, 0, len(info.Stations))
	seenInfo := make(map[string]bool, len(info.Stations))
	missingStatus := 0

	for _, si := range info.Stations {
		if seenInfo[si.StationID] {
			continue
		}
		seenInfo[si.StationID] = true

		st := Station{
			SystemID:    sys.ID,
			SystemName:  sys.Name,
			City:        sys.City,
			StationID:   si.StationID,
			ShortName:   si.ShortName,
			Name:        si.Name,
			Address:     si.Address,
			CrossStreet: si.CrossStreet,
			PostCode:    si.PostCode,
			Lat:         si.Lat,
			Lon:         si.Lon,
			Capacity:    si.Capacity,
			IsVirtual:   si.IsVirtual,
			IsCharging:  si.IsCharging,
		}
		if ss, ok := status.ByID[si.StationID]; ok {
			st.HasStatus = true
			st.BikesAvailable = ss.BikesAvailable
			st.BikesDisabled = ss.BikesDisabled
			st.DocksAvailable = ss.DocksAvailable
			st.DocksDisabled = ss.DocksDisabled
			st.IsInstalled = ss.IsInstalled
			st.IsRenting = ss.IsRenting
			st.IsReturning = ss.IsReturning
			st.LastReported = ss.LastReported
			st.VehicleTypesAvailable = ss.VehicleTypesAvailable
		} else {
			missingStatus++
		}
		merged = append(merged, st)
	}

	if missingStatus > 0 {
		warnings = append(warnings, fmt.Sprintf("%d station(s) in station_information had no matching station_status entry", missingStatus))
	}
	return merged, warnings
}

func sortStations(stations []Station, sortKey string) {
	sort.SliceStable(stations, func(i, j int) bool {
		a, b := stations[i], stations[j]
		switch sortKey {
		case "bikes":
			if cmp := compareOptionalIntDesc(a.BikesAvailable, b.BikesAvailable); cmp != 0 {
				return cmp < 0
			}
		case "docks":
			if cmp := compareOptionalIntDesc(a.DocksAvailable, b.DocksAvailable); cmp != 0 {
				return cmp < 0
			}
		case "capacity":
			if cmp := compareOptionalIntDesc(a.Capacity, b.Capacity); cmp != 0 {
				return cmp < 0
			}
		}
		na, nb := FoldText(a.Name), FoldText(b.Name)
		if na != nb {
			return na < nb
		}
		return a.StationID < b.StationID
	})
}

func compareOptionalIntDesc(a, b *int) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return 1 // nil sorts after known values
	}
	if b == nil {
		return -1
	}
	if *a > *b {
		return -1
	}
	if *a < *b {
		return 1
	}
	return 0
}

func isPresentNonNull(raw json.RawMessage) bool {
	t := trimJSONWhitespace(raw)
	return len(t) > 0 && !bytes.Equal(t, []byte("null"))
}

func parseRequiredStringField(raw json.RawMessage) (string, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(t, &s); err != nil {
		return "", false
	}
	s = strings.TrimSpace(s)
	return s, s != ""
}

// parseLocalizedText handles BOTH GBFS v2.3 plain string fields AND GBFS v3.0
// localized string arrays: [{"text":"...","language":"es"}, ...].
// Language preference order: es, en, ca, eu, gl, then first non-empty text.
func parseLocalizedText(raw json.RawMessage) string {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return ""
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err == nil {
			return strings.TrimSpace(s)
		}
		return ""
	}
	if t[0] == '[' {
		var items []struct {
			Text     string `json:"text"`
			Language string `json:"language"`
		}
		if err := json.Unmarshal(t, &items); err != nil || len(items) == 0 {
			return ""
		}
		prefs := []string{"es", "en", "ca", "eu", "gl"}
		for _, pref := range prefs {
			for _, it := range items {
				txt := strings.TrimSpace(it.Text)
				if txt == "" {
					continue
				}
				lang := strings.ToLower(strings.TrimSpace(it.Language))
				if lang == pref || strings.HasPrefix(lang, pref+"-") {
					return txt
				}
			}
		}
		for _, it := range items {
			if txt := strings.TrimSpace(it.Text); txt != "" {
				return txt
			}
		}
	}
	return ""
}

// parseOptionalNonNegInt decodes a non-negative integer JSON token.
// Returns (value, hadMalformedValue). Missing or null returns (nil, false).
func parseOptionalNonNegInt(raw json.RawMessage) (*int, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, false
	}
	n, err := ParseExactJSONInt64(t)
	if err != nil || n < 0 || n > math.MaxInt {
		return nil, true
	}
	v := int(n)
	return &v, false
}

// parseOptionalFloat decodes a finite JSON number into *float64.
// Returns (ptr, valid, present).
func parseOptionalFloat(raw json.RawMessage) (*float64, bool, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, false, false
	}
	v, err := ParseExactJSONFloat64(t)
	if err != nil {
		return nil, false, true
	}
	return &v, true, true
}

// parseOptionalGBFSBool accepts JSON booleans (true/false) AND GBFS v1/v2 integer booleans (0/1).
// Never fabricates true/false when null, absent, or invalid.
func parseOptionalGBFSBool(raw json.RawMessage) (*bool, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, false
	}
	if bytes.Equal(t, []byte("true")) {
		v := true
		return &v, false
	}
	if bytes.Equal(t, []byte("false")) {
		v := false
		return &v, false
	}
	if n, err := ParseExactJSONInt64(t); err == nil {
		if n == 0 {
			v := false
			return &v, false
		}
		if n == 1 {
			v := true
			return &v, false
		}
	}
	return nil, true
}

// parseGBFSTimestamp parses EITHER a GBFS v2.3 Unix epoch integer OR a GBFS v3.0 RFC 3339 string,
// normalizing valid timestamps to RFC 3339 UTC. Missing/null/0 timestamps return ("", false).
func parseGBFSTimestamp(raw json.RawMessage) (string, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return "", false
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err != nil {
			return "", true
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return "", false
		}
		if parsed, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return parsed.UTC().Format(time.RFC3339), false
		}
		if parsed, err := time.Parse(time.RFC3339, s); err == nil {
			return parsed.UTC().Format(time.RFC3339), false
		}
		return "", true
	}
	n, err := ParseExactJSONInt64(t)
	if err != nil {
		return "", true
	}
	if n <= 0 {
		// GBFS feeds commonly use 0 to indicate unreported timestamp; omit rather than emit 1970-01-01.
		return "", false
	}
	return time.Unix(n, 0).UTC().Format(time.RFC3339), false
}

func parseVehicleTypesAvailable(raw json.RawMessage) []VehicleTypeCount {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '[' {
		return nil
	}
	var items []struct {
		VehicleTypeID string          `json:"vehicle_type_id"`
		Count         json.RawMessage `json:"count"`
	}
	if err := json.Unmarshal(t, &items); err != nil || len(items) == 0 {
		return nil
	}
	out := make([]VehicleTypeCount, 0, len(items))
	for _, it := range items {
		id := strings.TrimSpace(it.VehicleTypeID)
		if id == "" {
			continue
		}
		c, malformed := parseOptionalNonNegInt(it.Count)
		if malformed || c == nil {
			continue
		}
		out = append(out, VehicleTypeCount{
			VehicleTypeID: id,
			Count:         *c,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func formatStationMismatchWarning(filterName string, missingCount int) string {
	return "excluded " + strconv.Itoa(missingCount) + " station(s) missing reported " + filterName + " while applying filter"
}
