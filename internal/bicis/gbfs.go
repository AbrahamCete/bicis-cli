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
	"unicode/utf8"
)

const (
	maxUpstreamJSONDepth   = 32
	maxStationsPerSystem   = 20000
	maxUpstreamStringBytes = 16384 // 16 KiB per JSON string token in GBFS discovery/station feeds
	maxStationTextRunes    = 512
	maxLocalizedEntries    = 64
	maxVehicleTypeEntries  = 128
	maxGBFSEpochSeconds    = 253402300799 // 9999-12-31T23:59:59Z (RFC 3339 four-digit year bound)
)

type jsonStackFrame struct {
	kind      byte // '{' or '['
	expectKey bool
	elemCount int
	seenKeys  map[string]struct{}
}

// validateUpstreamJSON performs a single-pass O(N) check enforcing max nesting depth,
// streaming array element caps, string token size caps, and duplicate-key rejection
// at every object depth without reflecting raw untrusted keys in error messages.
func validateUpstreamJSON(raw []byte, maxDepth int) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var stack []jsonStackFrame
	sawRoot := false

	countArrayElem := func() error {
		if len(stack) > 0 && stack[len(stack)-1].kind == '[' {
			stack[len(stack)-1].elemCount++
			if stack[len(stack)-1].elemCount > maxStationsPerSystem {
				return fmt.Errorf("JSON array exceeded %d-element safety limit", maxStationsPerSystem)
			}
		}
		return nil
	}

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
				if err := countArrayElem(); err != nil {
					return err
				}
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
				if err := countArrayElem(); err != nil {
					return err
				}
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
				return errors.New("unexpected JSON delimiter")
			}
			continue
		}

		if s, ok := tok.(string); ok && len(s) > maxUpstreamStringBytes {
			return fmt.Errorf("JSON string field exceeded %d-byte safety limit", maxUpstreamStringBytes)
		}

		sawRoot = true
		if len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.kind == '{' {
				if top.expectKey {
					key, ok := tok.(string)
					if !ok {
						return errors.New("expected string key")
					}
					if _, dup := top.seenKeys[key]; dup {
						return errors.New("duplicate JSON object key")
					}
					top.seenKeys[key] = struct{}{}
					top.expectKey = false
				} else {
					top.expectKey = true
				}
			} else if top.kind == '[' {
				if err := countArrayElem(); err != nil {
					return err
				}
			}
		}
	}
}

func decodeExactObject(raw []byte) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("expected JSON object")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

func countCaseVariantAliases(fields map[string]json.RawMessage, known map[string]struct{}) int {
	hits := 0
	for k := range fields {
		if _, exact := known[k]; exact {
			continue
		}
		if _, folded := known[strings.ToLower(k)]; folded {
			hits++
		}
	}
	return hits
}

var (
	knownEnvelopeKeys = map[string]struct{}{
		"last_updated": {},
		"ttl":          {},
		"version":      {},
		"data":         {},
	}
	knownDataStationsKeys = map[string]struct{}{
		"stations": {},
	}
	knownFeedEntryKeys = map[string]struct{}{
		"name": {},
		"url":  {},
	}
	knownStationInfoKeys = map[string]struct{}{
		"station_id":          {},
		"name":                {},
		"short_name":          {},
		"address":             {},
		"cross_street":        {},
		"post_code":           {},
		"lat":                 {},
		"lon":                 {},
		"capacity":            {},
		"is_virtual_station":  {},
		"is_charging_station": {},
	}
	knownStationStatusKeys = map[string]struct{}{
		"station_id":              {},
		"num_bikes_available":     {},
		"num_vehicles_available":  {},
		"num_bikes_disabled":      {},
		"num_vehicles_disabled":   {},
		"num_docks_available":     {},
		"num_docks_disabled":      {},
		"is_installed":            {},
		"is_renting":              {},
		"is_returning":            {},
		"last_reported":           {},
		"vehicle_types_available": {},
	}
)

type parsedEnvelope struct {
	Version     string
	TTL         *int
	LastUpdated string
	Data        json.RawMessage
	Warnings    []string
}

func decodeGBFSEnvelope(body []byte, label string) (*parsedEnvelope, error) {
	fields, err := decodeExactObject(body)
	if err != nil {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS %s must be a JSON object", label)}
	}
	var warnings []string
	if n := countCaseVariantAliases(fields, knownEnvelopeKeys); n > 0 {
		warnings = append(warnings, fmt.Sprintf("ignored %d non-canonical case-variant envelope key(s) in %s", n, label))
	}

	var ver string
	if rawVer, ok := fields["version"]; ok && isPresentNonNull(rawVer) {
		if err := json.Unmarshal(rawVer, &ver); err != nil {
			return nil, &UpstreamError{Message: fmt.Sprintf("GBFS %s contained non-string version field", label)}
		}
		ver = strings.TrimSpace(ver)
		if ver != "" && !isSupportedGBFSVersion(ver) {
			return nil, &UpstreamError{Message: fmt.Sprintf("GBFS %s declared unsupported version %q", label, ver)}
		}
	}

	ttl, ttlMalformed := parseOptionalNonNegInt(fields["ttl"])
	if ttlMalformed {
		warnings = append(warnings, fmt.Sprintf("omitted malformed ttl in %s envelope", label))
	}
	lastUpd, updMalformed := parseGBFSTimestamp(fields["last_updated"])
	if updMalformed {
		warnings = append(warnings, fmt.Sprintf("omitted malformed last_updated timestamp in %s envelope", label))
	}

	dataRaw := trimJSONWhitespace(fields["data"])
	if len(dataRaw) == 0 || dataRaw[0] != '{' {
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS %s missing 'data' object", label)}
	}

	return &parsedEnvelope{
		Version:     ver,
		TTL:         ttl,
		LastUpdated: lastUpd,
		Data:        dataRaw,
		Warnings:    warnings,
	}, nil
}

func isSupportedGBFSVersion(ver string) bool {
	return ver == "2.3" || ver == "3.0"
}

type parsedDiscovery struct {
	Version     string
	TTL         *int
	LastUpdated string
	Feeds       map[string]string
	Warnings    []string
}

// decodeDiscovery parses a GBFS auto-discovery `gbfs.json` document supporting both:
//   - GBFS v3.0: data.feeds[]
//   - GBFS v2.3: data.<lang>.feeds[] (preferring "es", then "en", then first alphabetical language)
func decodeDiscovery(body []byte) (*parsedDiscovery, error) {
	if err := validateUpstreamJSON(body, maxUpstreamJSONDepth); err != nil {
		return nil, &UpstreamError{Message: "GBFS discovery document is invalid JSON: " + err.Error()}
	}
	env, err := decodeGBFSEnvelope(body, "discovery")
	if err != nil {
		return nil, err
	}
	dataObj, err := decodeExactObject(env.Data)
	if err != nil {
		return nil, &UpstreamError{Message: "GBFS discovery 'data' is not a valid JSON object"}
	}

	var rawFeedArray json.RawMessage
	if rf, ok := dataObj["feeds"]; ok {
		rawFeedArray = trimJSONWhitespace(rf)
		if len(rawFeedArray) == 0 || rawFeedArray[0] != '[' {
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

		for _, lang := range ordered {
			langFields, err := decodeExactObject(dataObj[lang])
			if err != nil {
				continue
			}
			rf := trimJSONWhitespace(langFields["feeds"])
			if len(rf) > 0 && rf[0] == '[' {
				rawFeedArray = rf
				break
			}
		}
		if len(rawFeedArray) == 0 {
			return nil, &UpstreamError{Message: "GBFS discovery document contains no feeds array"}
		}
	}

	var rawFeedElems []json.RawMessage
	if err := json.Unmarshal(rawFeedArray, &rawFeedElems); err != nil {
		return nil, &UpstreamError{Message: "GBFS discovery feeds is not a valid JSON array"}
	}

	feeds := make(map[string]string, len(rawFeedElems))
	conflictingSelected := make(map[string]bool)
	caseAliasCount := 0

	for _, elem := range rawFeedElems {
		fFields, err := decodeExactObject(elem)
		if err != nil {
			continue
		}
		caseAliasCount += countCaseVariantAliases(fFields, knownFeedEntryKeys)
		name, okName := parseRequiredPlainString(fFields["name"])
		u, okURL := parseRequiredPlainString(fFields["url"])
		if !okName || !okURL {
			continue
		}
		if prev, exists := feeds[name]; exists {
			if prev != u && (name == "station_information" || name == "station_status") {
				conflictingSelected[name] = true
			}
			continue
		}
		feeds[name] = u
	}

	if len(conflictingSelected) > 0 {
		names := make([]string, 0, len(conflictingSelected))
		for k := range conflictingSelected {
			names = append(names, k)
		}
		sort.Strings(names)
		return nil, &UpstreamError{Message: fmt.Sprintf("GBFS discovery contained conflicting duplicate definitions for %s", strings.Join(names, ", "))}
	}

	warnings := append([]string(nil), env.Warnings...)
	if caseAliasCount > 0 {
		warnings = append(warnings, fmt.Sprintf("ignored %d non-canonical case-variant feed key(s) in discovery", caseAliasCount))
	}

	return &parsedDiscovery{
		Version:     env.Version,
		TTL:         env.TTL,
		LastUpdated: env.LastUpdated,
		Feeds:       feeds,
		Warnings:    warnings,
	}, nil
}

func streamDecodeStationsArray(dataRaw json.RawMessage, label string, onElem func(rawElem json.RawMessage) error) (int, error) {
	dataFields, err := decodeExactObject(dataRaw)
	if err != nil {
		return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s missing valid 'data' object", label)}
	}
	rawStations, ok := dataFields["stations"]
	if !ok {
		return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s missing 'data.stations' array", label)}
	}
	trimmed := trimJSONWhitespace(rawStations)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s missing valid 'data.stations' array", label)}
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s missing valid 'data.stations' array", label)}
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s missing valid 'data.stations' array", label)}
	}

	count := 0
	for dec.More() {
		count++
		if count > maxStationsPerSystem {
			return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s exceeded %d-station safety limit", label, maxStationsPerSystem)}
		}
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s contained malformed station entry", label)}
		}
		if err := onElem(elem); err != nil {
			return 0, err
		}
	}
	if _, err := dec.Token(); err != nil {
		return 0, &UpstreamError{Message: fmt.Sprintf("GBFS %s had unterminated stations array", label)}
	}
	return count, nil
}

type parsedStationInfo struct {
	StationID    string
	ShortName    string
	Name         string
	Address      string
	CrossStreet  string
	PostCode     string
	Lat          *float64
	Lon          *float64
	CoordsStatus string
	Capacity     *int
	IsVirtual    *bool
	IsCharging   *bool
}

type parsedStationInfoFeed struct {
	Version     string
	TTL         *int
	LastUpdated string
	Stations    []parsedStationInfo
	Warnings    []string
}

func decodeStationInformation(body []byte) (*parsedStationInfoFeed, error) {
	if err := validateUpstreamJSON(body, maxUpstreamJSONDepth); err != nil {
		return nil, &UpstreamError{Message: "GBFS station_information is invalid JSON: " + err.Error()}
	}
	env, err := decodeGBFSEnvelope(body, "station_information")
	if err != nil {
		return nil, err
	}

	warnings := append([]string(nil), env.Warnings...)
	if dataFields, derr := decodeExactObject(env.Data); derr == nil {
		if n := countCaseVariantAliases(dataFields, knownDataStationsKeys); n > 0 {
			warnings = append(warnings, fmt.Sprintf("ignored %d non-canonical case-variant data key(s) in station_information", n))
		}
	}

	var rawParsed []parsedStationInfo
	idCounts := make(map[string]int)
	skippedMalformed := 0
	badCoords := 0
	placeholderCoords := 0
	incompleteCoords := 0
	malformedOptional := 0
	caseAliasCount := 0

	totalElements, err := streamDecodeStationsArray(env.Data, "station_information", func(rawElem json.RawMessage) error {
		fields, ferr := decodeExactObject(rawElem)
		if ferr != nil {
			skippedMalformed++
			return nil
		}
		caseAliasCount += countCaseVariantAliases(fields, knownStationInfoKeys)
		sid, ok := parseStationIDField(fields["station_id"])
		if !ok {
			skippedMalformed++
			return nil
		}

		name, mName := parseLocalizedText(fields["name"])
		shortName, mShort := parseLocalizedText(fields["short_name"])
		addr, mAddr := parseLocalizedText(fields["address"])
		cross, mCross := parseLocalizedText(fields["cross_street"])
		post, mPost := parseLocalizedText(fields["post_code"])
		if mName || mShort || mAddr || mCross || mPost {
			malformedOptional++
		}

		lat, latValid, latPresent := parseOptionalFloat(fields["lat"])
		lon, lonValid, lonPresent := parseOptionalFloat(fields["lon"])
		coordsStatus := ""
		if (latPresent && !latValid) || (lonPresent && !lonValid) {
			badCoords++
			coordsStatus = "invalid"
			lat, lon = nil, nil
		} else if latPresent != lonPresent {
			// Check if the single present component is also out of WGS84 range!
			if (lat != nil && (*lat < -90 || *lat > 90)) || (lon != nil && (*lon < -180 || *lon > 180)) {
				badCoords++
				coordsStatus = "invalid"
			} else {
				incompleteCoords++
				coordsStatus = "incomplete"
			}
			lat, lon = nil, nil
		} else if lat != nil && lon != nil {
			if *lat < -90 || *lat > 90 || *lon < -180 || *lon > 180 {
				badCoords++
				coordsStatus = "invalid"
				lat, lon = nil, nil
			} else if *lat == 0 && *lon == 0 {
				placeholderCoords++
				coordsStatus = "placeholder_zero"
				lat, lon = nil, nil
			} else if !isStationCoordInSpain(*lat, *lon) {
				coordsStatus = "outside_spain"
			}
		}

		capVal, capMalformed := parseOptionalNonNegInt(fields["capacity"])
		isVirt, virtMalformed := parseOptionalGBFSBool(fields["is_virtual_station"])
		isChrg, chrgMalformed := parseOptionalGBFSBool(fields["is_charging_station"])
		if capMalformed || virtMalformed || chrgMalformed {
			malformedOptional++
		}

		idCounts[sid]++
		rawParsed = append(rawParsed, parsedStationInfo{
			StationID:    sid,
			ShortName:    nameOrTrim(shortName),
			Name:         nameOrTrim(name),
			Address:      nameOrTrim(addr),
			CrossStreet:  nameOrTrim(cross),
			PostCode:     nameOrTrim(post),
			Lat:          lat,
			Lon:          lon,
			CoordsStatus: coordsStatus,
			Capacity:     capVal,
			IsVirtual:    isVirt,
			IsCharging:   isChrg,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	duplicateIDs := 0
	out := make([]parsedStationInfo, 0, len(rawParsed))
	seenDupID := make(map[string]bool)
	for _, st := range rawParsed {
		if idCounts[st.StationID] > 1 {
			if !seenDupID[st.StationID] {
				seenDupID[st.StationID] = true
				duplicateIDs++
			}
			continue
		}
		out = append(out, st)
	}

	if totalElements > 0 && len(out) == 0 {
		if duplicateIDs > 0 {
			return nil, &UpstreamError{Message: fmt.Sprintf("GBFS station_information contained only duplicate or colliding station_id records (%d unique colliding ID(s))", duplicateIDs)}
		}
		return nil, &UpstreamError{Message: "GBFS station_information contained no usable station records"}
	}
	if duplicateIDs > 0 {
		warnings = append(warnings, fmt.Sprintf("excluded %d duplicate or whitespace-colliding station_id(s) in station_information", duplicateIDs))
	}
	if skippedMalformed > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed station_information record(s) with invalid or non-round-trippable station_id", skippedMalformed))
	}
	if badCoords > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted invalid coordinates on %d station_information record(s)", badCoords))
	}
	if placeholderCoords > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted placeholder (0, 0) coordinates on %d station_information record(s)", placeholderCoords))
	}
	if incompleteCoords > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted incomplete coordinate pair(s) on %d station_information record(s)", incompleteCoords))
	}
	if malformedOptional > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted malformed optional metadata field(s) on %d station_information record(s)", malformedOptional))
	}
	if caseAliasCount > 0 {
		warnings = append(warnings, fmt.Sprintf("ignored %d non-canonical case-variant field(s) in station_information", caseAliasCount))
	}

	return &parsedStationInfoFeed{
		Version:     env.Version,
		TTL:         env.TTL,
		LastUpdated: env.LastUpdated,
		Stations:    out,
		Warnings:    warnings,
	}, nil
}

func nameOrTrim(s string) string {
	if utf8.RuneCountInString(s) > maxStationTextRunes {
		r := []rune(s)
		return string(r[:maxStationTextRunes])
	}
	return s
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
	VehicleTypesMismatch  bool
}

type parsedStationStatusFeed struct {
	Version     string
	TTL         *int
	LastUpdated string
	ByID        map[string]parsedStationStatus
	Warnings    []string
}

func decodeStationStatus(body []byte, fallbackVersion string) (*parsedStationStatusFeed, error) {
	if err := validateUpstreamJSON(body, maxUpstreamJSONDepth); err != nil {
		return nil, &UpstreamError{Message: "GBFS station_status is invalid JSON: " + err.Error()}
	}
	env, err := decodeGBFSEnvelope(body, "station_status")
	if err != nil {
		return nil, err
	}

	effectiveVer := env.Version
	if effectiveVer == "" {
		effectiveVer = strings.TrimSpace(fallbackVersion)
	}
	isV3 := strings.HasPrefix(effectiveVer, "3.")

	warnings := append([]string(nil), env.Warnings...)
	if dataFields, derr := decodeExactObject(env.Data); derr == nil {
		if n := countCaseVariantAliases(dataFields, knownDataStationsKeys); n > 0 {
			warnings = append(warnings, fmt.Sprintf("ignored %d non-canonical case-variant data key(s) in station_status", n))
		}
	}

	byID := make(map[string]parsedStationStatus)
	duplicateIDs := make(map[string]bool)
	skippedMalformed := 0
	malformedCounts := 0
	malformedOptional := 0
	aliasDisagreements := 0
	legacyAliasFallback := 0
	vehicleTypeMismatches := 0
	malformedVehicleTypes := 0
	caseAliasCount := 0

	totalElements, err := streamDecodeStationsArray(env.Data, "station_status", func(rawElem json.RawMessage) error {
		fields, ferr := decodeExactObject(rawElem)
		if ferr != nil {
			skippedMalformed++
			return nil
		}
		caseAliasCount += countCaseVariantAliases(fields, knownStationStatusKeys)
		sid, ok := parseStationIDField(fields["station_id"])
		if !ok {
			skippedMalformed++
			return nil
		}

		// Detect duplicate or whitespace-colliding station_id before insertion.
		if _, exists := byID[sid]; exists || duplicateIDs[sid] {
			delete(byID, sid)
			duplicateIDs[sid] = true
			return nil
		}

		bikesAvail, bikesErr, bikesConflict, bikesAliasUsed := selectVersionedCountField(
			fields,
			isV3,
			"num_vehicles_available",
			"num_bikes_available",
		)
		if bikesErr {
			malformedCounts++
		}
		if bikesConflict {
			aliasDisagreements++
		}
		if bikesAliasUsed {
			legacyAliasFallback++
		}

		bikesDis, bikesDisErr, bikesDisConflict, bikesDisAliasUsed := selectVersionedCountField(
			fields,
			isV3,
			"num_vehicles_disabled",
			"num_bikes_disabled",
		)
		if bikesDisErr {
			malformedCounts++
		}
		if bikesDisConflict {
			aliasDisagreements++
		}
		if bikesDisAliasUsed {
			legacyAliasFallback++
		}

		docksAvail, docksErr := parseOptionalNonNegInt(fields["num_docks_available"])
		if docksErr {
			malformedCounts++
		}
		docksDis, docksDisErr := parseOptionalNonNegInt(fields["num_docks_disabled"])
		if docksDisErr {
			malformedCounts++
		}

		isInst, mInst := parseOptionalGBFSBool(fields["is_installed"])
		isRent, mRent := parseOptionalGBFSBool(fields["is_renting"])
		isRet, mRet := parseOptionalGBFSBool(fields["is_returning"])
		lastRep, mRep := parseGBFSTimestamp(fields["last_reported"])
		if mInst || mRent || mRet || mRep {
			malformedOptional++
		}

		vTypes, vTypesComplete, vTypesMalformed := parseVehicleTypesAvailable(fields["vehicle_types_available"])
		if vTypesMalformed {
			malformedVehicleTypes++
		}
		vMismatch := false
		if vTypesComplete && len(vTypes) > 0 && bikesAvail != nil {
			sum := 0
			overflowed := false
			for _, vt := range vTypes {
				next, okAdd := checkedAddNonNeg(sum, vt.Count)
				if !okAdd {
					overflowed = true
					break
				}
				sum = next
			}
			if overflowed || sum != *bikesAvail {
				vMismatch = true
				vehicleTypeMismatches++
			}
		}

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
			VehicleTypesMismatch:  vMismatch,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if totalElements > 0 && len(byID) == 0 {
		if len(duplicateIDs) > 0 {
			return nil, &UpstreamError{Message: fmt.Sprintf("GBFS station_status contained only duplicate or colliding station_id records (%d unique colliding ID(s))", len(duplicateIDs))}
		}
		return nil, &UpstreamError{Message: "GBFS station_status contained no usable station records"}
	}
	if len(duplicateIDs) > 0 {
		warnings = append(warnings, fmt.Sprintf("excluded %d duplicate or whitespace-colliding station_id(s) in station_status", len(duplicateIDs)))
	}
	if skippedMalformed > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed station_status record(s) with invalid or non-round-trippable station_id", skippedMalformed))
	}
	if malformedCounts > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted %d unparseable availability count field(s) in station_status", malformedCounts))
	}
	if malformedOptional > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted malformed optional status flag or timestamp field(s) on %d station_status record(s)", malformedOptional))
	}
	if aliasDisagreements > 0 {
		warnings = append(warnings, fmt.Sprintf("%d station_status record(s) had conflicting v2.3/v3.0 vehicle count aliases (used version-canonical field)", aliasDisagreements))
	}
	if legacyAliasFallback > 0 {
		warnings = append(warnings, fmt.Sprintf("%d station_status record(s) omitted the version-canonical vehicle count field and used its cross-version alias", legacyAliasFallback))
	}
	if vehicleTypeMismatches > 0 {
		warnings = append(warnings, fmt.Sprintf("%d station_status record(s) had vehicle_types_available total disagreeing with reported bikes_available", vehicleTypeMismatches))
	}
	if malformedVehicleTypes > 0 {
		warnings = append(warnings, fmt.Sprintf("omitted malformed vehicle_types_available entry/entries on %d station_status record(s)", malformedVehicleTypes))
	}
	if caseAliasCount > 0 {
		warnings = append(warnings, fmt.Sprintf("ignored %d non-canonical case-variant field(s) in station_status", caseAliasCount))
	}

	return &parsedStationStatusFeed{
		Version:     env.Version,
		TTL:         env.TTL,
		LastUpdated: env.LastUpdated,
		ByID:        byID,
		Warnings:    warnings,
	}, nil
}

// selectVersionedCountField picks the canonical count field based on GBFS version (v3 vs v2),
// distinguishes absent from explicit null (never falling back to an alias when the canonical
// key is explicitly present as null), and flags disagreeing aliases.
func selectVersionedCountField(fields map[string]json.RawMessage, isV3 bool, v3Key, v2Key string) (val *int, malformed bool, conflict bool, aliasFallback bool) {
	canonKey, aliasKey := v2Key, v3Key
	if isV3 {
		canonKey, aliasKey = v3Key, v2Key
	}

	canonRaw, hasCanon := fields[canonKey]
	aliasRaw, hasAlias := fields[aliasKey]

	if hasCanon {
		val, malformed = parseOptionalNonNegInt(canonRaw)
		if hasAlias {
			aliasVal, aliasMalformed := parseOptionalNonNegInt(aliasRaw)
			if aliasMalformed || !equalOptionalInt(val, aliasVal) {
				conflict = true
			}
		}
		return val, malformed, conflict, false
	}

	if hasAlias {
		val, malformed = parseOptionalNonNegInt(aliasRaw)
		return val, malformed, false, true
	}

	return nil, false, false, false
}

func equalOptionalInt(a, b *int) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func checkedAddNonNeg(a, b int) (int, bool) {
	if a < 0 || b < 0 || a > math.MaxInt-b {
		return 0, false
	}
	return a + b, true
}

// mergeStations joins station_information and station_status by station_id while preserving
// missing availability counts as nil and warning honestly about unmatched rows in both directions.
func mergeStations(sys SystemInfo, info *parsedStationInfoFeed, status *parsedStationStatusFeed) ([]Station, map[string]bool, []string) {
	warnings := make([]string, 0, len(info.Warnings)+len(status.Warnings)+2)
	warnings = append(warnings, info.Warnings...)
	warnings = append(warnings, status.Warnings...)

	merged := make([]Station, 0, len(info.Stations))
	seenInfo := make(map[string]bool, len(info.Stations))
	missingStatus := 0

	for _, si := range info.Stations {
		seenInfo[si.StationID] = true

		st := Station{
			SystemID:     sys.ID,
			SystemName:   sys.Name,
			City:         sys.City,
			StationID:    si.StationID,
			ShortName:    si.ShortName,
			Name:         si.Name,
			Address:      si.Address,
			CrossStreet:  si.CrossStreet,
			PostCode:     si.PostCode,
			Lat:          si.Lat,
			Lon:          si.Lon,
			CoordsStatus: si.CoordsStatus,
			Capacity:     si.Capacity,
			IsVirtual:    si.IsVirtual,
			IsCharging:   si.IsCharging,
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
			st.VehicleTypesMismatch = ss.VehicleTypesMismatch
		} else {
			missingStatus++
		}
		merged = append(merged, st)
	}

	orphanStatus := make(map[string]bool)
	for sid := range status.ByID {
		if !seenInfo[sid] {
			orphanStatus[sid] = true
		}
	}

	if missingStatus > 0 {
		warnings = append(warnings, fmt.Sprintf("%d station(s) in station_information had no matching station_status entry", missingStatus))
	}
	if len(orphanStatus) > 0 {
		warnings = append(warnings, fmt.Sprintf("%d station_status entry/entries had no matching station_information record", len(orphanStatus)))
	}
	return merged, orphanStatus, warnings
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

func parseRequiredPlainString(raw json.RawMessage) (string, bool) {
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

// parseStationIDField enforces that every admitted upstream station_id is non-blank,
// valid UTF-8 without control characters, and <= maxStationIDLen runes so displayed IDs
// are always round-trippable through `bicis status` / `bicis_station_status`.
func parseStationIDField(raw json.RawMessage) (string, bool) {
	s, ok := parseRequiredPlainString(raw)
	if !ok {
		return "", false
	}
	if HasInvalidInputText(s) || utf8.RuneCountInString(s) > maxStationIDLen {
		return "", false
	}
	return s, true
}

// parseLocalizedText handles BOTH GBFS v2.3 plain string fields AND GBFS v3.0
// localized string arrays: [{"text":"...","language":"es"}, ...], using exact-key decoding
// and salvaging valid translations even if a sibling entry is malformed.
// Returns (selectedText, hadMalformedData).
func parseLocalizedText(raw json.RawMessage) (string, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return "", false
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err != nil {
			return "", true
		}
		return strings.TrimSpace(s), false
	}
	if t[0] == '[' {
		var rawItems []json.RawMessage
		if err := json.Unmarshal(t, &rawItems); err != nil {
			return "", true
		}
		hadMalformed := false
		if len(rawItems) > maxLocalizedEntries {
			rawItems = rawItems[:maxLocalizedEntries]
			hadMalformed = true
		}
		type locEntry struct {
			text string
			lang string
		}
		valid := make([]locEntry, 0, len(rawItems))
		for _, elem := range rawItems {
			obj, err := decodeExactObject(elem)
			if err != nil {
				hadMalformed = true
				continue
			}
			txtRaw, hasTxt := obj["text"]
			if !hasTxt {
				hadMalformed = true
				continue
			}
			txt, okTxt := parseRequiredPlainString(txtRaw)
			if !okTxt {
				hadMalformed = true
				continue
			}
			lang := ""
			if langRaw, hasLang := obj["language"]; hasLang && isPresentNonNull(langRaw) {
				if l, okLang := parseRequiredPlainString(langRaw); okLang {
					lang = strings.ToLower(l)
				} else {
					hadMalformed = true
				}
			}
			valid = append(valid, locEntry{text: txt, lang: lang})
		}
		if len(valid) == 0 {
			return "", hadMalformed || len(rawItems) > 0
		}
		prefs := []string{"es", "en", "ca", "eu", "gl"}
		for _, pref := range prefs {
			for _, it := range valid {
				if it.lang == pref || strings.HasPrefix(it.lang, pref+"-") {
					return it.text, hadMalformed
				}
			}
		}
		return valid[0].text, hadMalformed
	}
	return "", true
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
// normalizing valid timestamps to RFC 3339 UTC within the four-digit RFC 3339 year range.
// Missing, null, integer 0, and literal 1970-01-01T00:00:00Z unreported sentinels return ("", false).
// Out-of-range epochs (e.g. millisecond timestamps) and unparseable values return ("", true).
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
		parsed, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			parsed, err = time.Parse(time.RFC3339, s)
			if err != nil {
				return "", true
			}
		}
		utc := parsed.UTC()
		if utc.Unix() == 0 {
			return "", false
		}
		if utc.Year() < 1970 || utc.Year() > 9999 {
			return "", true
		}
		return utc.Format(time.RFC3339), false
	}
	n, err := ParseExactJSONInt64(t)
	if err != nil {
		return "", true
	}
	if n == 0 {
		// GBFS feeds commonly use 0 to indicate unreported timestamp; omit consistently with 1970-01-01T00:00:00Z.
		return "", false
	}
	if n < 0 || n > maxGBFSEpochSeconds {
		return "", true
	}
	return time.Unix(n, 0).UTC().Format(time.RFC3339), false
}

// parseVehicleTypesAvailable decodes vehicle_types_available with exact keys.
// Returns (entries, completeBreakdown, hadMalformed).
func parseVehicleTypesAvailable(raw json.RawMessage) ([]VehicleTypeCount, bool, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, false, false
	}
	if t[0] != '[' {
		return nil, false, true
	}
	var rawItems []json.RawMessage
	if err := json.Unmarshal(t, &rawItems); err != nil {
		return nil, false, true
	}
	if len(rawItems) == 0 {
		return nil, false, false
	}
	hadMalformed := false
	if len(rawItems) > maxVehicleTypeEntries {
		rawItems = rawItems[:maxVehicleTypeEntries]
		hadMalformed = true
	}
	out := make([]VehicleTypeCount, 0, len(rawItems))
	for _, elem := range rawItems {
		obj, err := decodeExactObject(elem)
		if err != nil {
			hadMalformed = true
			continue
		}
		id, okID := parseRequiredPlainString(obj["vehicle_type_id"])
		if !okID || HasInvalidInputText(id) || utf8.RuneCountInString(id) > maxStationIDLen {
			hadMalformed = true
			continue
		}
		c, malformed := parseOptionalNonNegInt(obj["count"])
		if malformed || c == nil {
			hadMalformed = true
			continue
		}
		out = append(out, VehicleTypeCount{
			VehicleTypeID: id,
			Count:         *c,
		})
	}
	if len(out) == 0 {
		return nil, false, hadMalformed
	}
	return out, !hadMalformed, hadMalformed
}

func formatStationMismatchWarning(filterName string, missingCount int) string {
	return "excluded " + strconv.Itoa(missingCount) + " station(s) missing reported " + filterName + " while applying filter"
}
