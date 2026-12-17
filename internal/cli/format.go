package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/AbrahamCete/bicis-cli/internal/bicis"
)

// sanitizeText removes ANSI escape sequences (CSI/OSC/ESC), ASCII/C1 control chars,
// Unicode BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	runes := []rune(s)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == 0x1b {
			if i+1 < len(runes) {
				next := runes[i+1]
				if next == '[' {
					i += 2
					for i < len(runes) && (runes[i] < 0x40 || runes[i] > 0x7e) {
						i++
					}
					continue
				}
				if next == ']' {
					i += 2
					for i < len(runes) {
						if runes[i] == 0x07 {
							break
						}
						if runes[i] == 0x1b && i+1 < len(runes) && runes[i+1] == '\\' {
							i++
							break
						}
						i++
					}
					continue
				}
				i++
			}
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if r == '\t' || r == '\n' || r == '\r' {
				b.WriteByte(' ')
			}
			continue
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// writeBytesContext writes data to w while honoring cancellation of ctx if stdout is blocked
// on an undrained pipe. When ctx is non-cancellable (e.g. context.Background), writes directly.
func writeBytesContext(ctx context.Context, w io.Writer, data []byte) error {
	if ctx == nil || ctx.Done() == nil {
		_, err := w.Write(data)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		_, err := w.Write(data)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSON(ctx context.Context, w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	return writeBytesContext(ctx, w, bicis.EscapeJSONDisplayControls(buf.Bytes()))
}

func fallbackDash(s string) string {
	c := sanitizeText(strings.TrimSpace(s))
	if c == "" {
		return "-"
	}
	return c
}

func formatOptInt(v *int) string {
	if v == nil {
		return "N/D"
	}
	return fmt.Sprintf("%d", *v)
}

func formatOptBool(v *bool) string {
	if v == nil {
		return "N/D"
	}
	if *v {
		return "Yes"
	}
	return "No"
}

func formatOptCoords(lat, lon *float64, status string) string {
	if lat == nil || lon == nil {
		if status != "" {
			return fmt.Sprintf("N/D (%s)", sanitizeText(status))
		}
		return "N/D"
	}
	if status != "" {
		return fmt.Sprintf("%.5f, %.5f (%s)", *lat, *lon, sanitizeText(status))
	}
	return fmt.Sprintf("%.5f, %.5f", *lat, *lon)
}

func formatStatusFreshnessLine(f bicis.FeedMetadata) string {
	upd := sanitizeText(strings.TrimSpace(f.StationStatusUpdated))
	if upd == "" {
		upd = "N/D"
	}
	ttl := formatOptInt(f.StationStatusTTL)
	line := fmt.Sprintf("Status feed updated: %s (refresh TTL: %s s)", upd, ttl)
	if f.BaseURLOverride {
		line += " [local base URL override active]"
	}
	return line
}

func formatFlagCoverage(trueCount, reportingCount, total int) string {
	if reportingCount == 0 {
		return fmt.Sprintf("N/D (0/%d)", total)
	}
	if reportingCount < total {
		return fmt.Sprintf("%d/%d (partial: %d/%d reporting)", trueCount, reportingCount, reportingCount, total)
	}
	return fmt.Sprintf("%d/%d", trueCount, reportingCount)
}

func formatPartialMarker(reporting, total int) string {
	if reporting == 0 {
		return fmt.Sprintf("0/%d reporting", total)
	}
	if reporting < total {
		return fmt.Sprintf("partial: %d/%d reporting", reporting, total)
	}
	return fmt.Sprintf("%d/%d reporting", reporting, total)
}

func renderSystemsHuman(ctx context.Context, w io.Writer, res *bicis.SystemsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Spain Bike-Sharing Systems (%d of %d registered)\n", res.Count, res.TotalRegistry)
	if len(res.Systems) == 0 {
		fmt.Fprintln(&buf, "No systems match the current filters.")
	} else {
		fmt.Fprintf(&buf, "%-14s  %-18s  %-26s  %-20s  %-4s  %s\n", "ID", "NAME", "CITY", "REGION", "GBFS", "ACCESS")
		for _, s := range res.Systems {
			fmt.Fprintf(&buf, "%-14s  %-18s  %-26s  %-20s  %-4s  %s\n",
				truncate(sanitizeText(s.ID), 14),
				truncate(sanitizeText(s.Name), 18),
				truncate(sanitizeText(s.City), 26),
				truncate(sanitizeText(s.Region), 20),
				sanitizeText(s.GBFSVersion),
				fallbackDash(s.AccessType),
			)
		}
	}
	for _, n := range res.Notes {
		fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(n))
	}
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderStationsHuman(ctx context.Context, w io.Writer, res *bicis.StationsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "%s (%s) — GBFS %s — showing %d of %d matching (%d total, offset=%d sort=%s)\n",
		sanitizeText(res.System.Name), sanitizeText(res.System.City),
		fallbackDash(res.Feed.GBFSVersion), res.Count, res.TotalMatching, res.TotalStations,
		res.Offset, sanitizeText(res.Sort))
	fmt.Fprintln(&buf, formatStatusFreshnessLine(res.Feed))
	if len(res.Stations) == 0 {
		fmt.Fprintln(&buf, "No stations match the current filters.")
	} else {
		fmt.Fprintf(&buf, "%-12s  %-34s  %5s  %5s  %4s  %-7s  %-9s  %s\n",
			"STATION_ID", "NAME", "BIKES", "DOCKS", "CAP", "RENTING", "RETURNING", "ADDRESS")
		for _, st := range res.Stations {
			fmt.Fprintf(&buf, "%-12s  %-34s  %5s  %5s  %4s  %-7s  %-9s  %s\n",
				sanitizeText(st.StationID),
				truncate(fallbackDash(st.Name), 34),
				formatOptInt(st.BikesAvailable),
				formatOptInt(st.DocksAvailable),
				formatOptInt(st.Capacity),
				formatOptBool(st.IsRenting),
				formatOptBool(st.IsReturning),
				truncate(fallbackDash(st.Address), 30),
			)
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderStationStatusHuman(ctx context.Context, w io.Writer, res *bicis.StationStatusResult) error {
	var buf bytes.Buffer
	st := res.Station
	fmt.Fprintf(&buf, "%s — Station %s: %s\n",
		sanitizeText(res.System.Name), sanitizeText(st.StationID), fallbackDash(st.Name))
	fmt.Fprintf(&buf, "City / System:    %s (%s, GBFS %s)\n",
		sanitizeText(res.System.City), sanitizeText(res.System.ID), fallbackDash(res.Feed.GBFSVersion))
	fmt.Fprintf(&buf, "Address:          %s\n", fallbackDash(st.Address))
	fmt.Fprintf(&buf, "Coordinates:      %s\n", formatOptCoords(st.Lat, st.Lon, st.CoordsStatus))
	fmt.Fprintf(&buf, "Bikes available:  %s (disabled: %s)\n", formatOptInt(st.BikesAvailable), formatOptInt(st.BikesDisabled))
	fmt.Fprintf(&buf, "Docks available:  %s (disabled: %s, capacity: %s)\n",
		formatOptInt(st.DocksAvailable), formatOptInt(st.DocksDisabled), formatOptInt(st.Capacity))
	fmt.Fprintf(&buf, "Status flags:     installed=%s renting=%s returning=%s\n",
		formatOptBool(st.IsInstalled), formatOptBool(st.IsRenting), formatOptBool(st.IsReturning))
	if st.VehicleTypesMismatch {
		fmt.Fprintln(&buf, "Vehicle types:    mismatch between vehicle_types_available total and bikes_available")
	}
	fmt.Fprintf(&buf, "Last reported:    %s\n", fallbackDash(st.LastReported))
	fmt.Fprintln(&buf, formatStatusFreshnessLine(res.Feed))
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderNearbyHuman(ctx context.Context, w io.Writer, res *bicis.NearbyResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Nearby Bike Stations around (%.5f, %.5f) within %.2f km — showing %d of %d matching\n",
		res.Lat, res.Lon, res.RadiusKm, res.Count, res.TotalMatching)
	if len(res.CandidateSystems) > 0 {
		fmt.Fprintf(&buf, "Systems queried: %d succeeded, %d failed (%s)\n",
			res.SystemsSucceeded, res.SystemsFailed, sanitizeText(strings.Join(res.CandidateSystems, ", ")))
	}
	if len(res.SystemFeeds) > 0 {
		keys := make([]string, 0, len(res.SystemFeeds))
		for k := range res.SystemFeeds {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			sf := res.SystemFeeds[k]
			upd := sanitizeText(strings.TrimSpace(sf.StationStatusUpdated))
			if upd == "" {
				upd = "N/D"
			}
			overrideTag := ""
			if sf.BaseURLOverride {
				overrideTag = " [local override]"
			}
			fmt.Fprintf(&buf, "Feed freshness [%s]: status updated %s (refresh TTL: %s s)%s\n",
				sanitizeText(sf.SystemID), upd, formatOptInt(sf.StationStatusTTL), overrideTag)
		}
	}
	if len(res.Stations) == 0 {
		fmt.Fprintln(&buf, "No stations found within the requested radius and filters.")
	} else {
		fmt.Fprintf(&buf, "%7s  %-12s  %-12s  %-30s  %5s  %5s  %-7s  %-9s  %s\n",
			"DIST", "SYSTEM", "STATION_ID", "NAME", "BIKES", "DOCKS", "RENTING", "RETURNING", "REPORTED")
		for _, st := range res.Stations {
			fmt.Fprintf(&buf, "%6dm  %-12s  %-12s  %-30s  %5s  %5s  %-7s  %-9s  %s\n",
				st.DistanceM,
				truncate(sanitizeText(st.SystemID), 12),
				sanitizeText(st.StationID),
				truncate(fallbackDash(st.Name), 30),
				formatOptInt(st.BikesAvailable),
				formatOptInt(st.DocksAvailable),
				formatOptBool(st.IsRenting),
				formatOptBool(st.IsReturning),
				fallbackDash(st.LastReported),
			)
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	for _, note := range res.Notes {
		fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(note))
	}
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderSummaryHuman(ctx context.Context, w io.Writer, s *bicis.SystemSummary) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "%s (%s, %s) — System Summary [GBFS %s]\n",
		sanitizeText(s.System.Name), sanitizeText(s.System.City), sanitizeText(s.System.Region), fallbackDash(s.Feed.GBFSVersion))
	fmt.Fprintln(&buf, formatStatusFreshnessLine(s.Feed))
	fmt.Fprintf(&buf, "Stations:         %d total (%d with status; installed=%s, renting=%s, returning=%s)\n",
		s.TotalStations,
		s.StationsWithStatus,
		formatFlagCoverage(s.StationsInstalled, s.StationsReportingInstalled, s.TotalStations),
		formatFlagCoverage(s.StationsRenting, s.StationsReportingRenting, s.TotalStations),
		formatFlagCoverage(s.StationsReturning, s.StationsReportingReturning, s.TotalStations),
	)
	fmt.Fprintf(&buf, "Bikes usable:     %s (%d stations with usable bikes; %s)\n",
		formatOptInt(s.UsableBikesAvailable),
		s.StationsWithUsableBikes,
		formatPartialMarker(s.StationsReportingUsableBikes, s.TotalStations),
	)
	fmt.Fprintf(&buf, "Bikes physical:   %s (disabled: %s [%s]; %d stations with bikes; %s)\n",
		formatOptInt(s.TotalBikesAvailable),
		formatOptInt(s.TotalBikesDisabled),
		formatPartialMarker(s.StationsReportingBikesDisabled, s.TotalStations),
		s.StationsWithBikes,
		formatPartialMarker(s.StationsReportingBikes, s.TotalStations),
	)
	fmt.Fprintf(&buf, "Docks usable:     %s (%d stations with usable docks; %s)\n",
		formatOptInt(s.UsableDocksAvailable),
		s.StationsWithUsableDocks,
		formatPartialMarker(s.StationsReportingUsableDocks, s.TotalStations),
	)
	fmt.Fprintf(&buf, "Docks physical:   %s (disabled: %s [%s]; %d stations with docks; %s)\n",
		formatOptInt(s.TotalDocksAvailable),
		formatOptInt(s.TotalDocksDisabled),
		formatPartialMarker(s.StationsReportingDocksDisabled, s.TotalStations),
		s.StationsWithDocks,
		formatPartialMarker(s.StationsReportingDocks, s.TotalStations),
	)
	fmt.Fprintf(&buf, "Total capacity:   %s (%s)\n",
		formatOptInt(s.TotalCapacity),
		formatPartialMarker(s.StationsReportingCapacity, s.TotalStations),
	)
	for _, warn := range s.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	return writeBytesContext(ctx, w, buf.Bytes())
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}
