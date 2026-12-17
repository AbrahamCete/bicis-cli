package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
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

func writeJSON(w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	_, err := w.Write(escapeJSONDisplayControls(buf.Bytes()))
	return err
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

func formatOptCoords(lat, lon *float64) string {
	if lat == nil || lon == nil {
		return "N/D"
	}
	return fmt.Sprintf("%.5f, %.5f", *lat, *lon)
}

func renderSystemsHuman(w io.Writer, res *bicis.SystemsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Spain Public Bike-Sharing Systems (%d of %d registered)\n", res.Count, res.TotalRegistry)
	if len(res.Systems) == 0 {
		fmt.Fprintln(&buf, "No systems match the current filters.")
	} else {
		fmt.Fprintf(&buf, "%-14s  %-18s  %-26s  %-20s  %-4s\n", "ID", "NAME", "CITY", "REGION", "GBFS")
		for _, s := range res.Systems {
			fmt.Fprintf(&buf, "%-14s  %-18s  %-26s  %-20s  %-4s\n",
				truncate(sanitizeText(s.ID), 14),
				truncate(sanitizeText(s.Name), 18),
				truncate(sanitizeText(s.City), 26),
				truncate(sanitizeText(s.Region), 20),
				sanitizeText(s.GBFSVersion),
			)
		}
	}
	for _, n := range res.Notes {
		fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(n))
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func renderStationsHuman(w io.Writer, res *bicis.StationsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "%s (%s) — GBFS %s — showing %d of %d matching (%d total, offset=%d sort=%s)\n",
		sanitizeText(res.System.Name), sanitizeText(res.System.City),
		fallbackDash(res.Feed.GBFSVersion), res.Count, res.TotalMatching, res.TotalStations,
		res.Offset, sanitizeText(res.Sort))
	if res.Feed.LastUpdated != "" {
		fmt.Fprintf(&buf, "Updated: %s (TTL: %s s)\n", sanitizeText(res.Feed.LastUpdated), formatOptInt(res.Feed.TTL))
	}
	if len(res.Stations) == 0 {
		fmt.Fprintln(&buf, "No stations match the current filters.")
	} else {
		fmt.Fprintf(&buf, "%-12s  %-34s  %5s  %5s  %4s  %-7s  %s\n",
			"STATION_ID", "NAME", "BIKES", "DOCKS", "CAP", "RENTING", "ADDRESS")
		for _, st := range res.Stations {
			fmt.Fprintf(&buf, "%-12s  %-34s  %5s  %5s  %4s  %-7s  %s\n",
				truncate(sanitizeText(st.StationID), 12),
				truncate(fallbackDash(st.Name), 34),
				formatOptInt(st.BikesAvailable),
				formatOptInt(st.DocksAvailable),
				formatOptInt(st.Capacity),
				formatOptBool(st.IsRenting),
				truncate(fallbackDash(st.Address), 30),
			)
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func renderStationStatusHuman(w io.Writer, res *bicis.StationStatusResult) error {
	var buf bytes.Buffer
	st := res.Station
	fmt.Fprintf(&buf, "%s — Station %s: %s\n",
		sanitizeText(res.System.Name), sanitizeText(st.StationID), fallbackDash(st.Name))
	fmt.Fprintf(&buf, "City / System:    %s (%s, GBFS %s)\n",
		sanitizeText(res.System.City), sanitizeText(res.System.ID), fallbackDash(res.Feed.GBFSVersion))
	fmt.Fprintf(&buf, "Address:          %s\n", fallbackDash(st.Address))
	fmt.Fprintf(&buf, "Coordinates:      %s\n", formatOptCoords(st.Lat, st.Lon))
	fmt.Fprintf(&buf, "Bikes available:  %s (disabled: %s)\n", formatOptInt(st.BikesAvailable), formatOptInt(st.BikesDisabled))
	fmt.Fprintf(&buf, "Docks available:  %s (disabled: %s, capacity: %s)\n",
		formatOptInt(st.DocksAvailable), formatOptInt(st.DocksDisabled), formatOptInt(st.Capacity))
	fmt.Fprintf(&buf, "Status flags:     installed=%s renting=%s returning=%s\n",
		formatOptBool(st.IsInstalled), formatOptBool(st.IsRenting), formatOptBool(st.IsReturning))
	fmt.Fprintf(&buf, "Last reported:    %s\n", fallbackDash(st.LastReported))
	if res.Feed.LastUpdated != "" {
		fmt.Fprintf(&buf, "Feed updated:     %s (TTL: %s s)\n", sanitizeText(res.Feed.LastUpdated), formatOptInt(res.Feed.TTL))
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func renderNearbyHuman(w io.Writer, res *bicis.NearbyResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Nearby Bike Stations around (%.5f, %.5f) within %.2f km — showing %d of %d matching\n",
		res.Lat, res.Lon, res.RadiusKm, res.Count, res.TotalMatching)
	if len(res.CandidateSystems) > 0 {
		fmt.Fprintf(&buf, "Systems queried: %d succeeded, %d failed (%s)\n",
			res.SystemsSucceeded, res.SystemsFailed, sanitizeText(strings.Join(res.CandidateSystems, ", ")))
	}
	if len(res.Stations) == 0 {
		fmt.Fprintln(&buf, "No stations found within the requested radius and filters.")
	} else {
		fmt.Fprintf(&buf, "%7s  %-12s  %-10s  %-32s  %5s  %5s  %-7s\n",
			"DIST", "SYSTEM", "STATION_ID", "NAME", "BIKES", "DOCKS", "RENTING")
		for _, st := range res.Stations {
			fmt.Fprintf(&buf, "%6dm  %-12s  %-10s  %-32s  %5s  %5s  %-7s\n",
				st.DistanceM,
				truncate(sanitizeText(st.SystemID), 12),
				truncate(sanitizeText(st.StationID), 10),
				truncate(fallbackDash(st.Name), 32),
				formatOptInt(st.BikesAvailable),
				formatOptInt(st.DocksAvailable),
				formatOptBool(st.IsRenting),
			)
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	for _, note := range res.Notes {
		fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(note))
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func renderSummaryHuman(w io.Writer, s *bicis.SystemSummary) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "%s (%s, %s) — System Summary [GBFS %s]\n",
		sanitizeText(s.System.Name), sanitizeText(s.System.City), sanitizeText(s.System.Region), fallbackDash(s.Feed.GBFSVersion))
	if s.Feed.LastUpdated != "" {
		fmt.Fprintf(&buf, "Feed updated:     %s (TTL: %s s)\n", sanitizeText(s.Feed.LastUpdated), formatOptInt(s.Feed.TTL))
	}
	fmt.Fprintf(&buf, "Stations:         %d total (%d with status, %d installed, %d renting, %d returning)\n",
		s.TotalStations, s.StationsWithStatus, s.StationsInstalled, s.StationsRenting, s.StationsReturning)
	fmt.Fprintf(&buf, "Bikes available:  %s (disabled: %s, across %d stations with bikes / %d reporting)\n",
		formatOptInt(s.TotalBikesAvailable), formatOptInt(s.TotalBikesDisabled), s.StationsWithBikes, s.StationsReportingBikes)
	fmt.Fprintf(&buf, "Docks available:  %s (disabled: %s, across %d stations with docks / %d reporting)\n",
		formatOptInt(s.TotalDocksAvailable), formatOptInt(s.TotalDocksDisabled), s.StationsWithDocks, s.StationsReportingDocks)
	fmt.Fprintf(&buf, "Total capacity:   %s\n", formatOptInt(s.TotalCapacity))
	for _, warn := range s.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	_, err := w.Write(buf.Bytes())
	return err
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
