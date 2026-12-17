package bicis

import (
	"fmt"
	"strings"
)

const (
	// SourceRegistry identifies the MobilityData GBFS catalog used to verify Spain's public bike-sharing feeds.
	SourceRegistry = "MobilityData GBFS catalog & municipal GBFS feeds (Spain)"
	// BicingExclusionNote documents the intentional exclusion of Barcelona's Bicing system.
	BicingExclusionNote = "Barcelona Bicing is intentionally excluded to avoid overlap with samuelcorsan/reforma-digital issue #267; metropolitan Barcelona AMBici is included."
)

// ValidationError signals invalid caller arguments, coordinates, flags, or configuration (CLI exit 2 / MCP -32602).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

// NotFoundError signals a missing system/station or an ambiguous system identifier (CLI exit 3 / MCP isError).
type NotFoundError struct {
	Code    string // "not_found" or "ambiguous"
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// ErrorCode returns the stable machine-readable error code for NotFoundError.
func (e *NotFoundError) ErrorCode() string {
	if strings.TrimSpace(e.Code) != "" {
		return e.Code
	}
	return "not_found"
}

// UpstreamError signals an upstream HTTP, transport, origin-policy, or malformed payload error (CLI exit 1).
type UpstreamError struct {
	StatusCode int
	Blocked    bool
	RetryAfter string
	Message    string
}

func (e *UpstreamError) Error() string {
	if strings.TrimSpace(e.Message) != "" {
		return e.Message
	}
	if e.StatusCode > 0 {
		return fmt.Sprintf("upstream returned HTTP %d", e.StatusCode)
	}
	return "upstream error"
}

// SystemInfo describes one verified Spanish bike-sharing system in the embedded registry.
type SystemInfo struct {
	ID                  string   `json:"id"`
	GBFSSystemID        string   `json:"gbfs_system_id"`
	Name                string   `json:"name"`
	City                string   `json:"city"`
	Region              string   `json:"region"`
	GBFSVersion         string   `json:"gbfs_version"`
	AccessType          string   `json:"access_type,omitempty"`
	DefaultNearby       bool     `json:"default_nearby"`
	DiscoveryURL        string   `json:"discovery_url"`
	WebsiteURL          string   `json:"website_url,omitempty"`
	CenterLat           float64  `json:"center_lat"`
	CenterLon           float64  `json:"center_lon"`
	CoverageRadiusKm    float64  `json:"coverage_radius_km"`
	AllowedHosts        []string `json:"-"`
	AllowedPathPrefixes []string `json:"-"`
	Aliases             []string `json:"-"`
}

// SystemFilter filters the embedded systems registry offline.
type SystemFilter struct {
	City    string
	Region  string
	Version string
}

// SystemsResult is the JSON envelope returned by `bicis systems` / `bicis_list_systems`.
type SystemsResult struct {
	TotalRegistry int          `json:"total_registry"`
	Count         int          `json:"count"`
	Systems       []SystemInfo `json:"systems"`
	Notes         []string     `json:"notes,omitempty"`
	Source        string       `json:"source"`
}

// FeedMetadata captures live GBFS discovery, station_information, and station_status freshness
// separately without mixing TTLs and timestamps across sources or fabricating missing fields.
type FeedMetadata struct {
	GBFSVersion          string `json:"gbfs_version,omitempty"`
	TTL                  *int   `json:"ttl,omitempty"`
	LastUpdated          string `json:"last_updated,omitempty"`
	DiscoveryUpdated     string `json:"discovery_updated,omitempty"`
	DiscoveryTTL         *int   `json:"discovery_ttl,omitempty"`
	StationInfoUpdated   string `json:"station_info_updated,omitempty"`
	StationInfoTTL       *int   `json:"station_info_ttl,omitempty"`
	StationStatusUpdated string `json:"station_status_updated,omitempty"`
	StationStatusTTL     *int   `json:"station_status_ttl,omitempty"`
	DiscoveryURL         string `json:"discovery_url"`
	BaseURLOverride      bool   `json:"base_url_override,omitempty"`
}

// SystemFeedSummary records per-system freshness metadata for a succeeded system in nearby queries.
type SystemFeedSummary struct {
	SystemID             string `json:"system_id"`
	GBFSVersion          string `json:"gbfs_version,omitempty"`
	StationStatusUpdated string `json:"station_status_updated,omitempty"`
	StationStatusTTL     *int   `json:"station_status_ttl,omitempty"`
	StationInfoUpdated   string `json:"station_info_updated,omitempty"`
	StationInfoTTL       *int   `json:"station_info_ttl,omitempty"`
	DiscoveryUpdated     string `json:"discovery_updated,omitempty"`
	DiscoveryTTL         *int   `json:"discovery_ttl,omitempty"`
	BaseURLOverride      bool   `json:"base_url_override,omitempty"`
}

// VehicleTypeCount represents available vehicles broken down by operator vehicle_type_id.
type VehicleTypeCount struct {
	VehicleTypeID string `json:"vehicle_type_id"`
	Count         int    `json:"count"`
}

// Station represents a merged station_information + station_status record.
// All numeric and boolean availability fields are pointers so missing/null upstream data
// is omitted rather than fabricated as 0 or false.
type Station struct {
	SystemID              string             `json:"system_id"`
	SystemName            string             `json:"system_name"`
	City                  string             `json:"city"`
	StationID             string             `json:"station_id"`
	ShortName             string             `json:"short_name,omitempty"`
	Name                  string             `json:"name,omitempty"`
	Address               string             `json:"address,omitempty"`
	CrossStreet           string             `json:"cross_street,omitempty"`
	PostCode              string             `json:"post_code,omitempty"`
	Lat                   *float64           `json:"lat,omitempty"`
	Lon                   *float64           `json:"lon,omitempty"`
	CoordsStatus          string             `json:"coords_status,omitempty"`
	Capacity              *int               `json:"capacity,omitempty"`
	BikesAvailable        *int               `json:"bikes_available,omitempty"`
	BikesDisabled         *int               `json:"bikes_disabled,omitempty"`
	DocksAvailable        *int               `json:"docks_available,omitempty"`
	DocksDisabled         *int               `json:"docks_disabled,omitempty"`
	IsInstalled           *bool              `json:"is_installed,omitempty"`
	IsRenting             *bool              `json:"is_renting,omitempty"`
	IsReturning           *bool              `json:"is_returning,omitempty"`
	IsVirtual             *bool              `json:"is_virtual,omitempty"`
	IsCharging            *bool              `json:"is_charging,omitempty"`
	LastReported          string             `json:"last_reported,omitempty"`
	VehicleTypesAvailable []VehicleTypeCount `json:"vehicle_types_available,omitempty"`
	VehicleTypesMismatch  bool               `json:"vehicle_types_mismatch,omitempty"`
	HasStatus             bool               `json:"has_status"`
}

// StationsOptions controls filtering, sorting, and client-side pagination for `bicis stations`.
type StationsOptions struct {
	Query       string
	MinBikes    *int
	MinDocks    *int
	RentingOnly bool
	Sort        string // "name", "bikes", "docks", "capacity"
	Limit       int    // 0 = all matching after offset; positive max 5000
	Offset      int
}

// StationsResult is the JSON envelope returned by `bicis stations` / `bicis_list_stations`.
type StationsResult struct {
	System        SystemInfo   `json:"system"`
	Feed          FeedMetadata `json:"feed"`
	Sort          string       `json:"sort"`
	TotalStations int          `json:"total_stations"`
	TotalMatching int          `json:"total_matching"`
	Offset        int          `json:"offset"`
	Limit         int          `json:"limit"`
	Count         int          `json:"count"`
	Stations      []Station    `json:"stations"`
	Warnings      []string     `json:"warnings,omitempty"`
	Source        string       `json:"source"`
}

// StationStatusResult is the JSON envelope returned by `bicis status` / `bicis_station_status`.
type StationStatusResult struct {
	System   SystemInfo   `json:"system"`
	Feed     FeedMetadata `json:"feed"`
	Station  Station      `json:"station"`
	Warnings []string     `json:"warnings,omitempty"`
	Source   string       `json:"source"`
}

// NearbyOptions controls `bicis nearby` / `bicis_nearby_stations`.
type NearbyOptions struct {
	RadiusKm float64 // default 1.0, range (0, 50]
	System   string  // optional system filter
	MinBikes *int
	MinDocks *int
	Limit    int // default 10, range [1, 200]
}

// NearbyStation pairs a merged Station with its exact Haversine distance from the query point.
type NearbyStation struct {
	Station
	DistanceKm float64 `json:"distance_km"`
	DistanceM  int     `json:"distance_m"`
}

// NearbyResult is the JSON envelope returned by `bicis nearby` / `bicis_nearby_stations`.
type NearbyResult struct {
	Lat              float64                      `json:"lat"`
	Lon              float64                      `json:"lon"`
	RadiusKm         float64                      `json:"radius_km"`
	CandidateSystems []string                     `json:"candidate_systems"`
	SystemsQueried   int                          `json:"systems_queried"`
	SystemsSucceeded int                          `json:"systems_succeeded"`
	SystemsFailed    int                          `json:"systems_failed"`
	SystemFeeds      map[string]SystemFeedSummary `json:"system_feeds,omitempty"`
	TotalMatching    int                          `json:"total_matching"`
	Limit            int                          `json:"limit"`
	Count            int                          `json:"count"`
	Stations         []NearbyStation              `json:"stations"`
	Warnings         []string                     `json:"warnings,omitempty"`
	Notes            []string                     `json:"notes,omitempty"`
	Source           string                       `json:"source"`
}

// SystemSummary is the live aggregate overview returned by `bicis summary` / `bicis_system_summary`.
type SystemSummary struct {
	System                         SystemInfo   `json:"system"`
	Feed                           FeedMetadata `json:"feed"`
	TotalStations                  int          `json:"total_stations"`
	StationsWithStatus             int          `json:"stations_with_status"`
	StationsInstalled              int          `json:"stations_installed"`
	StationsReportingInstalled     int          `json:"stations_reporting_installed"`
	StationsRenting                int          `json:"stations_renting"`
	StationsReportingRenting       int          `json:"stations_reporting_renting"`
	StationsReturning              int          `json:"stations_returning"`
	StationsReportingReturning     int          `json:"stations_reporting_returning"`
	StationsReportingBikes         int          `json:"stations_reporting_bikes"`
	StationsReportingDocks         int          `json:"stations_reporting_docks"`
	StationsReportingUsableBikes   int          `json:"stations_reporting_usable_bikes"`
	StationsReportingUsableDocks   int          `json:"stations_reporting_usable_docks"`
	StationsReportingBikesDisabled int          `json:"stations_reporting_bikes_disabled"`
	StationsReportingDocksDisabled int          `json:"stations_reporting_docks_disabled"`
	StationsReportingCapacity      int          `json:"stations_reporting_capacity"`
	StationsWithBikes              int          `json:"stations_with_bikes"`
	StationsWithDocks              int          `json:"stations_with_docks"`
	StationsWithUsableBikes        int          `json:"stations_with_usable_bikes"`
	StationsWithUsableDocks        int          `json:"stations_with_usable_docks"`
	TotalBikesAvailable            *int         `json:"total_bikes_available,omitempty"`
	UsableBikesAvailable           *int         `json:"usable_bikes_available,omitempty"`
	TotalBikesDisabled             *int         `json:"total_bikes_disabled,omitempty"`
	TotalDocksAvailable            *int         `json:"total_docks_available,omitempty"`
	UsableDocksAvailable           *int         `json:"usable_docks_available,omitempty"`
	TotalDocksDisabled             *int         `json:"total_docks_disabled,omitempty"`
	TotalCapacity                  *int         `json:"total_capacity,omitempty"`
	Warnings                       []string     `json:"warnings,omitempty"`
	Source                         string       `json:"source"`
}

// ValidStationSorts enumerates valid sort keys for `stations`.
var ValidStationSorts = []string{"name", "bikes", "docks", "capacity"}

// ValidGBFSVersions enumerates valid GBFS version filter values for `systems`.
var ValidGBFSVersions = []string{"2.3", "3.0"}
