package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/bicis-cli/internal/bicis"
)

const (
	defaultCommandTimeout = 20 * time.Second
	defaultStationsLimit  = 50
	defaultNearbyLimit    = 10
	defaultNearbyRadiusKm = 1.0
)

// App encapsulates CLI dependencies for testable execution.
type App struct {
	Version string
	Client  *bicis.Client
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	RunMCP  func(ctx context.Context, client *bicis.Client, in io.Reader, out io.Writer) error
}

// Run executes the CLI command and returns a stable exit code (0/1/2/3).
func (a *App) Run(ctx context.Context, args []string) int {
	if a.Client == nil {
		a.Client = bicis.NewClient()
	}
	if a.Version == "" {
		a.Version = "dev"
	}

	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(a.Stderr, false, err)
		}
		return ExitOK
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "-h", "--help":
		if len(rest) > 0 {
			return writeError(a.Stderr, EffectiveHumanFlag(rest), &bicis.ValidationError{Message: fmt.Sprintf("unexpected argument %q for %s", rest[0], cmd)})
		}
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(a.Stderr, false, err)
		}
		return ExitOK
	case "help":
		return a.runHelp(ctx, rest)
	case "version", "--version":
		return a.runVersion(ctx, rest)
	case "systems":
		return a.runSystems(ctx, rest)
	case "stations":
		return a.runStations(ctx, rest)
	case "status":
		return a.runStatus(ctx, rest)
	case "nearby":
		return a.runNearby(ctx, rest)
	case "summary":
		return a.runSummary(ctx, rest)
	case "mcp":
		return a.runMCP(ctx, rest)
	default:
		return writeError(a.Stderr, EffectiveHumanFlag(args), &bicis.ValidationError{Message: fmt.Sprintf("unknown command %q (run 'bicis help' for usage)", cmd)})
	}
}

func (a *App) runHelp(ctx context.Context, args []string) int {
	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(a.Stderr, false, err)
		}
		return ExitOK
	}
	if len(args) > 1 {
		return writeError(a.Stderr, EffectiveHumanFlag(args), &bicis.ValidationError{Message: "help accepts at most one command name"})
	}
	if strings.HasPrefix(args[0], "-") {
		return writeError(a.Stderr, EffectiveHumanFlag(args), &bicis.ValidationError{Message: fmt.Sprintf("unknown flag %q for help", args[0])})
	}
	text, ok := commandHelpText(args[0])
	if !ok {
		return writeError(a.Stderr, false, &bicis.ValidationError{Message: fmt.Sprintf("unknown help topic %q", args[0])})
	}
	if err := writeBytesContext(ctx, a.Stdout, []byte(text)); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runVersion(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("version")
	var human bool
	fs.BoolVar(&human, "human", false, "human-readable output")
	pos, err := parseFlags(fs, args, map[string]bool{"--human": true, "-human": true}, nil, nil)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: fmt.Sprintf("unexpected argument %q", pos[0])})
	}
	if human {
		if err := writeBytesContext(ctx, a.Stdout, []byte(fmt.Sprintf("bicis-cli %s\n", sanitizeText(a.Version)))); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, map[string]string{"name": "bicis-cli", "version": a.Version}); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runMCP(ctx context.Context, args []string) int {
	if len(args) > 0 {
		return writeError(a.Stderr, EffectiveHumanFlag(args), &bicis.ValidationError{Message: fmt.Sprintf("mcp does not accept arguments (got %q)", args[0])})
	}
	if a.RunMCP == nil {
		return writeError(a.Stderr, false, fmt.Errorf("MCP server runner is not configured"))
	}
	if err := a.RunMCP(ctx, a.Client, a.Stdin, a.Stdout); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runSystems(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("systems")
	var (
		city   string
		region string
		ver    string
		human  bool
	)
	fs.StringVar(&city, "city", "", "filter by city or system name (accent-insensitive)")
	fs.StringVar(&region, "region", "", "filter by autonomous community (accent-insensitive)")
	fs.StringVar(&ver, "version", "", "filter by GBFS version: 2.3 or 3.0")
	fs.BoolVar(&human, "human", false, "human-readable output")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--city": true, "-city": true,
		"--region": true, "-region": true,
		"--version": true, "-version": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: fmt.Sprintf("systems does not accept positional arguments (got %q)", pos[0])})
	}

	res, err := a.Client.Systems(bicis.SystemFilter{
		City:    city,
		Region:  region,
		Version: ver,
	})
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	if human {
		if err := renderSystemsHuman(ctx, a.Stdout, res); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runStations(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("stations")
	var (
		system      string
		query       string
		minBikesStr string
		minDocksStr string
		rentingOnly bool
		sortBy      string
		limitStr    string
		offsetStr   string
		human       bool
		timeout     time.Duration
	)
	fs.StringVar(&system, "system", "", "system ID or name (e.g. bicimad, valenbisi, ambici)")
	fs.StringVar(&query, "query", "", "filter stations by name, address, or ID (accent-insensitive)")
	fs.StringVar(&minBikesStr, "min-bikes", "", "minimum bikes/vehicles available")
	fs.StringVar(&minDocksStr, "min-docks", "", "minimum docks available")
	fs.BoolVar(&rentingOnly, "renting-only", false, "only include stations actively renting (is_renting=true)")
	fs.StringVar(&sortBy, "sort", "name", "sort order: name, bikes, docks, or capacity")
	fs.StringVar(&limitStr, "limit", strconv.Itoa(defaultStationsLimit), "maximum stations to return (0 = all matching after offset; positive max 5000)")
	fs.StringVar(&offsetStr, "offset", "0", "number of matching stations to skip")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{
		"--human": true, "-human": true,
		"--renting-only": true, "-renting-only": true,
	}
	valFlags := map[string]bool{
		"--system": true, "-system": true,
		"--query": true, "-query": true,
		"--min-bikes": true, "-min-bikes": true,
		"--min-docks": true, "-min-docks": true,
		"--sort": true, "-sort": true,
		"--limit": true, "-limit": true,
		"--offset": true, "-offset": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if system == "" && len(pos) == 1 {
		system = pos[0]
		pos = nil
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: fmt.Sprintf("unexpected argument %q", pos[0])})
	}
	if system == "" {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--system is required (run 'bicis systems' to list supported systems)"})
	}

	limit, err := parseStrictBase10Int(limitStr, "limit")
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	offset, err := parseStrictBase10Int(offsetStr, "offset")
	if err != nil {
		return writeError(a.Stderr, human, err)
	}

	var minBikes, minDocks *int
	if minBikesStr != "" {
		v, err := parseStrictBase10Int(minBikesStr, "min-bikes")
		if err != nil {
			return writeError(a.Stderr, human, err)
		}
		minBikes = &v
	}
	if minDocksStr != "" {
		v, err := parseStrictBase10Int(minDocksStr, "min-docks")
		if err != nil {
			return writeError(a.Stderr, human, err)
		}
		minDocks = &v
	}

	opts := bicis.StationsOptions{
		Query:       query,
		MinBikes:    minBikes,
		MinDocks:    minDocks,
		RentingOnly: rentingOnly,
		Sort:        sortBy,
		Limit:       limit,
		Offset:      offset,
	}
	if err := bicis.ValidateStationsOptions(system, opts); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Stations(reqCtx, system, opts)
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	if human {
		if err := renderStationsHuman(ctx, a.Stdout, res); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runStatus(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("status")
	var (
		system    string
		stationID string
		human     bool
		timeout   time.Duration
	)
	fs.StringVar(&system, "system", "", "system ID or name")
	fs.StringVar(&stationID, "station", "", "station ID within the system")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--system": true, "-system": true,
		"--station": true, "-station": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: fmt.Sprintf("status does not accept positional arguments (got %q)", pos[0])})
	}
	if system == "" {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--system is required"})
	}
	if stationID == "" {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--station is required"})
	}
	if err := bicis.ValidateStationStatusArgs(system, stationID); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.StationStatus(reqCtx, system, stationID)
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	if human {
		if err := renderStationStatusHuman(ctx, a.Stdout, res); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runNearby(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("nearby")
	var (
		latStr      string
		lonStr      string
		radiusStr   string
		system      string
		minBikesStr string
		minDocksStr string
		limitStr    string
		human       bool
		timeout     time.Duration
	)
	fs.StringVar(&latStr, "lat", "", "latitude in WGS84 degrees (Spain: 26..45)")
	fs.StringVar(&lonStr, "lon", "", "longitude in WGS84 degrees (Spain: -20..6)")
	fs.StringVar(&radiusStr, "radius", strconv.FormatFloat(defaultNearbyRadiusKm, 'f', -1, 64), "search radius in km (> 0 and <= 50)")
	fs.StringVar(&system, "system", "", "optional system ID to restrict search")
	fs.StringVar(&minBikesStr, "min-bikes", "", "minimum bikes/vehicles available")
	fs.StringVar(&minDocksStr, "min-docks", "", "minimum docks available")
	fs.StringVar(&limitStr, "limit", strconv.Itoa(defaultNearbyLimit), "maximum nearby stations to return (1..200)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
		"--radius": true, "-radius": true,
		"--system": true, "-system": true,
		"--min-bikes": true, "-min-bikes": true,
		"--min-docks": true, "-min-docks": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	signedNumFlags := map[string]bool{
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedNumFlags)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: fmt.Sprintf("nearby does not accept positional arguments (got %q)", pos[0])})
	}
	if latStr == "" {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--lat is required"})
	}
	if lonStr == "" {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--lon is required"})
	}

	lat, err := bicis.ParseStrictDecimal(latStr, "--lat")
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	lon, err := bicis.ParseStrictDecimal(lonStr, "--lon")
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	radiusKm, err := bicis.ParseStrictDecimal(radiusStr, "--radius")
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	limit, err := parseStrictBase10Int(limitStr, "limit")
	if err != nil {
		return writeError(a.Stderr, human, err)
	}

	var minBikes, minDocks *int
	if minBikesStr != "" {
		v, err := parseStrictBase10Int(minBikesStr, "min-bikes")
		if err != nil {
			return writeError(a.Stderr, human, err)
		}
		minBikes = &v
	}
	if minDocksStr != "" {
		v, err := parseStrictBase10Int(minDocksStr, "min-docks")
		if err != nil {
			return writeError(a.Stderr, human, err)
		}
		minDocks = &v
	}

	opts := bicis.NearbyOptions{
		RadiusKm: radiusKm,
		System:   system,
		MinBikes: minBikes,
		MinDocks: minDocks,
		Limit:    limit,
	}
	if err := bicis.ValidateNearbyOptions(lat, lon, opts); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Nearby(reqCtx, lat, lon, opts)
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	if human {
		if err := renderNearbyHuman(ctx, a.Stdout, res); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runSummary(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("summary")
	var (
		system  string
		human   bool
		timeout time.Duration
	)
	fs.StringVar(&system, "system", "", "system ID or name")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--system": true, "-system": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if system == "" && len(pos) == 1 {
		system = pos[0]
		pos = nil
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: fmt.Sprintf("unexpected argument %q", pos[0])})
	}
	if system == "" {
		return writeError(a.Stderr, human, &bicis.ValidationError{Message: "--system is required"})
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	sum, err := a.Client.Summary(reqCtx, system)
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	if human {
		if err := renderSummaryHuman(ctx, a.Stdout, sum); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, sum); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parseStrictBase10Int(raw, flagName string) (int, error) {
	if bicis.HasInvalidInputText(raw) {
		return 0, &bicis.ValidationError{Message: fmt.Sprintf("invalid --%s: contains invalid UTF-8 or control characters", flagName)}
	}
	s := raw
	if s == "" {
		return 0, &bicis.ValidationError{Message: fmt.Sprintf("--%s must not be empty", flagName)}
	}
	start := 0
	if s[0] == '-' {
		start = 1
		if len(s) == 1 {
			return 0, &bicis.ValidationError{Message: fmt.Sprintf("invalid --%s %q: expected base-10 integer", flagName, raw)}
		}
	}
	digits := s[start:]
	if len(digits) > 1 && digits[0] == '0' {
		return 0, &bicis.ValidationError{Message: fmt.Sprintf("invalid --%s %q: leading zeros are not allowed (base-10 integer expected)", flagName, raw)}
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, &bicis.ValidationError{Message: fmt.Sprintf("invalid --%s %q: expected base-10 integer", flagName, raw)}
		}
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, &bicis.ValidationError{Message: fmt.Sprintf("invalid --%s %q: integer out of range", flagName, raw)}
	}
	return v, nil
}

// EffectiveHumanFlag mirrors Go's flag bool parsing (strconv.ParseBool, respecting "--")
// so parse-error and early-env-error formatting match success formatting identically.
func EffectiveHumanFlag(args []string) bool {
	human := false
	for _, tok := range args {
		if tok == "--" {
			break
		}
		if tok == "--human" || tok == "-human" {
			human = true
			continue
		}
		if strings.HasPrefix(tok, "--human=") || strings.HasPrefix(tok, "-human=") {
			idx := strings.IndexByte(tok, '=')
			if v, err := strconv.ParseBool(tok[idx+1:]); err == nil {
				human = v
			}
		}
	}
	return human
}

func canonicalFlagName(tok string) string {
	return "--" + strings.TrimLeft(tok, "-")
}

func looksLikeNegativeNumber(s string) bool {
	return len(s) >= 2 && s[0] == '-' && (s[1] >= '0' && s[1] <= '9')
}

// parseFlags allows flags and positional arguments in any order, strictly enforces "--",
// rejects repeated occurrences of value flags across single/double-dash aliases,
// rejects empty/whitespace values on EVERY value-flag occurrence, rejects invalid UTF-8 tokens,
// and accepts negative coordinates (e.g. --lon -3.7038) on signedNumFlags while still rejecting
// option-looking tokens after value-taking flags.
func parseFlags(fs *flag.FlagSet, args []string, boolFlags, valFlags, signedNumFlags map[string]bool) ([]string, error) {
	var flagArgs []string
	var posArgs []string
	seenValFlags := make(map[string]bool)

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		if tok == "-h" || tok == "--help" {
			return nil, &bicis.ValidationError{Message: fmt.Sprintf("run 'bicis help %s' for command usage", fs.Name())}
		}
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			name := tok[:eq]
			val := tok[eq+1:]
			if valFlags[name] {
				canon := canonicalFlagName(name)
				if seenValFlags[canon] {
					return nil, &bicis.ValidationError{Message: fmt.Sprintf("flag %s must not be specified multiple times", canon)}
				}
				seenValFlags[canon] = true
				if !utf8.ValidString(val) {
					return nil, &bicis.ValidationError{Message: fmt.Sprintf("%s contains invalid UTF-8", canon)}
				}
				if strings.TrimSpace(val) == "" {
					return nil, &bicis.ValidationError{Message: fmt.Sprintf("%s must not be empty", canon)}
				}
				flagArgs = append(flagArgs, tok)
				continue
			}
			if boolFlags[name] {
				flagArgs = append(flagArgs, tok)
				continue
			}
			return nil, &bicis.ValidationError{Message: fmt.Sprintf("unknown flag %q", name)}
		}
		if boolFlags[tok] {
			flagArgs = append(flagArgs, tok)
			continue
		}
		if valFlags[tok] {
			canon := canonicalFlagName(tok)
			if seenValFlags[canon] {
				return nil, &bicis.ValidationError{Message: fmt.Sprintf("flag %s must not be specified multiple times", canon)}
			}
			seenValFlags[canon] = true
			if i+1 >= len(args) {
				return nil, &bicis.ValidationError{Message: fmt.Sprintf("flag %s requires a value", tok)}
			}
			next := args[i+1]
			allowNeg := signedNumFlags[tok] && looksLikeNegativeNumber(next)
			if !allowNeg && (next == "--" || (strings.HasPrefix(next, "-") && next != "-")) {
				return nil, &bicis.ValidationError{Message: fmt.Sprintf("flag %s requires a value (got option %q; pass %s=%s for a literal leading dash)", tok, next, tok, next)}
			}
			if !utf8.ValidString(next) {
				return nil, &bicis.ValidationError{Message: fmt.Sprintf("%s contains invalid UTF-8", canon)}
			}
			if strings.TrimSpace(next) == "" {
				return nil, &bicis.ValidationError{Message: fmt.Sprintf("%s must not be empty", canon)}
			}
			flagArgs = append(flagArgs, tok, next)
			i++
			continue
		}
		return nil, &bicis.ValidationError{Message: fmt.Sprintf("unknown flag %q", tok)}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, &bicis.ValidationError{Message: err.Error()}
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func writeUsage(ctx context.Context, w io.Writer) error {
	const usage = `bicis — Spain Bike-Sharing Network (GBFS v2.3 & v3.0) CLI & read-only stdio MCP server

Usage:
  bicis <command> [flags]

Commands:
  systems                         List the 25 registered Spanish GBFS bike-sharing systems (offline registry)
  stations                        List live stations & availability for one system
  status                          Fetch live availability for a specific station ID
  nearby                          Find nearest live stations around WGS84 Spain coordinates
  summary                         Fetch live aggregate availability summary for one system
  mcp                             Run read-only JSON-RPC 2.0 MCP server over stdio
  version                         Print CLI version
  help [command]                  Show general or per-command help (plain text)

Common flags:
  --human                         Terminal-safe human output (default: JSON for data commands & version; help is text, mcp is JSON-RPC stdio)
  --timeout <duration>            Request timeout (default: 20s)

Exit codes:
  0  Success
  1  Upstream, network, origin-guard, rate-limit (403/429), malformed response, cancellation, or stdout write error
  2  Invalid arguments, coordinates, flags, numeric bounds, or invalid BICIS_BASE_URL
  3  System or station not found, or ambiguous system identifier
`
	return writeBytesContext(ctx, w, []byte(usage))
}

func commandHelpText(cmd string) (string, bool) {
	switch cmd {
	case "systems":
		return "Usage: bicis systems [--city <name>] [--region <name>] [--version 2.3|3.0] [--human]\n" +
			"List the 25 Spanish GBFS bike-sharing systems in the embedded MobilityData registry (no network call).\n" +
			"Includes 23 municipal/metropolitan services, lovesharing (commercial/hotel-hosted Canarias network), and bizkaibizi4 (demo feed excluded from unscoped nearby).\n" +
			"Note: Barcelona Bicing is intentionally excluded due to samuelcorsan/reforma-digital issue #267; metropolitan AMBici is included.\n", true
	case "stations":
		return "Usage: bicis stations --system <id> [--query <text>] [--min-bikes <n>] [--min-docks <n>]\n" +
			"       [--renting-only] [--sort name|bikes|docks|capacity] [--limit 50] [--offset 0] [--human] [--timeout 20s]\n" +
			"Fetch live GBFS station_information + station_status for a Spanish system, with client-side filtering, sorting, and pagination.\n" +
			"--limit 0 returns all matching stations after offset (positive maximum is 5000).\n", true
	case "status":
		return "Usage: bicis status --system <id> --station <station_id> [--human] [--timeout 20s]\n" +
			"Fetch live merged metadata and availability for one specific station_id within a Spanish bike-sharing system.\n", true
	case "nearby":
		return "Usage: bicis nearby --lat <deg> --lon <deg> [--radius 1.0] [--system <id>] [--min-bikes <n>] [--min-docks <n>] [--limit 10] [--human] [--timeout 20s]\n" +
			"Find live stations within radius km (0 < radius <= 50) of Spain WGS84 coordinates (lat [26, 45], lon [-20, 6]).\n" +
			"When --system is omitted, only candidate systems intersecting radius + system coverage are queried concurrently.\n", true
	case "summary":
		return "Usage: bicis summary --system <id> [--human] [--timeout 20s]\n" +
			"Fetch live aggregate availability statistics (stations, bikes, docks, capacity, feed TTL/timestamp) for one system.\n", true
	case "mcp":
		return "Usage: bicis mcp\nRun the strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout.\n", true
	case "version":
		return "Usage: bicis version [--human]\nPrint the CLI version (JSON by default, plain text with --human).\n", true
	case "help":
		return "Usage: bicis help [command]\nShow general usage or detailed help for one command (systems, stations, status, nearby, summary, mcp, version, help).\n", true
	default:
		return "", false
	}
}
