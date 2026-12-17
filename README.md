# bicis-cli

Standalone, zero-dependency Go CLI and strictly read-only stdio MCP server for Spain's national public bike-sharing network across **25 municipal and metropolitan GBFS v2.3 & v3.0 systems** (2,700+ live stations).

## Scope & Bicing Exclusion

`bicis-cli` embeds a verified static registry of Spain's 25 public municipal/metropolitan bike-sharing feeds from the official [MobilityData GBFS catalog](https://github.com/MobilityData/gbfs):

| ID | System | City | Region | GBFS |
|---|---|---|---|---|
| `ambici` | AMBici | Barcelona metropolitana | Cataluña | 2.3 |
| `bibo` | Bibo | Boadilla del Monte | Comunidad de Madrid | 2.3 |
| `biciarteixo` | BiciArteixo | Arteixo | Galicia | 2.3 |
| `bicicoruna` | BiciCoruña | A Coruña | Galicia | 3.0 |
| `bicilog` | BiciLOG | Logroño | La Rioja | 2.3 |
| `bicimad` | BiciMAD | Madrid | Comunidad de Madrid | 3.0 |
| `bicimislata` | BiciMislata | Mislata | Comunitat Valenciana | 2.3 |
| `bicinrivas` | BicinRivas | Rivas-Vaciamadrid | Comunidad de Madrid | 3.0 |
| `bicipalma` | BiciPalma | Palma | Illes Balears | 2.3 |
| `biki` | BIKI | Valladolid | Castilla y León | 3.0 |
| `bilbaobizi` | Bilbao Bizi | Bilbao | País Vasco | 3.0 |
| `bizi` | Bizi | Zaragoza | Aragón | 3.0 |
| `bizkaibizi` | BizkaiBizi | Bilbao / Bizkaia | País Vasco | 2.3 |
| `bizkaibizi4` | BizkaiBizi 4.0 | Bilbao / Bizkaia | País Vasco | 2.3 |
| `dbizi` | Dbizi | Donostia / San Sebastián | País Vasco | 3.0 |
| `ganxeta` | Ganxeta | Reus | Cataluña | 3.0 |
| `lovesharing` | Lovesharing | Canarias | Canarias | 2.3 |
| `moxsi` | Sítycleta / moxsi | Las Palmas de Gran Canaria | Canarias | 2.3 |
| `mugibike` | MugiBIKE | Vitoria-Gasteiz | País Vasco | 3.0 |
| `nextbike-leon` | Nextbike León | León | Castilla y León | 2.3 |
| `roquebike` | Roquebike | Roquetas de Mar | Andalucía | 2.3 |
| `sevici` | Sevici | Sevilla | Andalucía | 3.0 |
| `torrentbici` | Torrentbici | Torrent | Comunitat Valenciana | 2.3 |
| `tuebici` | TUeBICI | Santander | Cantabria | 2.3 |
| `valenbisi` | Valenbisi | Valencia | Comunitat Valenciana | 3.0 |

- **Barcelona Bicing is intentionally excluded** to avoid overlap with `samuelcorsan/reforma-digital` issue #267 (metropolitan Barcelona **AMBici** is included).
- Private scooter, moped, car-sharing, and private bike-rental fleets (Bird, Cooltra, Getaround, Donkey Republic) are excluded.

## Installation

### From source (Go 1.24+)

```bash
go install github.com/AbrahamCete/bicis-cli/cmd/bicis@latest
```

### Build locally (zero external dependencies)

```bash
CGO_ENABLED=0 go build -o bicis ./cmd/bicis
```

## CLI Usage

All data commands and `version` emit JSON by default (`--human` prints terminal-sanitized human output; `help` prints plain text; `mcp` speaks JSON-RPC 2.0 over stdio).

```bash
# List all 25 registered Spanish public bike-sharing systems (offline)
bicis systems
bicis systems --region "País Vasco" --human
bicis systems --version 3.0

# List live stations and availability for one system
bicis stations --system bicimad --sort bikes --limit 10
bicis stations --system ambici --min-bikes 3 --renting-only --human

# Fetch live status for one specific station ID
bicis status --system bicimad --station 1406

# Find nearest live stations around Spain coordinates (WGS84)
bicis nearby --lat 40.4168 --lon -3.7038 --radius 0.8 --min-bikes 1 --human
bicis nearby --lat 39.4699 --lon -0.3763 --radius 1.0 --limit 5

# Live aggregate overview for one system
bicis summary --system valenbisi --human
```

## Read-Only MCP Server (`bicis mcp`)

`bicis mcp` runs a strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout with five tools (`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`):

- `bicis_list_systems` — list/filter the 25 Spanish public bike-sharing systems (offline).
- `bicis_list_stations` — live merged `station_information` + `station_status` with filtering, sorting, and pagination.
- `bicis_station_status` — live availability and metadata for a single `station_id`.
- `bicis_nearby_stations` — nearest live stations around Spain WGS84 coordinates (bounded candidate fan-out + full-precision Haversine distance).
- `bicis_system_summary` — live aggregate availability metrics and feed freshness (`ttl`, `last_updated`).

Example MCP client configuration:

```json
{
  "mcpServers": {
    "bicis": {
      "command": "bicis",
      "args": ["mcp"]
    }
  }
}
```

## Environment Variables & Network Policy

- `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY`: honored automatically by Go's standard HTTP transport for live production HTTPS requests.
- `BICIS_BASE_URL`: strictly restricted to loopback overrides (`localhost`, `127.0.0.1`, `[::1]`) for local testing only; rejects non-loopback hosts, credentials, queries, fragments, and empty/whitespace values (fails closed with exit code `2`). When set, proxies are disabled (`Proxy: nil`), dialing is restricted to loopback addresses, and requests route to `<BICIS_BASE_URL>/<system_id>/gbfs.json`.
- `BICIS_LIVE=1`: enables opt-in live integration tests (`BICIS_LIVE=1 go test -v -count=1 -run TestLive ./...`).

## Security, Data Honesty & Limitations

- **SSRF & origin guard**: every feed URL returned inside `gbfs.json` and every HTTP redirect hop must remain on the exact verified `https` origin (scheme + host + port) for that system.
- **GBFS v2.3 & v3.0 normalization**: handles both v2.3 (`data.<lang>.feeds[]`, string `name`, `num_bikes_available`, integer `0`/`1` booleans, Unix epoch timestamps) and v3.0 (`data.feeds[]`, multilingual array `name`, `num_vehicles_available`, RFC 3339 timestamps).
- **Zero fabricated values**: missing or null upstream counts/booleans are omitted (`*int`, `*bool`) rather than fabricated as `0` or `false`. Stations with missing counts excluded by `--min-bikes`/`--min-docks`/`--renting-only` or invalid `(0, 0)` coordinates in `nearby` are explicitly reported in `warnings`.
- **Resilience**: 16 MiB decompressed response cap, strict UTF-8 / duplicate-key / unpaired-surrogate rejection, immediate stop on HTTP `403`/`429`, and at most one retry on `503`/transient errors respecting a bounded RFC 9110 `Retry-After` (<= 5s).
- **Upstream availability**: municipal feeds are operated independently by their operators (PBSC/Lyft, Nextbike, Cyclocity/JCDecaux, Fifteen, Ganxeta) and may experience temporary outages or schema updates; multi-system `nearby` queries report individual system failures in `warnings` and fail only when all candidate systems fail.

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Upstream, network, origin-guard, rate-limit (`403`/`429`), malformed JSON, or stdout write error |
| `2` | Invalid arguments, coordinates, flags, numeric bounds, or invalid `BICIS_BASE_URL` |
| `3` | System or station not found, or ambiguous system identifier |

## License

MIT License — Copyright (c) 2026 AbrahamCete. See [LICENSE](LICENSE).
