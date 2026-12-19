package bicis

import (
	"fmt"
	"sort"
	"strings"
)

// embeddedSystems holds the verified static registry of 26 Spanish bike-sharing systems
// from MobilityData's official GBFS systems.csv catalog (24 municipal/metropolitan public
// services, plus Lovesharing commercial/hotel-hosted Canarias network and BizkaiBizi 4.0
// demo/pilot feed excluded from default unscoped nearby discovery).
var embeddedSystems = []SystemInfo{
	{
		ID:                  "ambici",
		GBFSSystemID:        "nextbike_bs",
		Name:                "AMBici",
		City:                "Barcelona metropolitana",
		Region:              "Cataluña",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bs/gbfs.json",
		WebsiteURL:          "https://www.ambici.cat/",
		CenterLat:           41.3712,
		CenterLon:           2.0985,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_bs/"},
		Aliases:             []string{"amb", "barcelona metropolitana"},
	},
	{
		ID:                  "bibo",
		GBFSSystemID:        "nextbike_by",
		Name:                "Bibo",
		City:                "Boadilla del Monte",
		Region:              "Comunidad de Madrid",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_by/gbfs.json",
		WebsiteURL:          "https://www.biciboadilla.com/",
		CenterLat:           40.4173,
		CenterLon:           -3.8940,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_by/"},
		Aliases:             []string{"boadilla", "biciboadilla"},
	},
	{
		ID:                  "biciarteixo",
		GBFSSystemID:        "nextbike_aa",
		Name:                "BiciArteixo",
		City:                "Arteixo",
		Region:              "Galicia",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_aa/gbfs.json",
		WebsiteURL:          "https://www.biciarteixo.com/",
		CenterLat:           43.3225,
		CenterLon:           -8.4896,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_aa/"},
		Aliases:             []string{"arteixo"},
	},
	{
		ID:                  "bicicoruna",
		GBFSSystemID:        "acoruna",
		Name:                "BiciCoruña",
		City:                "A Coruña",
		Region:              "Galicia",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://acoruna.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://www.bicicoruna.es",
		CenterLat:           43.3623,
		CenterLon:           -8.4115,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"acoruna.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"coruna", "la coruna"},
	},
	{
		ID:                  "bicilog",
		GBFSSystemID:        "nextbike_ej",
		Name:                "BiciLOG",
		City:                "Logroño",
		Region:              "La Rioja",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_ej/gbfs.json",
		WebsiteURL:          "https://www.nextbike-bicilog.com/",
		CenterLat:           42.4621,
		CenterLon:           -2.4467,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_ej/"},
		Aliases:             []string{"logrono"},
	},
	{
		ID:                  "bicimad",
		GBFSSystemID:        "bicimad_madrid",
		Name:                "BiciMAD",
		City:                "Madrid",
		Region:              "Comunidad de Madrid",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://madrid.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://www.bicimad.com",
		CenterLat:           40.4253,
		CenterLon:           -3.6880,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"madrid.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"madrid"},
	},
	{
		ID:                  "bicimislata",
		GBFSSystemID:        "nextbike_ad",
		Name:                "BiciMislata",
		City:                "Mislata",
		Region:              "Comunitat Valenciana",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_ad/gbfs.json",
		WebsiteURL:          "https://bicimislata.mibisivalencia.es",
		CenterLat:           39.4735,
		CenterLon:           -0.4101,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_ad/"},
		Aliases:             []string{"mislata"},
	},
	{
		ID:                  "bicing",
		GBFSSystemID:        "bike_barcelona",
		Name:                "Bicing",
		City:                "Barcelona",
		Region:              "Cataluña",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://barcelona.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://www.bicing.barcelona/",
		CenterLat:           41.3994,
		CenterLon:           2.1676,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"barcelona.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"bike_barcelona", "bicing barcelona"},
	},
	{
		ID:                  "bicinrivas",
		GBFSSystemID:        "rivas",
		Name:                "BicinRivas",
		City:                "Rivas-Vaciamadrid",
		Region:              "Comunidad de Madrid",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://rivas.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://bicinrivas.rivasciudad.es/",
		CenterLat:           40.3550,
		CenterLon:           -3.5318,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"rivas.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"rivas-vaciamadrid"},
	},
	{
		ID:                  "bicipalma",
		GBFSSystemID:        "nextbike_ea",
		Name:                "BiciPalma",
		City:                "Palma",
		Region:              "Illes Balears",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_ea/gbfs.json",
		WebsiteURL:          "https://www.bicipalma.com/",
		CenterLat:           39.5819,
		CenterLon:           2.6554,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_ea/"},
		Aliases:             []string{"palma", "mallorca"},
	},
	{
		ID:                  "biki",
		GBFSSystemID:        "BIKI_valladolid",
		Name:                "BIKI",
		City:                "Valladolid",
		Region:              "Castilla y León",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://valladolid.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://biki-valladolid.es",
		CenterLat:           41.6418,
		CenterLon:           -4.7299,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"valladolid.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"valladolid"},
	},
	{
		ID:                  "bilbaobizi",
		GBFSSystemID:        "bilbao",
		Name:                "Bilbao Bizi",
		City:                "Bilbao",
		Region:              "País Vasco",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://bilbao.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://www.bilbao.eus/apps/bilbaobizi/preguntas_frecuentes_es.htm",
		CenterLat:           43.2605,
		CenterLon:           -2.9354,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"bilbao.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"bilbaobizi", "bilbao bizi"},
	},
	{
		ID:                  "bizi",
		GBFSSystemID:        "zaragoza",
		Name:                "Bizi",
		City:                "Zaragoza",
		Region:              "Aragón",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://zaragoza.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://bizi.zaragoza.es",
		CenterLat:           41.6486,
		CenterLon:           -0.8940,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"zaragoza.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"bizi zaragoza"},
	},
	{
		ID:                  "bizkaibizi",
		GBFSSystemID:        "nextbike_bw",
		Name:                "BizkaiBizi",
		City:                "Bilbao / Bizkaia",
		Region:              "País Vasco",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bw/gbfs.json",
		WebsiteURL:          "https://www.bizkaibizi.eus/",
		CenterLat:           43.3160,
		CenterLon:           -2.9996,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_bw/"},
		Aliases:             []string{"bizkaia"},
	},
	{
		ID:                  "bizkaibizi4",
		GBFSSystemID:        "nextbike_bk",
		Name:                "BizkaiBizi 4.0",
		City:                "Bilbao / Bizkaia",
		Region:              "País Vasco",
		GBFSVersion:         "2.3",
		AccessType:          "demo",
		DefaultNearby:       false,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_bk/gbfs.json",
		WebsiteURL:          "https://www.bizkaibizi.eus/",
		CenterLat:           43.2912,
		CenterLon:           -2.8740,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_bk/"},
		Aliases:             []string{"bizkaibizi 4.0"},
	},
	{
		ID:                  "dbizi",
		GBFSSystemID:        "sansebastian",
		Name:                "Dbizi",
		City:                "Donostia / San Sebastián",
		Region:              "País Vasco",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://sansebastian.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json",
		WebsiteURL:          "https://www.dbizi.eus",
		CenterLat:           43.3131,
		CenterLon:           -1.9780,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"sansebastian.publicbikesystem.net"},
		AllowedPathPrefixes: []string{"/customer/gbfs/"},
		Aliases:             []string{"donostia", "san sebastian"},
	},
	{
		ID:                  "ganxeta",
		GBFSSystemID:        "ganxeta_reus",
		Name:                "Ganxeta",
		City:                "Reus",
		Region:              "Cataluña",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.ganxeta.cat/v3/gbfs.json",
		WebsiteURL:          "https://ganxeta.cat",
		CenterLat:           41.1533,
		CenterLon:           1.1066,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.ganxeta.cat"},
		AllowedPathPrefixes: []string{"/v3/"},
		Aliases:             []string{"reus"},
	},
	{
		ID:                  "lovesharing",
		GBFSSystemID:        "nextbike_ls",
		Name:                "Lovesharing",
		City:                "Canarias",
		Region:              "Canarias",
		GBFSVersion:         "2.3",
		AccessType:          "commercial",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_ls/gbfs.json",
		WebsiteURL:          "https://www.lovesharing.com/bikesharing/es/",
		CenterLat:           28.3600,
		CenterLon:           -14.5800,
		CoverageRadiusKm:    180,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_ls/"},
		Aliases:             []string{"canary islands", "lovesharing canarias"},
	},
	{
		ID:                  "moxsi",
		GBFSSystemID:        "nextbike_el",
		Name:                "Sítycleta / moxsi",
		City:                "Las Palmas de Gran Canaria",
		Region:              "Canarias",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_el/gbfs.json",
		WebsiteURL:          "https://www.moxsi.es/",
		CenterLat:           28.1135,
		CenterLon:           -15.4332,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_el/"},
		Aliases:             []string{"sitycleta", "las palmas"},
	},
	{
		ID:                  "mugibike",
		GBFSSystemID:        "mugibike_vitoria",
		Name:                "MugiBIKE",
		City:                "Vitoria-Gasteiz",
		Region:              "País Vasco",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.partners.fifteen.eu/gbfs/3.0/vitoria/en/gbfs.json",
		WebsiteURL:          "https://www.mugibike.eus",
		CenterLat:           42.8483,
		CenterLon:           -2.6799,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.partners.fifteen.eu"},
		AllowedPathPrefixes: []string{"/gbfs/3.0/vitoria/"},
		Aliases:             []string{"vitoria", "vitoria-gasteiz"},
	},
	{
		ID:                  "nextbike-leon",
		GBFSSystemID:        "nextbike_sl",
		Name:                "Nextbike León",
		City:                "León",
		Region:              "Castilla y León",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_sl/gbfs.json",
		WebsiteURL:          "https://www.alsa-nextbike.es/leon/",
		CenterLat:           42.5969,
		CenterLon:           -5.5742,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_sl/"},
		Aliases:             []string{"leon"},
	},
	{
		ID:                  "roquebike",
		GBFSSystemID:        "nextbike_ra",
		Name:                "Roquebike",
		City:                "Roquetas de Mar",
		Region:              "Andalucía",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_ra/gbfs.json",
		WebsiteURL:          "https://www.nextbike.es/roquebike",
		CenterLat:           36.7690,
		CenterLon:           -2.6062,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_ra/"},
		Aliases:             []string{"roquetas", "almeria"},
	},
	{
		ID:                  "sevici",
		GBFSSystemID:        "seville",
		Name:                "Sevici",
		City:                "Sevilla",
		Region:              "Andalucía",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://api.cyclocity.fr/contracts/seville/gbfs/v3/gbfs.json",
		WebsiteURL:          "https://www.sevici.es/",
		CenterLat:           37.3886,
		CenterLon:           -5.9823,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"api.cyclocity.fr"},
		AllowedPathPrefixes: []string{"/contracts/seville/"},
		Aliases:             []string{"sevilla"},
	},
	{
		ID:                  "torrentbici",
		GBFSSystemID:        "nextbike_en",
		Name:                "Torrentbici",
		City:                "Torrent",
		Region:              "Comunitat Valenciana",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_en/gbfs.json",
		WebsiteURL:          "https://www.mibisivalencia.es/torrentbici/",
		CenterLat:           39.4317,
		CenterLon:           -0.4722,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_en/"},
		Aliases:             []string{"torrent"},
	},
	{
		ID:                  "tuebici",
		GBFSSystemID:        "nextbike_ek",
		Name:                "TUeBICI",
		City:                "Santander",
		Region:              "Cantabria",
		GBFSVersion:         "2.3",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_ek/gbfs.json",
		WebsiteURL:          "https://www.tuebici.es/",
		CenterLat:           43.4624,
		CenterLon:           -3.8193,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"gbfs.nextbike.net"},
		AllowedPathPrefixes: []string{"/maps/gbfs/v2/nextbike_ek/"},
		Aliases:             []string{"santander"},
	},
	{
		ID:                  "valenbisi",
		GBFSSystemID:        "valence",
		Name:                "Valenbisi",
		City:                "Valencia",
		Region:              "Comunitat Valenciana",
		GBFSVersion:         "3.0",
		AccessType:          "municipal",
		DefaultNearby:       true,
		DiscoveryURL:        "https://api.cyclocity.fr/contracts/valence/gbfs/v3/gbfs.json",
		WebsiteURL:          "https://www.valenbisi.es/",
		CenterLat:           39.4717,
		CenterLon:           -0.3714,
		CoverageRadiusKm:    35,
		AllowedHosts:        []string{"api.cyclocity.fr"},
		AllowedPathPrefixes: []string{"/contracts/valence/"},
		Aliases:             []string{"valencia"},
	},
}

func cloneSystem(s SystemInfo) SystemInfo {
	cp := s
	if len(s.AllowedHosts) > 0 {
		cp.AllowedHosts = append([]string(nil), s.AllowedHosts...)
	}
	if len(s.AllowedPathPrefixes) > 0 {
		cp.AllowedPathPrefixes = append([]string(nil), s.AllowedPathPrefixes...)
	}
	if len(s.Aliases) > 0 {
		cp.Aliases = append([]string(nil), s.Aliases...)
	}
	return cp
}

// AllSystems returns a defensive copy of all 26 embedded Spanish public bike-sharing systems.
func AllSystems() []SystemInfo {
	out := make([]SystemInfo, len(embeddedSystems))
	for i, s := range embeddedSystems {
		out[i] = cloneSystem(s)
	}
	return out
}

// ListSystems filters the embedded static registry offline without network I/O.
func ListSystems(filter SystemFilter) (*SystemsResult, error) {
	if err := ValidateSystemFilter(filter); err != nil {
		return nil, err
	}
	cityFold := FoldText(filter.City)
	regionFold := FoldText(filter.Region)
	verTrim := strings.TrimSpace(filter.Version)

	out := make([]SystemInfo, 0, len(embeddedSystems))
	for _, s := range embeddedSystems {
		if verTrim != "" && s.GBFSVersion != verTrim {
			continue
		}
		if cityFold != "" && !strings.Contains(FoldText(s.City), cityFold) && !strings.Contains(FoldText(s.Name), cityFold) {
			continue
		}
		if regionFold != "" && !strings.Contains(FoldText(s.Region), regionFold) {
			continue
		}
		out = append(out, cloneSystem(s))
	}

	return &SystemsResult{
		TotalRegistry: len(embeddedSystems),
		Count:         len(out),
		Systems:       out,
		Notes: []string{
			"Registry includes 24 municipal/metropolitan services, lovesharing (commercial/hotel-hosted network in Canarias), and bizkaibizi4 (demo/pilot feed excluded from unscoped nearby discovery).",
		},
		Source: SourceRegistry,
	}, nil
}

// ResolveSystem resolves a caller-provided system identifier (canonical ID, MobilityData GBFS ID,
// display name, or unambiguous alias/city) against the embedded 26-system registry.
func ResolveSystem(raw string) (SystemInfo, error) {
	if err := validateSystemToken(raw); err != nil {
		return SystemInfo{}, err
	}
	q := FoldText(raw)

	// Pass 1: exact canonical ID or MobilityData GBFS system ID match.
	for _, s := range embeddedSystems {
		if FoldText(s.ID) == q || FoldText(s.GBFSSystemID) == q {
			return cloneSystem(s), nil
		}
	}

	// Pass 2: exact name or alias match (must be unique).
	var exactMatches []SystemInfo
	for _, s := range embeddedSystems {
		if FoldText(s.Name) == q || FoldText(s.City) == q {
			exactMatches = append(exactMatches, s)
			continue
		}
		for _, a := range s.Aliases {
			if FoldText(a) == q {
				exactMatches = append(exactMatches, s)
				break
			}
		}
	}
	if len(exactMatches) == 1 {
		return cloneSystem(exactMatches[0]), nil
	}
	if len(exactMatches) > 1 {
		return SystemInfo{}, ambiguousSystemError(raw, exactMatches)
	}

	return SystemInfo{}, &NotFoundError{
		Code:    "not_found",
		Message: fmt.Sprintf("unknown bike-sharing system %q (run 'bicis systems' to list all %d supported systems)", strings.TrimSpace(raw), len(embeddedSystems)),
	}
}

func ambiguousSystemError(raw string, matches []SystemInfo) error {
	ids := make([]string, len(matches))
	for i, m := range matches {
		ids[i] = m.ID
	}
	sort.Strings(ids)
	return &NotFoundError{
		Code:    "ambiguous",
		Message: fmt.Sprintf("ambiguous system %q matches multiple systems: %s (use an exact system ID)", strings.TrimSpace(raw), strings.Join(ids, ", ")),
	}
}

// SelectNearbyCandidates selects embedded systems eligible for default unscoped nearby discovery
// whose coverage area intersects the search radius, bounded to avoid hammering all feeds.
// Systems with DefaultNearby=false (such as demo/pilot feeds) are excluded unless requested explicitly.
func SelectNearbyCandidates(lat, lon, radiusKm float64) []SystemInfo {
	type scored struct {
		sys  SystemInfo
		dist float64
	}
	var cands []scored
	for _, s := range embeddedSystems {
		if !s.DefaultNearby {
			continue
		}
		d := HaversineKm(lat, lon, s.CenterLat, s.CenterLon)
		if d <= radiusKm+s.CoverageRadiusKm {
			cands = append(cands, scored{sys: cloneSystem(s), dist: d})
		}
	}
	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].dist != cands[j].dist {
			return cands[i].dist < cands[j].dist
		}
		return cands[i].sys.ID < cands[j].sys.ID
	})
	out := make([]SystemInfo, len(cands))
	for i, c := range cands {
		out[i] = c.sys
	}
	return out
}

// SelectExcludedNearbySystems returns IDs of non-default (e.g. demo/pilot) systems whose coverage
// overlaps the requested area so nearby queries can transparently note their exclusion.
func SelectExcludedNearbySystems(lat, lon, radiusKm float64) []string {
	var ids []string
	for _, s := range embeddedSystems {
		if s.DefaultNearby {
			continue
		}
		if HaversineKm(lat, lon, s.CenterLat, s.CenterLon) <= radiusKm+s.CoverageRadiusKm {
			ids = append(ids, s.ID)
		}
	}
	sort.Strings(ids)
	return ids
}
