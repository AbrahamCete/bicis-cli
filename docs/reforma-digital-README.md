# bicis-cli

[bicis-cli](https://github.com/AbrahamCete/bicis-cli), de AbrahamCete (MIT): consulta en tiempo
real de la red pública de bicicleta compartida en España mediante feeds **GBFS v2.3 y v3.0** de 25
sistemas municipales y metropolitanos (>2.700 estaciones). Emite JSON en las órdenes de datos y
`version` (`--human` para texto saneado, `help` en texto plano y `mcp` en JSON-RPC 2.0 por stdio)
con códigos de salida estables (`0`, `1`, `2`, `3`). Incluye catálogo local (`systems`), listado y
filtrado en vivo (`stations`), estado puntual (`status`), proximidad Haversine (`nearby`), resumen
agregado (`summary`) y servidor MCP (`mcp`). Genera binarios autónomos Go (`CGO_ENABLED=0`) sin
dependencias externas para Linux, macOS y Windows; sigue su README para instalarlo.

No necesita cuenta ni clave de API, no guarda cookies ni ficheros locales y solo realiza consultas
HTTP `GET` de solo lectura a feeds GBFS públicos: ninguna orden modifica datos ni inicia sesiones.
No instala servicios en segundo plano, no abre navegadores y valida las coordenadas de España con
aviso explícito si latitud y longitud parecen invertidas.

`bicis mcp` sirve un servidor MCP por stdio con cinco herramientas de solo lectura
(`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`):
`bicis_list_systems`, `bicis_list_stations`, `bicis_station_status`, `bicis_nearby_stations` y
`bicis_system_summary`. Un agente lo arranca con `{"command": "bicis", "args": ["mcp"]}`.

## Límites y fuente de datos

- **Cobertura y exclusión de Bicing**: embebe el registro estático verificado de 25 sistemas
  públicos españoles del catálogo MobilityData GBFS (`ambici`, `bibo`, `biciarteixo`, `bicicoruna`,
  `bicilog`, `bicimad`, `bicimislata`, `bicinrivas`, `bicipalma`, `biki`, `bilbaobizi`, `bizi`,
  `bizkaibizi`, `bizkaibizi4`, `dbizi`, `ganxeta`, `lovesharing`, `moxsi`, `mugibike`,
  `nextbike-leon`, `roquebike`, `sevici`, `torrentbici`, `tuebici`, `valenbisi`). **Bicing
  (Barcelona) queda excluido intencionadamente** para evitar solape con la issue #267 de
  `reforma-digital`; sí se incluye AMBici (área metropolitana de Barcelona). Quedan fuera flotas
  privadas de patinetes, motos o coches compartidos.
- **Normalización GBFS v2.3 y v3.0 sin datos inventados**: soporta `data.<lang>.feeds[]` y
  `data.feeds[]`, nombres simples o arrays multilingües, `num_bikes_available` y
  `num_vehicles_available`, booleanos `0`/`1` o nativos y marcas temporales Unix o RFC 3339. Si un
  campo falta o llega `null` se omite del JSON (nunca se fabrica `0` ni `false`), y las estaciones
  excluidas en filtros o con coordenadas inválidas `(0, 0)` se indican en `warnings`.
- **Seguridad SSRF, proxies y pruebas locales**: cada URL de feed de `gbfs.json` y cada redirección
  deben mantenerse en el mismo origen `https` verificado (esquema, host y puerto). Respeta
  `HTTP_PROXY`/`HTTPS_PROXY` en producción. `BICIS_BASE_URL` solo admite hosts loopback
  (`localhost`, `127.0.0.1`, `[::1]`) sin credenciales, query ni fragmento; vacío falla en cerrado
  (código `2`) y desactiva proxies exigiendo conexión exclusiva a loopback.
- **Resiliencia y fuente**: tope de 16 MiB descomprimidos, rechazo de UTF-8 inválido, claves JSON
  duplicadas y sustitutos UTF-16 desemparejados, parada sin reintentos ante `403`/`429` y un único
  reintento ante `503`/red con `Retry-After` acotado (<= 5 s). En `nearby` multisistema, los fallos
  parciales se reportan en `warnings` y solo falla si caen todos los candidatos. Los datos proceden
  de los feeds GBFS públicos de cada operador (PBSC, Nextbike, Cyclocity, Fifteen y Ganxeta).

## Solapes

No existe otro cliente multisistema de bicicleta pública española en `packages/` ni en `clis/`;
Bicing Barcelona se excluye de forma expresa por la issue #267.

## Al mover `upstream/`

`upstream/` apunta al último commit revisado de `bicis-cli`. Al revisar un bump, comprueba que
`listTools()` y `handleToolCall()` en `internal/mcp/server.go`, junto con las consultas `GET` y el
guardia de origen en `internal/bicis/client.go`, mantienen solo lectura y `go.mod` sigue vacío.
