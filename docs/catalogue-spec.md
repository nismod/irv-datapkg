# irv-datapkg catalogue specification

Status: draft for WP1. Implements ADRs 0002, 0003 and 0004. The machine-readable
part is [`src/irv_datapkg/catalog/irv-catalogue-schema.json`](../src/irv_datapkg/catalog/irv-catalogue-schema.json)
(JSON Schema 2020-12, one `$defs` entry per document kind: `collection`, `item`,
`release`, `lock`). `irv-datapkg validate` checks the schema plus the layout rules below.

All documents are STAC 1.0.0 JSON. irv-specific fields use the `irv:` prefix.
The terms MUST and MUST NOT are requirements; everything else is guidance.

## 1. Layout

Everything lives under one base URI `{BASE}`: a local path, `file://`, `s3://`,
`https://` or any other fsspec URL. Locations differ only in `{BASE}`.

```
{BASE}/
  catalog.json                        # STAC root: child -> collections, irv:release -> releases
  releases/YYYY.N/catalog.json        # release manifest (section 5)
  partitions/{scheme}-v{N}/cells.parquet # immutable partition cells, ADR 0005 (not yet produced)
  {dataset}/collection.json           # one collection per dataset, all versions
  {dataset}/{version}/{item}.json     # STAC item, one per file/variant
  {dataset}/{version}/{file}.tif|.parquet|.zarr
  extracts/{region}/{pkg_version}/    # T2 extracts (not yet produced)
  results/open-gira/catalog.json      # index of published open-gira runs (section 8)
  results/open-gira/{run}/            # one published open-gira run (section 8)
{BASE}-private/                       # same layout, authenticated
  catalog.json
  {dataset}/collection.json ...
```

- `{BASE}-private` is the string `{BASE}` with `-private` appended
  (`s3://bucket/irv` -> `s3://bucket/irv-private`). Clients MAY override it.
- A private dataset lives only under `{BASE}-private` and MUST NOT appear in the
  public root catalogue. Releases live only under the public `{BASE}` and refer
  to private datasets by id (section 5).
- All hrefs inside documents are relative, so a catalogue can be copied or
  mirrored without rewriting. An asset file sits beside its item JSON
  (`"href": "./name.tif"`).
- `partitions/` and `extracts/` are reserved now; their content is specified by
  later work packages. `results/` holds published analysis outputs (section 8).

## 2. Identifiers and versions

| Name | Rule | Example |
| --- | --- | --- |
| dataset id | `^[a-z][a-z0-9_]*$`, from `docs/datasets.csv` | `aqueduct_flood` |
| version | `{upstream}-r{N}`: `^[A-Za-z0-9][A-Za-z0-9._-]*-r[1-9][0-9]*$` | `v2-r1`, `R2023A-r2`, `planet-250414-r1` |
| item id | `^[a-z0-9][a-z0-9_.-]*$`, unique within a version | `inunriver_rcp4p5_gfdl_2050_rp0100` |
| release | `YYYY.N` | `2026.1` |

- `{upstream}` is the upstream version string as published. For unversioned
  sources, use the retrieval date `YYYYMMDD`.
- `-rN` is the irv-datapkg processing revision. Bump it whenever output bytes
  or metadata change for the same upstream version.
- A published `{dataset}/{version}/` directory is **immutable**. The writer
  refuses to replace a file or item with different content. Re-writing
  identical content is a no-op. Fixes go out as a new revision.
- Once a release pins a version, that version is **sealed**: no new items can
  be added to it either.
- A version whose files have moved to cold storage is listed in the
  collection's `irv:retired` (section 7). Its item JSON stays.
- `collection.json` is the only mutable per-dataset document. It gains links,
  versions and retirements as they happen. `irv:versions` lists versions oldest
  first, and the last one is "latest".

## 3. Collection (`{dataset}/collection.json`)

Required in addition to STAC Collection fields:

| Field | Meaning |
| --- | --- |
| `license` | SPDX identifier (`CC-BY-4.0`, `ODbL-1.0`), else `proprietary`/`other` with a `license` link |
| `sci:citation` | Preferred citation (STAC scientific extension). `sci:doi` if available |
| `irv:upstream_url` | Where the upstream data comes from (URL, or description such as `Zenodo 10.5281/...`) |
| `irv:upstream_version` | Upstream version as published |
| `irv:access` | `public` or `private`. MUST match the root it is under |
| `irv:processing` | Ordered list of processing steps, in plain words |
| `irv:dimensions` | Names of item properties that distinguish variants. Every item MUST have them |
| `irv:versions` | Published versions, oldest first |
| `irv:retired` | Optional. Versions whose files are in cold storage: `{version: {"date": "YYYY-MM-DD", "note": ..., "location": ...}}` (section 7) |

```json
{
  "type": "Collection", "stac_version": "1.0.0", "id": "aqueduct_flood",
  "title": "WRI Aqueduct flood hazard maps", "description": "...",
  "license": "CC-BY-4.0",
  "sci:citation": "Ward, P.J. et al. 2020. Aqueduct Floods Methodology. WRI.",
  "irv:access": "public",
  "irv:upstream_url": "s3://wri-projects/AqueductFloodTool/download/v2",
  "irv:upstream_version": "v2",
  "irv:processing": ["convert to COG (ZSTD, 512 px tiles, overviews)", "set nodata 0"],
  "irv:dimensions": ["hazard", "rcp", "epoch", "gcm", "return_period"],
  "irv:versions": ["v2-r1"],
  "extent": {"spatial": {"bbox": [[-180, -90, 180, 90]]}, "temporal": {"interval": [[null, null]]}},
  "links": [{"rel": "item", "href": "./v2-r1/inunriver_rcp4p5_gfdl_2050_rp0100.json"}]
}
```

## 4. Item (`{dataset}/{version}/{item}.json`) and assets

Item properties:

- `irv:dataset`, `irv:version`: MUST equal the collection id and the version
  directory.
- Variant dimensions are plain properties, named in `irv:dimensions`, never
  parsed from file names. Use these names where they apply: `hazard`, `rcp`
  (string, e.g. `"4.5"`), `ssp` (e.g. `"ssp245"`), `epoch` (integer year or
  `"baseline"`), `gcm`, `return_period` (integer years). Add other names as needed.
- `datetime`: the data's nominal time if it has one, else the retrieval date.
  Scenario epochs go in `epoch`, not `datetime`.
- `proj:epsg` (or `proj:wkt2`), plus `proj:shape`/`proj:transform` for rasters.
  T1 rasters keep the source grid (ADR 0001).

Each asset (role `data` for the primary file) MUST have:

| Field | Meaning |
| --- | --- |
| `file:size` | Bytes (STAC file extension) |
| `file:checksum` | sha256 as a multihash: `1220` + 64 hex digits |
| `irv:source_url` | Upstream URL of the T0 file(s) it was derived from |
| `irv:retrieved` | Retrieval date `YYYY-MM-DD` |
| `irv:commit` | irv-datapkg git commit that produced it (7-40 hex) |
| `irv:source_filename` | Optional. Upstream file name, e.g. `inunriver_rcp4p5_0000GFDL-ESM2M_2050_rp00100.tif`. `build_item` sets it to the basename of `irv:source_url` when that looks like a file; pass `source_filename=` otherwise. Consumers use it to name fetched files as the upstream did |
| `raster:bands` | Rasters only: each band has `nodata`, `data_type` and `unit` (`null` if unitless), plus `scale`/`offset` |

Vector assets carry `table:row_count`, `table:columns` and `table:primary_geometry`.

```json
{
  "type": "Feature", "stac_version": "1.0.0", "id": "inunriver_rcp4p5_gfdl_2050_rp0100",
  "collection": "aqueduct_flood", "bbox": [-180, -90, 180, 90], "geometry": {"type": "Polygon", "...": "..."},
  "properties": {
    "datetime": "2025-06-01T00:00:00Z",
    "irv:dataset": "aqueduct_flood", "irv:version": "v2-r1",
    "hazard": "river", "rcp": "4.5", "epoch": 2050, "gcm": "gfdl", "return_period": 100,
    "proj:epsg": 4326
  },
  "assets": {
    "data": {
      "href": "./inunriver_rcp4p5_gfdl_2050_rp0100.tif",
      "type": "image/tiff; application=geotiff; profile=cloud-optimized", "roles": ["data"],
      "file:size": 123456789, "file:checksum": "1220ab12...",
      "irv:source_url": "http://wri-projects.s3.amazonaws.com/AqueductFloodTool/download/v2/inunriver_rcp4p5_0000GFDL-ESM2M_2050_rp00100.tif",
      "irv:source_filename": "inunriver_rcp4p5_0000GFDL-ESM2M_2050_rp00100.tif",
      "irv:retrieved": "2025-06-01", "irv:commit": "879cd80",
      "raster:bands": [{"data_type": "float32", "nodata": -9999, "unit": "m", "scale": 1.0, "offset": 0.0}]
    }
  }
}
```

## 5. Release manifest (`releases/YYYY.N/catalog.json`)

A release is a STAC Catalog that **pins one version of each dataset by
reference**. Making a release writes only this one file. No data or item is
copied, so a release can add or bump one dataset and leave the rest untouched.
Releases are immutable. They are made every six months, or more often when needed.

```json
{
  "type": "Catalog", "stac_version": "1.0.0", "id": "irv-datapkg-2026.1",
  "description": "irv-datapkg release 2026.1",
  "irv:release": "2026.1", "irv:created": "2026-06-30T12:00:00Z",
  "irv:datasets": {
    "aqueduct_flood": {"version": "v2-r1", "access": "public"},
    "iris": {"version": "early-r1", "access": "private"}
  },
  "links": [
    {"rel": "root", "href": "../../catalog.json"},
    {"rel": "child", "href": "../../aqueduct_flood/collection.json", "title": "aqueduct_flood v2-r1"}
  ]
}
```

- `irv:datasets` is authoritative. `child` links are there for STAC browsers and
  exist only for public datasets.
- Every pinned version MUST be in that collection's `irv:versions`. A new
  release MUST NOT pin a retired version (old releases that pin it stay valid).
- The root catalogue links each release with `rel: "irv:release"`.
- `irv-datapkg release BASE 2026.2 --from 2026.1 --pin aqueduct_flood=v2-r2`
  starts from the previous release's pins. Without `--from`, every dataset is
  pinned to its latest version.

## 6. Consumer lock file (`datapkg.lock.yaml`)

Consumers (open-gira, infra-risk-vis) commit a lock file and never follow
"latest". The lock file records the release and, for each dataset used, the
pinned version and every locked asset's location and checksum. The client
refuses an item whose checksum differs from the lock file.

```yaml
lock_version: 1
base: s3://example-bucket/irv-datapkg       # as given: URL, absolute path, or relative path
private_base: s3://example-bucket/irv-datapkg-private   # only if not {base}-private
release: '2026.1'
datasets:
  aqueduct_flood:
    version: v2-r1
    access: public
    items:
      inunriver_rcp4p5_gfdl_2050_rp0100:
        data:
          href: aqueduct_flood/v2-r1/inunriver_rcp4p5_gfdl_2050_rp0100.tif   # relative to base (or private_base)
          sha256: ab12...
          size: 123456789
          source_filename: inunriver_rcp4p5_0000GFDL-ESM2M_2050_rp00100.tif   # optional
    properties:              # optional: each item's irv:dimensions values (null if absent)
      inunriver_rcp4p5_gfdl_2050_rp0100: {hazard: river, rcp: '4.5', gcm: gfdl, epoch: 2050, return_period: 100}
```

- `base` and `private_base` are recorded as given. A relative local path is
  relative to the lock file's directory; `file://` URLs are kept. When
  `private_base` is absent it is `{base}-private`.
- Asset `href`s are relative to the base, so a lock works unchanged against a
  mirror: `Catalog.from_lock(path, base=MIRROR)` (private base then
  `MIRROR-private` unless `private_base=` is given), or `--lock ... --base MIRROR`.
- A lock MAY list only some items of a dataset (`write_lock(select=...)`,
  `irv-datapkg lock --item DATASET/ID` or `-p DATASET:KEY=VALUE`). A catalogue
  opened from a lock lists only the locked items.
- A locked asset can be fetched from its entry alone, with no STAC reads
  (`Catalog.fetch_locked`, `irv-datapkg fetch --lock`); `properties` lets
  the client select items by dimension without reading item JSON.
- Older lock files (absolute `base`, always a `private_base`, no
  `properties`/`source_filename`) remain valid.

Create it with `irv-datapkg lock --base {BASE} --release 2026.1 aqueduct_flood ...`,
check it with `irv-datapkg lock ... --check` (or `Catalog.lock_matches`), and
read it with `Catalog.from_lock("datapkg.lock.yaml")` or `--lock` on any CLI command.

## 7. Retired versions

A version's files may move to cold storage (docs/storage.md section 6). The
collection then records it:

```json
"irv:retired": {
  "v1-r1": {"date": "2027-07-01", "note": "On Oxford tape; ask irv-datapkg maintainers to restore", "location": "tape LTO-0042"}
}
```

- Every key MUST be in `irv:versions`. `date` is required; `note` and
  `location` are free text.
- The version's item JSON and its `irv:versions` entry stay, so citations and
  old release manifests still resolve to metadata. Its asset files MAY be
  missing; `validate` does not report them.
- Clients MUST refuse to fetch (or hand out GDAL paths for) a retired version
  with an error that gives the date and note, and lock files MUST NOT be
  written for it. `CatalogWriter` refuses to add items to it or pin it in a
  new release.
- Mark with `CatalogWriter.retire(dataset, version, note)` or
  `irv-datapkg retire BASE --mark DATASET=VERSION --note ...`. After a
  restore, `CatalogWriter.unretire` removes the entry.

## 8. Published analysis results (`results/open-gira/{run}/`)

Analysis outputs that other tools display (infra-risk-vis) are published by the
producing workflow, not by irv-datapkg, under `{BASE}/results/{producer}/`. The
only producer so far is open-gira. This replaces copying files by hand from the
open-gira results directory.

```
{BASE}/results/open-gira/
  catalog.json                        # index: one child link per run (mutable)
  {run}/catalog.json                  # run root (immutable once published)
  {run}/inputs/datapkg.lock.yaml      # the irv-datapkg lock the run used, if any
  {run}/inputs/config.yaml            # the workflow config the run used
  {run}/{layer}/collection.json       # one collection per output layer
  {run}/{layer}/{run}/{item}.json     # one item per file
  {run}/{layer}/{run}/{item}.parquet
```

**A run root is an ordinary catalogue root** (sections 1-4) with `{BASE}` =
`{BASE}/results/open-gira/{run}`: a layer is a collection, and its only version
is the run id. So `Catalog.open(run_root)`, `CatalogWriter`, `validate_catalog`
and `publish` work on it unchanged; the version directory repeats the run id so
that layout rule stays the same.

### Run id

`^[a-z0-9][a-z0-9.-]*-r[1-9][0-9]*$`, and it is the version of every layer
in the run. Use `{YYYYMMDD}-{commit7}-r{N}` (date the outputs were made, the
producer's short git commit) by default, e.g. `20261124-fc04e93-r1`, or a named
run, e.g. `global-2022-r1`. Bump `-rN` when re-publishing outputs of the same
date and commit that differ (e.g. after a config change).

### Run root (`{run}/catalog.json`)

A STAC Catalog with, in addition to `type`, `stac_version`, `id`, `links`
(`child` per layer):

| Field | Meaning |
| --- | --- |
| `irv:producer` | `open-gira` (the `results/` subdirectory) |
| `irv:run` | The run id; MUST equal the directory name and every layer's only version |
| `irv:commit` | Producer git commit (7-40 hex) that made the outputs |
| `irv:dirty` | `true` if the producer's working tree had uncommitted changes. Publishing tools SHOULD refuse a dirty run unless told otherwise |
| `irv:config_hash` | sha256 (64 hex) of the workflow config as canonical JSON (sorted keys, no whitespace) |
| `irv:input_lock` | `{"href": "./inputs/datapkg.lock.yaml", "sha256": ..., "release": ..., "base": ...}`: the irv-datapkg lock the run read its inputs through, or `null` if it used none |
| `irv:created` | When the run catalogue was written, `YYYY-MM-DDTHH:MM:SSZ` |

`id` is `{producer}-{run}`. The files under `inputs/` are copied as they were
used; `inputs/config.yaml` is what `irv:config_hash` was computed from.

### Layers (collections)

Layer ids follow the dataset id rule. Collection fields are as in section 3,
with `irv:upstream_url` = the producer's repository URL, `irv:upstream_version`
= `irv:commit`, `irv:versions` = `[run]`, `license`/`sci:citation` covering the
inputs the layer derives from (e.g. GADM terms for boundaries), and
`irv:access` = `public` or `private` (see "Private layers" below).

Layer ids that consumers rely on (open-gira, infra-risk-vis):

| Layer | Content | `irv:dimensions` |
| --- | --- | --- |
| `road_edges_damages` | Road edges with direct damages per return period and EAD/EAEL, one hazard per item | `osm_extract`, `hazard`, `slice` |
| `rail_edges_damages` | The same for rail | `osm_extract`, `hazard`, `slice` |
| `rail_edges` | Rail network edges | `osm_extract` |
| `rail_nodes` | Rail network nodes, including stations | `osm_extract` |
| `nbs_opportunities` | Nature-based solution opportunity areas joined with avoided EAD | `osm_extract`, `nbs` |
| `admin_boundaries` | Simplified admin boundaries | `admin_level` |
| `hydrobasins_gadm` | HydroBASINS with GADM codes | `level` |

- `osm_extract` is the open-gira OSM dataset (e.g. `planet-latest`); `hazard`
  the open-gira hazard dataset key (e.g. `aqueduct-river`); `slice` the slice
  number, or `null` for a file covering every slice.
- Use `hazard`, `rcp`, `epoch` (section 4) as item properties when a file holds
  one scenario. Files that hold many scenarios as columns keep the producer's
  column names (open-gira: `hazard-{hazard file}_{statistic}_{EAD|EAEL|rp}`);
  their scenario dimensions are not item properties.

### Items and assets

As section 4, plus:

- `irv:source_path` (item property): the output's path relative to the
  producer's results directory, e.g.
  `direct_damages/planet-latest_filter-road/hazard-aqueduct-river/EAD_and_cost_per_RP/slice-5.geoparquet`.
- Asset `irv:source_url` is `open-gira://results/{irv:source_path}`,
  `irv:source_filename` its basename, `irv:retrieved` the run date and
  `irv:commit` the producer commit (not an irv-datapkg commit).
- Vector assets are **GeoParquet 1.1** in EPSG:4326 with a `bbox` covering
  column (`geo` metadata `covering.bbox`), so readers can filter by bbox
  without reading geometry. Rasters are COGs as in section 4.

### Immutability and publishing

- A published run is **immutable as a whole**, including its root catalogue
  and collections. Re-publishing identical content is a no-op; anything else is
  refused: publish a new run id instead.
- `results/open-gira/catalog.json` is the only mutable document. It is a STAC
  Catalog with a `child` link per run (`./{run}/catalog.json`, title = run id),
  in the order published. It is not linked from `{BASE}/catalog.json` and no
  release pins results.
- Publish the run root with `irv_datapkg.publish.publish(local_run,
  "{BASE}/results/open-gira/{run}", include_private=False)` (data, items,
  collections, then the run root), and only then add the run to the index.

### Private layers (proposed)

Status: proposed (ADR 0010). Not implemented yet.

Some layers derive from inputs that may not be redistributed: GADM boundaries
(ADR 0009), IRIS, CHAZ or Emanuel tracks, unreleased NbS suitability layers.
Such a layer is **private**. A run can then be all public, mixed, or all
private. Private layers follow the same rule as private datasets (section 1):
they live only under `{BASE}-private`, in the same layout.

```
{BASE}/results/open-gira/
  catalog.json                        # public index: runs with a public part
  {run}/catalog.json                  # public run root: public layers only
  {run}/inputs/config.yaml            # possibly redacted (see below)
  {run}/inputs/datapkg.lock.yaml
  {run}/{public layer}/...
{BASE}-private/results/open-gira/
  catalog.json                        # private index: runs with a private part
  {run}/catalog.json                  # private run root: private layers only
  {run}/inputs/config.yaml            # always the full config
  {run}/inputs/datapkg.lock.yaml
  {run}/{private layer}/...
```

The private run root of `{BASE}/results/open-gira/{run}` is
`{BASE}-private/results/open-gira/{run}`, not `{run}-private`: appending
`-private` to the run root would put private files inside the public prefix.
Clients MUST derive the private run root from `{BASE}` and the run id (or take
it explicitly), never by appending `-private` to the run root.

#### Deciding a layer's access

- Each layer collection MUST list the catalogue datasets it derives from in
  `irv:derived_from`: ids from the run's input lock, e.g.
  `["boundaries_gadm"]` or `["openstreetmap", "aqueduct_flood"]`.
  Producer outputs that read no catalogue dataset list `[]`.
- A layer is private if any dataset in `irv:derived_from` is private in the
  input lock, or if the producer config marks it private.
- The producer MUST refuse to publish a layer as public when an input it
  derives from is private, unless the config sets
  `access_override: {reason: ...}` for that layer. The reason is recorded in
  the collection as `irv:access_override` (e.g. a licence permission received).
- A layer's `license` reflects its most restrictive input. Use `other` with a
  `license` link to the governing terms when there is no SPDX id.

With today's inputs this makes `admin_boundaries` and `hydrobasins_gadm`
private (GADM), `nbs_opportunities` private until NbS suitability is released,
and any damages layer computed from IRIS, CHAZ or Emanuel tracks private.

#### Run roots

- Each part of the run has its own root `catalog.json`. Both carry the same
  `irv:producer`, `irv:run`, `irv:commit`, `irv:dirty`, `irv:config_hash`,
  `irv:input_lock` and `irv:created`.
- Both roots carry `irv:layers`: a map of **every** layer id in the run to its
  access, e.g. `{"rail_edges": "public", "admin_boundaries": "private"}`. A
  consumer of the public part can then see that a private layer exists without
  being able to read it. Layer ids MUST NOT carry sensitive information.
- `child` links in a root point only at that root's own layers.
- An all-private run has no public root and is not listed in the public index.
- `id` is `{producer}-{run}` in both roots.

#### Inputs

- `irv:config_hash` is computed from the full config, as before.
- The private root, when present, always holds the full `inputs/config.yaml`.
- The public root holds `inputs/config.yaml` with the keys listed in the
  producer setting `redact_config_keys` replaced by the string `"<redacted>"`
  (default: none). It then sets `irv:config_redacted: true`, and its hash no
  longer matches `irv:config_hash`; the private copy does.
- `inputs/datapkg.lock.yaml` is copied to every part of the run. It names
  private datasets by id and records the irv-datapkg bases, not credentials.

#### Indexes

- The public index lists runs that have a public root; the private index lists
  runs that have a private root. A mixed run is in both.
- Both are mutable and are updated only after that part of the run is
  published.

#### Immutability and publishing

- Both parts of a run are immutable, as before. A layer's access cannot change
  within a run: to make a private layer public (for example after a licence
  permission), publish a new run revision (`-r{N+1}`).
- Publish the private part first, then the public part, then the private
  index, then the public index. This uses the existing private/public ordering
  of `irv_datapkg.publish.publish`, with `local_private`/`remote_private` set
  to the private run roots.
- Locally, the producer writes the public part under `{catalogue_dir}/{run}/`
  and the private part under `{catalogue_private_dir}/{run}/`, a separate
  setting that MUST NOT be inside `catalogue_dir`.

#### Consuming and locking

- Open both parts with `Catalog.open_run(base, producer, run)` (proposed
  client helper), which sets `base={BASE}/results/{producer}/{run}` and
  `private_base={BASE}-private/results/{producer}/{run}`. Without credentials
  for the private prefix, private layers are listed in `irv:layers` but
  fetching them raises an access error naming the layer.
- A results lock records both roots: `base` = the public run root and
  `private_base` = the private run root. `write_lock` already writes
  `private_base` whenever it is not `{base}-private`, which is always the case
  here.
- Consumers that serve data to the public (e.g. infra-risk-vis vector tiles)
  MUST NOT serve private layers, or anything derived from them, unless the
  layer's licence allows it. Serving GADM-derived boundaries as public map
  tiles needs either GADM's permission or a switch to geoBoundaries.

#### Validation

`validate` on a run checks, in addition to the rules above:

- every collection's `irv:access` matches the root it sits under, and every
  layer in `irv:layers` is under the matching root;
- the two roots agree on every shared field;
- no public layer derives from a private dataset in the input lock without
  `irv:access_override`;
- the public index lists no run without a public root.

#### Implementation (next steps)

1. irv-datapkg: schema (`irv:layers`, `irv:derived_from`,
   `irv:access_override`, `irv:config_redacted`), `Catalog.open_run`, the
   validation rules above, and lock support for a results run with a private
   root. Tests with a synthetic mixed run.
2. open-gira (`src/open_gira/results.py`, `workflow/publish/results.smk`):
   per-layer `derived_from` in `DEFAULT_LAYERS`, access decided from the
   input lock, `access_override` and `redact_config_keys` settings, writing
   both parts, and publishing them in order. Mark `admin_boundaries`,
   `hydrobasins_gadm` and `nbs_opportunities` with their inputs.
3. infra-risk-vis (`etl/scripts/og_results.py`): open runs with
   `Catalog.open_run`, take private-prefix credentials from `.etl.env`, and
   refuse to build public tiles from a private layer unless the pipeline
   config explicitly allows it, naming the licence.

### Consuming a run

Open the run root: `Catalog.open("{BASE}/results/open-gira/{run}")`. Every
layer's latest (only) version is the run. To pin checksums, a consumer MAY
write a lock file (section 6) with `run: {run}` instead of `release`, and
`base` = the run root; `Catalog.from_lock` reads it unchanged.

```yaml
lock_version: 1
base: s3://example-bucket/irv-datapkg/results/open-gira/20261124-fc04e93-r1
run: 20261124-fc04e93-r1
datasets:
  rail_edges:
    version: 20261124-fc04e93-r1
    access: public
    items:
      planet-latest:
        data: {href: rail_edges/20261124-fc04e93-r1/planet-latest.parquet, sha256: ..., size: ...}
```

`validate` checks a run root against the `results_run` schema (`irv:run`
matches the directory, every layer's `irv:versions` is `[run]`) when its
`catalog.json` has `irv:run`.
