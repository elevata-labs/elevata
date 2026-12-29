# Changelog

All notable changes to this project will be documented in this file.  
This project adheres to [Semantic Versioning](https://semver.org/) and [Keep a Changelog](https://keepachangelog.com/).

---

📈 For the full roadmap, see [Project Readme](https://github.com/elevata-labs/elevata/blob/main/README.md)

🧾 Licensed under the **AGPL-v3** — open, governed, and community-driven.  
💡 *elevata keeps evolving — one small, meaningful release at a time.*

---

## [4.2.0] - 2026-12-29

**High-Performance Consumption.**

**Full Identity. Lean Models. Native Performance.**

This release separates the canonical warehouse identity from its qualified analytical representation. Optional, persistently assigned BIGINT Consumer Keys replace eligible 64-character hash representations in analytical models, and selective native model import avoids unused Serving fields.

In an isolated SQL Server / Power BI Desktop benchmark with one million Dimension rows and ten million Fact rows, the integer-key model produced a 47.3% smaller PBIX file and a 24.5% shorter average refresh than the hash-key model. The canonical warehouse identity, business logic and semantic Relationships remain authoritative.

### ✨ Added

#### Consumer Key lifecycle

- Global, portable **Use Consumer Keys** configuration, disabled by default; demand is derived from eligible Relationships of active Semantic Models. Generated SHA-256 identities remain canonical. Native integer and Calendar DATE keys remain unchanged.  
- Durable, owner-bound mapping UUIDs shared by all eligible Relationships consuming the same Bizcore identity, with portable registration and Environment Promotion safeguards.  
- Dedicated target-local `keymap` namespace with append-only hash-to-BIGINT mapping tables; reviewed physical allocation verifies target identity, native table contracts, comparison semantics and content evidence. Previously assigned values are never automatically reassigned or recycled.  
- Native, verified Consumer Key lifecycle on **DuckDB and SQL Server**: explicit first initialization, subsequent allocation, automatic refresh of initialized mappings after successful Bizcore loads, and preservation of applied generated fields in ordinary Serving loads.  
- Global Consumer Key Provisioning review accessible from Architecture Control and Semantic Catalog: demand, physical preflight, generated field mappings, relationship coverage, additive Serving publication and explicit retirement. Operations revalidate reviewed fingerprints and record Architecture Execution Records.  
- Transactional native publication and retirement of affected managed views, protecting original fields, row multiplicities, mapping identities and applied bindings. Retirement removes only explicitly reviewed, no-longer-demanded fields; mapping values are retained for republication.  
- Target-scoped durable allocation and publication evidence, pending-operation safeguards and fail-closed behavior on missing, inconsistent or uncertain evidence. Metadata promotion does not transport allocated integer values or warehouse objects.  
- Unified `elevata_consumer_key` management command for read-only demand, physical and Serving previews, registration and reviewed allocation.

#### Native semantic consumption

- Verified automatic Consumer Key substitution in TMDL exports for SQL Server and DuckDB. Semantic field names and Relationship definitions remain stable while eligible physical source columns are replaced by the corresponding BIGINT fields.  
- DuckDB Power BI Import binding (Preview) using an explicit client-configured ODBC DSN and a read-only native query. Import and refresh have been verified in development.  
- Compatibility review distinguishes semantic validity, selected-target publication and coverage, endpoint configuration and data readiness. SQL Server endpoint overrides remain available; a differing or unverifiable client endpoint produces an explicit warning. Eligible requested substitution on an unsupported or unprovisioned target is blocked rather than silently reverting to hashes.

### 🔄 Improved

- **Selective TMDL field projection** across all supported native bindings, independently of Consumer Keys. Dimensions import explicitly declared attributes, labels, member keys and hierarchy fields; Facts import only Metric inputs and Relationship source keys (or confirmed Grain fields when required as a row carrier). Technical fields are hidden unless explicitly exposed where supported. Unused Serving fields are neither imported nor subjected to TMDL datatype checks. The canonical read-only metadata API retains the complete Serving field inventory.  
- Set-oriented native SQL Server mapping and candidate coverage checks, exact binary hash comparisons and signed row-multiset checks for managed view transitions. Candidate inspection provides optional phase timings without changing its deterministic JSON fingerprint.  
- Consumer Key controls provide explicit target context, review state, action feedback and execution-record navigation.  
- Evergreen documentation distinguishes native support, verified Power BI import and Preview bindings.

### 📈 Measured performance

Selected development measurements from December 24, 2026. A synthetic SQL Server star with 1,000,000 Dimension rows and 10,000,000 Fact rows was imported into two independent Power BI Desktop models with equivalent attributes, Metrics and Relationship definitions. The comparison isolates SHA-256 text keys versus BIGINT Consumer Keys obtained through a virtual lookup; both models import the same field scope.

| Measured operation | SHA-256 text | BIGINT | Reduction |
| --- | ---: | ---: | ---: |
| Saved PBIX file size (decimal MB) | 106.83 MB | 56.25 MB | 47.3% |
| Initial import | 40.00 s | 35.34 s | 11.7% |
| Average of three refreshes | 49.64 s | 37.46 s | 24.5% |

The isolated native allocation of 1,000,000 mapping values took 5.22 s. Representative DAX control-query results matched in the two models.

These measurements describe an isolated prototype benchmark, not a general production speed guarantee or the duration of the complete verified production lifecycle. PBIX size is saved file size, not measured VertiPaq memory. DAX query performance was not benchmarked. Selective field projection provides an additional model-dependent opportunity to reduce imported data; its incremental size or time effect was not separately measured here.

### 🧪 Validation and platform coverage

| Target | TMDL Import | Consumer Key lifecycle |
| --- | --- | --- |
| SQL Server | Native import and refresh verified | Native lifecycle and TMDL substitution verified |
| DuckDB | ODBC/DSN Preview; import and refresh verified | Native lifecycle and TMDL substitution verified |
| Databricks SQL | Native import and refresh verified, including selective field projection | Not supported |
| Fabric Warehouse | Preview; automated rendering tests, native import and refresh not verified | Not supported |
| Other targets | Not supported | Not supported |

- Representative DuckDB and SQL Server end-to-end workflows exercised allocation, repeated verification, publication, ordinary loads, Power BI Import/refresh and controlled retirement. SQL Server additionally verified automatic allocation of a newly arriving source identity and successful refresh of an existing report after republication.  
- The optimized Databricks export was practically verified with original hash keys and only the declared/required model fields.  
- The complete regression suites passed throughout feature integration. Runtime coverage and analytical results remain target- and model-specific; the feature does not imply a universal query-performance guarantee.

**Next planned platforms:** Databricks SQL and Fabric Warehouse for native Consumer Key support. Fabric native Import verification is also planned.

### ⬆️ Upgrade from 4.1.0

1. Finish active loads and scheduler finalizations; back up the metadata database, runtime configuration, applied Architecture States and relevant warehouse data. Preserve any existing mapping tables and target-bound Consumer Key evidence together.  
2. Upgrade the authoring and promotion target runtimes consistently. Run `python core/manage.py check`, `python core/manage.py makemigrations --check --dry-run` and `python core/manage.py migrate --plan`. One new metadata migration creates the singleton Semantic Layer configuration (disabled by default) and Consumer Key Mapping definitions. Apply it with `python core/manage.py migrate`.  
3. No blanket warehouse rebuild is required. Existing hash identities, metrics and declared relationships remain unchanged. Enable Consumer Keys only if wanted; review and provision them on a supported target before exporting models that request substitution. Selective TMDL projection applies even with Consumer Keys disabled.  
4. Existing Power BI reports are not modified by the upgrade. Export a fresh model to use the new projection or opt into integer substitution. Do not retire published fields while any existing consumer depends on them.

See [Semantic Layer & Catalog](docs/semantic_layer.md) for the complete lifecycle, adapter support, backup and recovery boundaries.

---

## [4.1.0] - 2026-12-21

**Native Performance. Driven by Architecture.**

This release extends native execution to the movement of data itself and introduces controlled, on-demand full processing and identity reconstruction. Physical execution is optimized for each platform while the canonical metadata, lineage, identity and approval contracts remain authoritative.

### ✨ Added

#### Native RAW ingestion

- A shared, typed native batch contract for relational and file/API RAW ingestion, with ordered target columns, bounded input batches and dialect-owned transport selection.  
- DuckDB: typed Apache Arrow tables, temporary relation registration and set-based INSERT SELECT, with transactional writes per qualified batch.  
- PostgreSQL: native psycopg2 COPY with bounded CSV serialization, explicit NULL handling and type-aware value representation.  
- SQL Server: qualified Microsoft ODBC parameter arrays; exact DECIMAL values are transported as bounded Unicode parameters so the database retains ownership of conversion, rounding and overflow.  
- BigQuery: adaptive selection between streaming inserts and typed Parquet load jobs for relational RAW ingestion, with bounded lookahead, explicit physical schemas, local file rotation, distinct job identities and verified output row counts.  
- Databricks: bounded, natively bound JSON with explicit physical casts, and adaptive typed Parquet ingestion through uniquely owned Unity Catalog managed volumes and COPY INTO. Native DB-API binding remains available for unqualified physical contracts.  
- Transport qualification before inserting landing data; unsupported formats or capabilities use the established or qualified alternative only where safe. Failed or uncertain writes are not replayed through another transport. Native batch commits do not imply whole-landing atomicity.  

#### Controlled Initial Load and Identity Rebuild

- On-demand **Initial Load** in Architecture Control for eligible incremental source and Bizcore datasets within the selected execution scope. Choose full processing once without modifying the configured incremental policies; subsequent runs return to normal processing.  
- Full extraction for qualified selected sources while retaining static source filters; full reconstruction of affected incremental targets, with source and retained-input coverage checks, dependency-aware planning and Target-only Execution support.  
- **Preserve History** by default. Optional, individually reviewed and explicitly confirmed destructive history resets, executed after successful reconstruction of the corresponding current data. Existing historization semantics remain unchanged.  
- **Review identity changes** for incompatible recorded identity contracts, including affected roots, downstream consumers and history impact. Supported Identity Rebuilds execute only the affected scope, required prerequisites and mandatory history companions, not unrelated datasets.  
- Explicit separation between rebuilding data and administratively reconciling an independently migrated and verified installation. No automatic reconstruction of incompatible historical identities, implicit history reset or general approval bypass.  
- Revalidation of reviewed rebuild requests before execution, scope-bound execution evidence and confirmed history actions in Architecture Execution Records. Unrelated applied and semantic contracts remain protected and pending changes remain reviewable.  

### 🔄 Improved

- Dialect-specific Calendar INSERT batching on BigQuery and Databricks: up to 1,000 generated rows per statement, with additional splitting against a conservative rendered SQL byte budget. Calendar range, validation and retention semantics are unchanged.  
- Architecture Control performance: batched metadata retrieval for state snapshots, reuse of current state within the operation, and phase timings and query counts without logging SQL text or parameter values.  
- Lazy creation of applied-state directories and isolated temporary runtime artifact paths for regression tests, keeping test states, approvals, execution records and scheduler plans separate from real runtime evidence.  
- Modernized Python backend dependencies. BigQuery uses the maintained `sqlalchemy-bigquery` dialect for SQLAlchemy-based access and retains its separate native client. Databricks uses the official `databricks-sqlalchemy` dialect and SQL connector 4.x with native parameter binding.  
- Updated Airflow example to Airflow 3.4.1 and Python 3.14, with separate Airflow and elevata Python environments, refreshed OS CA certificates, explicit pip/certifi constraints for the eMudhra/emSign CA incident and dependency checks during build and startup.  
- Updated installation guidance, third-party notices and architecture documentation for native transport, controlled rebuilding and operational safety boundaries. The base requirements explicitly include `openpyxl` for Excel ingestion.  

### 🐛 Fixed

- Canonical query-derived result-type inference for WINDOW functions and shared aggregate semantics, including navigation functions, integer COUNT, widened SUM and fractional AVG; aligned physical SQL rendering with the declared inferred contracts.  
- BigQuery initial managed-target discovery distinguishes verified missing relations from inaccessible or otherwise unverified relations. Streaming insert handling qualifies the target project and accounts for initial table visibility without treating unrelated failures as evidence of absence.  
- BigQuery table creation and recreation preserve required-column nullability, including external RAW technical columns; external landing verification is not weakened to accept an incompatible schema.  
- BigQuery transactional Bizcore merge keeps the populated temporary snapshot until COMMIT. Post-commit cleanup is best effort and its diagnostic is separate from transaction success or failure.  
- Databricks native parameter execution avoids oversized combined parameter lists; generic/non-qualified statements retain individual native binding. Legacy connection secrets and catalog-path URLs are normalized for the maintained dialect.  
- PostgreSQL default SQLAlchemy driver selection is explicit for psycopg2; intentionally configured alternative driver URLs remain unchanged.  

### 📈 Measured performance

Selected development measurements from December 19–21, 2026. Each row describes its own workload and timing boundary; these are not cross-platform rankings or general speed guarantees.

| Platform | Measured workload | Before | After | Speedup |
|---|---|---:|---:|---:|
| DuckDB | Relational RAW ingestion, six sources / 90,371 rows | 313.484 s | 4.328 s | 72.4× |
| DuckDB | All-datasets follow-up load, 60 datasets | 330.396 s | 22.452 s | 14.7× |
| DuckDB | Initial architecture deployment, 60 datasets | 360.081 s | 39.976 s | 9.0× |
| PostgreSQL | Isolated COPY validation, 20,000 rows into ordinary logged tables | 6.943 s | 0.248 s | 28.0× |
| SQL Server | Relational RAW ingestion, six sources / 90,362 rows | 48.212 s | 7.676 s | 6.3× |
| BigQuery | Generated Calendar initialization, three Calendar tables / 7,305 rows | 326.939 s | 38.511 s | 8.5× |
| Databricks | Generated Calendar initialization, three Calendar tables / 7,305 rows | 131.735 s | 23.629 s | 5.6× |

Calendar measurements sum per-dataset execution durations, not total pipeline wall time. SQL Server relational timing excludes a separately observed HTTP-file retrieval delay; the complete run did not show the same improvement. See the release notes for additional isolated transport measurements and their boundaries.

### 🧪 Validation

- Full regression suites passed throughout integration of the runtime, dependency and orchestration changes.  
- Representative native transport probes exercised type/value preservation, qualified fallback, rejected writes and recovery. Actual transaction and cleanup guarantees remain platform-specific.  
- Successful controlled initial and follow-up processing on DuckDB, PostgreSQL, SQL Server, BigQuery and Databricks in the development targets; selected comparisons and timings are documented separately. External RAW data population remains external, and normal reuse/skip decisions are retained.  
- On-demand Initial Load, History Preserve/Reset, return to configured incremental processing, Target-only Bizcore full processing and the scoped Identity Rebuild were exercised on DuckDB. PostgreSQL also exercised the identity-repair workflow. This is representative workflow validation, not an exhaustive cross-platform matrix.  
- BigQuery RAW value digest matched for 29,966 rows at the same extraction cutoff, excluding run-specific technical columns; Parquet job execution and Calendar batching were verified. Databricks native transport probes and qualified managed-volume staging/cleanup passed.  
- The rebuilt Airflow example successfully executed full and Partial Load DAGs against SQL Server, including manifest checks, immutable Run Plan execution and finalization. Airflow verification was representative rather than repeated against every target.  
- Fabric Warehouse and Snowflake did not receive new native live verification in this release. Existing native consumer coverage and Fabric Preview status are unchanged. No general frozen-source, legacy-versus-native warehouse equivalence or whole-dataset transaction guarantee is implied by these tests.  

### ⬆️ Upgrade from 4.0.1

1. Finish active loads and scheduler finalizations; back up the metadata database, runtime configuration, applied Architecture States and relevant warehouse data. Review existing target contracts separately.  
2. Install the updated base and applicable backend requirements in the intended environment. Remove legacy `pybigquery` and/or `sqlalchemy-databricks` packages if installed, before installing the replacement dialects from `requirements/bigquery.txt` and `requirements/databricks.txt`. Run `python -m pip check`. See [Source Backends](docs/source_backends.md) and [Target Backends](docs/target_backends.md) for configuration and staging permissions.  
3. No new Django migration is included. Check the metadata environment with `python core/manage.py check`, `python core/manage.py makemigrations --check --dry-run` and `python core/manage.py migrate --plan`. Earlier pending migrations remain subject to the normal upgrade procedure.  
4. Review Architecture Control for any corrected derived-column contracts or incompatible physical structures. Resolve them through supported synchronization, controlled execution or explicitly verified migration and reconciliation; do not delete the baseline or reset history solely because of the version upgrade.  
5. For the Airflow example, rebuild with `docker compose build --pull --no-cache` as described in [the example documentation](https://github.com/elevata-labs/elevata/blob/main/examples/airflow/README.md), regenerate the manifest where applicable and create fresh execution plans with the intended runtime version.  

No blanket warehouse reset or full data reload is required by 4.1.0. Full reconstruction and destructive History Reset remain explicit reviewed operational decisions.

---

## [4.0.1] - 2026-12-18

**Native Metric Presentation.**

This maintenance release extends the native TMDL representation of existing Metric presentation metadata. Currency and Units can be consumed in Power BI without changing the numeric calculation or the canonical consumer contract.

### ✨ Added

- Native Currency display with digit grouping and two decimal places. An optional Unit such as EUR or CHF identifies the declared currency; no currency is inferred.  
- Literal Unit suffixes for supported numeric formats, including Integer, Decimal and Percentage. A Unit without an explicit Format uses grouped numeric display with up to 15 optional decimal places.  
- Translation of effective inherited and explicitly overridden presentation metadata into native measure format strings. Unsupported formats and Unit text that cannot be safely represented are rejected with explicit compatibility diagnostics.

### 🧪 Validation

- Full regression suite passed after implementation of Native Metric Presentation.  
- Native TMDL import and Power BI presentation verified on SQL Server for Currency with and without a Unit, numeric formats, literal suffixes including format-control characters, inherited presentation and explicit overrides, negative values, zero and BLANK. Representative derived calculations retained their numeric behavior.  
- Target bindings remain unchanged; Fabric Warehouse remains Preview.

### ⬆️ Upgrade from 4.0.0

No metadata migration, new dependency or warehouse rebuild is required by this release. Existing Metric definitions and the canonical consumer contract remain unchanged. Export the Semantic Model again and apply the updated TMDL in the consuming model to use the native presentation settings. Review existing consumer-side customizations before applying the export; reports are not automatically synchronized. Currency and Unit metadata do not perform conversion or establish dimensional compatibility.

---

## [4.0.0] - 2026-12-15

**From Source to Insight. Driven by Metadata.**

This major release extends metadata-defined data architecture through explicit Grain and Identity Contracts, a governed Semantic Catalog, portable analytical metadata and native consumer integration. It also strengthens controlled architecture evolution, physical execution safety and applied-state recovery.

### ✨ Added

#### Business semantics, grain and identity

- Structured Dataset Grain with explicit components, status and provenance; read-only Grain Analyzer with evidence-based suggestions and ambiguity diagnostics.  
- Declared Business Key and Surrogate Key roles in curated datasets, guarded upstream key adoption and deterministic generated Bizcore Surrogate Keys.  
- Explicit JOIN relationship cardinality, guided JOIN authoring, compatible JOIN extension, modification and removal, and compatible output-column evolution with downstream contract protection.  
- Bizcore full-source merge with qualified identity, uniqueness and null-key checks, guarded optional delete detection and reference-member protection. Atomic execution where supported, with explicit execution timings and backend-specific safety boundaries.

#### Semantic Layer and Catalog

- Semantic Domains, Models bound to confirmed Fact Grain, reusable Dimensions with declared keys and attributes, and explicit Relationship Roles and components.  
- Managed Calendar Definitions generating Bizcore Calendar datasets and Serving views; Gregorian, ISO Week and optional Fiscal hierarchies, plus custom business hierarchies.  
- Base and Derived Metrics, structured arithmetic expressions, presentation inheritance and overrides, evaluation contexts (Current, Remove, Roll Up), typed Time Contexts and semi-additive Aggregation Overrides.  
- Canonical validation, lifecycle and reference protection for shared semantic objects; semantic architecture fingerprints, portable release definitions and promotion validation.  
- Canonical versioned consumer metadata contract with portable Logical Keys; read-only model discovery, detail and validation API using Django sessions and read permissions. No data-query API or separate token service.

#### Native analytical consumption

- TMDL model export through Semantic Catalog review/download and `elevata_export_tmdl` CLI, with deterministic review fingerprints and dialect-owned target bindings.  
- Native Power BI Import bindings for SQL Server and Databricks SQL, verified through native import and refresh and representative analytical result comparisons against the respective targets.  
- Fabric Warehouse binding in **Preview**: automated rendering and binding tests; native import and refresh not verified. Other target platforms do not currently provide TMDL bindings.  
- Qualified relationships, role-playing Calendar tables, hierarchies, native measure expressions, time intelligence and aggregation overrides; explicit rejection of unsupported contracts and native precision/range limitations. Consumer compatibility does not certify physical data readiness. DirectQuery, Direct Lake and report synchronization are outside this scope.

#### Architecture safety and execution

- Generation review and approval for identity-affecting changes; protected propagation of Business Key roles and generated keys.  
- Extended column contracts covering type dimensions and stored surrogate expressions; absent evidence is distinct from an explicit unset value.  
- Scoped administrative reconciliation with read-only review, explicit operator attestation, physical catalog checks, fingerprints and audit records. No direct baseline write bypass.  
- Atomic applied-state persistence scoped to runtime profile and target, with conflict detection and outcome-based commits that preserve unrelated contracts. Scheduler dataset tasks record outcomes; finalization commits the successful planned scope, with recovery and idempotence safeguards.  
- External RAW landing contract verification, guarded initial provisioning and supported non-destructive in-place schema evolution. External population is not certified by physical structure checks.  
- Physical view availability checks, generated Calendar execution and improved execution impact and review presentation.

### 🔄 Changed

- Query and JOIN mutations validate effective input and output contracts, identity, Grain and downstream lineage while allowing compatible changes.  
- Bizcore delete controls follow qualified full-source merge semantics; automatic system-managed historization remains Rawcore-only.  
- SQL rendering and native execution use dialect-specific merge and schema evolution capabilities; unsupported operations fail closed instead of silently substituting unsafe behavior.  
- Metadata authoring and preview validation use mutation-scoped checks and reduced repeated work; review presentation and execution diagnostics are more focused.  
- Architecture state, scheduler snapshots and environment promotion include semantic and identity evidence where applicable. Portable release validation checks semantic references and hierarchy reordering preserves unique positions within the promotion transaction.  
- Dry runs no longer offer an option to advance the applied baseline (`ELEVATA_PERSIST_ARCH_STATE_ON_DRY_RUN` removed).

### 🐛 Fixed

- Corrected single-value CONCAT_WS rendering for SQL Server and Fabric Warehouse.  
- Corrected generated key-role propagation and removal, output-contract synchronization, compatible JOIN removal/modification, and window-column/input validation.  
- Corrected Databricks TMDL binding normalization for HTTP paths and physical object names while retaining declared semantic names.  
- Preserved explicit native nullability during supported external RAW widening and protected state advancement when execution or physical evidence is incomplete.

### 🧪 Validation

- Full regression suite passed after migration consolidation.  
- Fresh SQLite metadata migration and Django system check succeeded. An authentic historical 3.3.1-schema SQLite metadata database was migrated and compared: all 50 pre-existing tables and retained values, 53 Target Datasets, 545 Target Columns and three Grain Notes were preserved as verified by the comparison. Six historical Architecture States were read successfully; all 2,465 historical columns retained unknown-contract evidence.  
- Native SQL Server and Databricks Power BI Import and refresh verified; Fabric Warehouse remains Preview. Reconciliation, identity protection, external RAW safety and scoped scheduler state commits were separately live-tested in the development environments. A complete physical upgrade against an unchanged historical warehouse was not repeated; the metadata upgrade and historical state-readability checks are distinct from that evidence.

### ⬆️ Upgrade from 3.3.1

1. Finish active loads and scheduler finalizations; pause metadata editing. Back up the metadata database, runtime configuration, applied Architecture States and relevant warehouse data and definitions.  
2. Install 4.0.0 and its documented dependencies. From the repository root run `python core/manage.py migrate` against the intended metadata environment. The single new migration is `0018_business_semantics`. Existing descriptive Grain Notes are copied without inferring Grain components, confirmed Grain or JOIN cardinality. Run `python core/manage.py check` and `python core/manage.py migrate --plan` to verify the result.  
3. Review each existing runtime profile and target separately. Historical column contracts may contain unknown properties. Do not delete the baseline, globally attest pending changes or rebuild data solely because of the version change.  
4. For already established contracts, review the reconciliation scope using `python core/manage.py elevata_state --target-system <target> --reconcile-dataset <schema.dataset>` (repeat the dataset option as needed). For a verified recorded scope use `--reconcile-all-recorded` instead. Use the intended active profile. Review the printed contracts and independently verify applied definitions, data, identities, history and dependencies; catalog structure alone is insufficient.  
5. Only when the reviewed contracts are established, repeat the same review command with `--confirm-reconciliation <fingerprint> --reason "<verified evidence>"`. Reconciliation updates only attested applied dataset contracts; it does not deploy pending metadata, change warehouse data or approve semantic changes. Resolve discrepancies through normal controlled workflows.  
6. Review Architecture Control and resume controlled operation when the relevant scope is ready. Create fresh reviews and scheduler plans as needed; do not assume artifacts from a prior version remain applicable. See [Architecture Control Plane](docs/architecture_control_plane.md) for the ongoing reconciliation and recovery procedure.

Remove the obsolete `ELEVATA_PERSIST_ARCH_STATE_ON_DRY_RUN` setting from local configuration if present. Existing deployment packages and scheduler plans should be reviewed and regenerated with the intended runtime version before use.

No new warehouse, target system or full reload is inherently required by this release. Targets at different deployment stages must be assessed individually. Keep backups until the upgrade and required verification are complete.

---

## [3.3.1] - 2026-11-01

This maintenance release aligns layer-scoped dataset controls with the implemented runtime contract. Rawcore remains the only layer with automatic system-managed `_hist` companions and merge-incremental delete handling; Bizcore and Serving no longer expose controls for capabilities that are not implemented in those layers.

---

### 🐛 Fixed

#### Layer-scoped dataset control consistency

- Changed the generic `TargetDataset.historize` default to `False`.  
- Changed the generic `TargetDataset.handle_deletes` default to `False`; generated Rawcore datasets retain `handle_deletes=True` as their layer-specific creation default.  
- Changed the Bizcore schema `default_historize` setting from `True` to `False`.  
- Normalized existing non-Rawcore datasets to `historize=False` and `handle_deletes=False` during migration.  
- Kept Rawcore historization metadata and system-managed `_hist` behavior unchanged.  
- Made `TargetDataset.historize` authoritative for existing datasets instead of combining it with the schema default at load time.  
- Kept `TargetSchema.default_historize` as a creation default used when new datasets are generated.  
- Hid `Historize` outside Rawcore and hid `Handle Deletes` where Rawcore merge-incremental loading is not available.  
- Kept `Manual Model` editable for Raw, Stage and Rawcore while hiding it from Bizcore and Serving, where automatic source-layer generation does not apply.

### 🔧 Upgrade

- **Run `python manage.py migrate` after installing elevata 3.3.1.**  

---

## [3.3.0] - 2026-10-31

This release hardens the advanced transformation semantics introduced in 3.2.0 and makes non-trivial query logic easier to build, review, and maintain.

The Query Builder now presents the effective query graph as an interactive structure canvas with position-aware Add, Move, and Remove operations. UNION authoring gains explicit reconciliation for branch mappings, and SQL Preview receives deterministic structure-aware formatting without changing canonical execution semantics.

The 3.2 compatibility window is closed: deprecated SQL-text fallback fields are removed, leaving structured platform-neutral expression and predicate contracts as the authoritative transformation model.

---

### ✨ Added

#### Interactive Query Structure

- Added a visual Query Structure canvas that follows actual query-graph relationships rather than database ID order  
- Added position-aware insertion before or after existing unary steps  
- Added explicit insertion into UNION branches and after merged UNION results  
- Added Move mode with valid destination targets derived from the active graph  
- Added safe removal for FILTER, AGGREGATE, and WINDOW steps with automatic graph reconnection  
- Added atomic graph validation and rollback when insertion, movement, or removal would invalidate downstream query contracts  

#### UNION Reconciliation

- Added read-only UNION mapping reconciliation across every branch and output column  
- Added explicit statuses for valid mappings, safe matches, stale mappings, datatype mismatches, ambiguous matches, and missing candidates  
- Added safe same-name matching that creates only missing, unique, type-compatible mappings  
- Preserved all existing explicit mappings during reconciliation and safe matching  
- Added reconciliation-aware status badges and review actions directly to the Query Structure canvas  

---

### 🔄 Improved

#### Query Builder UX

- Reorganized Query Builder authoring around a left-side transformation canvas and right-side review/control column  
- Kept SQL Preview, Review and Iterate, and Next Steps visible alongside growing query structures  
- Added stronger visual connectors and clear Starting Point / move-state presentation  
- Added direct navigation between Query Builder, UNION branches, branch mappings, reconciliation, Query Contract, and lineage views  
- Improved stale UNION mapping presentation and replacement guidance  
- Improved safe-match discoverability without introducing automatic destructive remapping  

#### Query Graph Semantics

- Centralized query-graph mutation semantics in one deterministic service  
- Kept SELECT as the stable query root while allowing FILTER, AGGREGATE, and WINDOW steps to move within valid graph positions  
- Required explicit branch context for ambiguous operations before UNION  
- Preserved merged-result semantics for steps placed after UNION  
- Validated FILTER references against available input columns so legitimate predicate-only inputs remain usable  
- Kept query graph ordering derived from relationships rather than introducing a second ordinal-position model  

#### UNION Branch Contracts

- Kept extended input availability for UNION branches owned by the same TargetDataset  
- Restricted foreign TargetDataset branches to their published query output contracts  
- Allowed branch-local FILTER, AGGREGATE, and WINDOW steps to extend reusable foreign-dataset branch outputs without modifying the source dataset  
- Kept local branch steps constrained to the foreign dataset's published output boundary while exposing their newly derived branch columns to UNION mappings  
- Applied the same branch-input rules consistently to mapping choices, reconciliation, and query-contract validation  
- Used persisted TargetColumn datatype metadata when UNION output-type metadata is empty  
- Made SQL Preview fail closed when stale or incompatible UNION mappings invalidate the effective query contract  

#### SQL Preview

- Replaced simple regex formatting with deterministic structure-aware presentation formatting  
- Added stable indentation for nested SELECTs and UNION branches  
- Aligned source tables and JOIN clauses below FROM and kept ON attached to its JOIN  
- Added predictable WHERE/HAVING boolean-condition formatting  
- Preserved function argument commas, string-literal commas, window expressions, comments, and runtime tokens  
- Applied presentation-only formatting to SELECT, MERGE, and delete-detection previews without rewriting canonical execution SQL  

#### Metadata Authoring

- Automatically proposes the next TargetColumn ordinal position in the form  
- Validates duplicate TargetColumn ordinal positions as form errors instead of surfacing database integrity failures  

---

### 🧹 Removed

- Removed deprecated `SourceDataset.static_filter`  
- Removed deprecated `SourceDataset.increment_filter`  
- Removed deprecated `TargetColumn.manual_expression`  
- Removed deprecated `TargetColumnInput.manual_expression`  
- Removed the unused QueryNode CTE type; CTEs are not a user-authored query concept  

Structured Expressions and portable source predicates are the authoritative transformation contracts after this release.

---

### 🛠️ Fixed

- Fixed UNION status badges becoming inconsistent after branch edit/cancel flows  
- Fixed UNION mapping screens exposing columns outside the effective foreign-branch output contract  
- Fixed stale UNION mappings being presented as if their old source column were still valid  
- Fixed SQL Preview rendering stale UNION references instead of rejecting an invalid query contract  
- Fixed UNION output type display when the explicit UNION output datatype is empty but the persisted TargetColumn type is known  
- Fixed Query Builder navigation so breadcrumb and Query Builder actions return to their intended destinations  
- Fixed query-step removal allowing invalid downstream contracts instead of rolling the mutation back  
- Fixed query-step movement allowing invalid aggregate/filter ordering instead of failing closed  
- Fixed external TargetDataset consumers being treated as invalid internal downstream edges when extending a reusable query head  
- Fixed UNION repair workflows being blocked by pre-existing mapping errors when a mutation introduces no additional contract errors  

---

### 🧪 Quality & Stability

- Added regression coverage for graph insertion, movement, branch placement, UNION boundaries, removal, ambiguity handling, transactional rollback, and cross-dataset branch-local transformations  
- Added regression coverage for Query Structure ordering and UNION reconciliation status  
- Added regression coverage for safe matching, stale mappings, datatype mismatch, ambiguity, branch-input visibility, and persisted UNION output types  
- Added regression coverage for TargetColumn ordinal-position validation  
- Added SQL Preview formatting coverage for nested queries, UNION, JOIN/ON, predicates, function/literal commas, windows, runtime tokens, MERGE, and delete detection  

---

### ⬆️ Upgrade Notes

- **Run `python manage.py migrate` after installing elevata 3.3.0.**  
- The release uses one consolidated metadata migration: `0016_query_semantics_hardening_legacy_cleanup.py`.  
- The deprecated 3.2 SQL-text compatibility fields are removed. Existing metadata must already use structured Expressions and portable SourceDataset filters before upgrade.  
- Query Trees do not gain a CTE node. Existing FILTER, AGGREGATE, UNION, and WINDOW semantics remain the user-authored query model.  
- Review UNION mappings after upstream branch-contract changes; reconciliation surfaces stale, incompatible, ambiguous, and safely matchable mappings without overwriting explicit decisions.  
- Regenerate or re-review SQL Preview output where formatting is used in operational review workflows; formatting changes presentation only and does not change canonical execution semantics.  

---

## [3.2.0] - 2026-10-18

This release adds **Advanced Transformation Semantics** to the elevata Architecture Runtime.

Complex Bizcore and Serving logic can be modeled through portable metadata instead of being pushed back into target-specific SQL. Portable Expressions describe calculated values and source/query predicates, while the Query Builder provides explicit FILTER, AGGREGATE, UNION, and WINDOW semantics. The resulting contracts compile through the same vendor-neutral Logical Plan and dialect system used by standard generation.

The result is more expressive transformation logic without giving up portability, deterministic contracts, lineage visibility, Architecture Control, or platform independence.

---

### ✨ Added

#### Portable Expressions and Predicates

- Added structured platform-neutral expressions for `TargetColumn` and input-specific `TargetColumnInput` calculations  
- Added portable SourceDataset static and increment filters  
- Added portable Query FILTER predicates  
- Added arithmetic, unary arithmetic, comparisons, boolean logic, `NOT`, null checks, `BETWEEN`, `IN`, searched `CASE`, controlled casts and controlled scalar functions  
- Reused CONCAT, CONCAT_WS, COALESCE and hashing semantics through the common Expression AST  
- Added canonical contract normalization and fail-closed validation for unknown, ambiguous, unsupported or vendor-specific semantics  
- Added runtime delta-cutoff binding for portable incremental source filters

#### FILTER Query Node

- Added FILTER as a first-class Query Tree operator  
- Added explicit input-node and portable-predicate contracts  
- Preserved input output contracts while allowing predicate-only columns to be pushed into inner projections  
- Kept post-aggregate filtering as an explicit outer FILTER rather than rewriting it into HAVING  
- Added Query Contract, governance, diff, validation, promotion and UI support for FILTER nodes

#### Aggregate Semantics

- Added authorable ordered `STRING_AGG` measures with delimiter and reusable ORDER BY definitions  
- Added aggregate DISTINCT contracts where supported  
- Added canonical type inference for aggregate Group Keys and measures  
- Added exact numeric SUM/AVG result semantics and input-domain casting before aggregation  
- Added `COUNT(*)` support  
- Kept STRING_AGG output as unbounded STRING

#### Window Semantics

- Added ROW_NUMBER, RANK, DENSE_RANK, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, SUM, AVG, MIN, MAX and COUNT window functions  
- Added authorable Window Function Arguments  
- Added reusable PARTITION BY and ORDER BY definitions  
- Added explicit ROWS/RANGE frame metadata with boundaries and offsets  
- Added `COUNT(*) OVER (...)`  
- Added function-signature and argument-type validation  
- Added portability guards for explicit frames and RANGE offset semantics

#### Query Builder Composition

- Added explicit FILTER -> AGGREGATE -> FILTER composition and equivalent multi-step query chains  
- Completed UNION and UNION ALL branch composition under explicit output mappings  
- Allowed UNION branches to compile reusable QueryNode definitions from other semantic datasets inline  
- Added required-input pushdown so hidden technical columns can feed downstream FILTER, AGGREGATE, and WINDOW logic without leaking into final output  
- Added join-aware query candidate discovery across authored, left-side and right-side input columns

---

### 🔄 Improved

#### Query Contract and Physical Materialization

- Synchronized query-derived TargetColumns with the effective Query Tree contract  
- Preserved authored TargetColumns across Query Tree shape changes  
- Kept query-derived output lifecycle separate from authored metadata lifecycle  
- Made the effective query-head output the physical materialization contract when explicit query logic is active  
- Aligned CREATE/INSERT materialization with the same effective output column set

#### Cross-Dialect Numeric Semantics

- Standardized SUM/AVG exact-result behavior across supported dialects  
- Added BigQuery NUMERIC/BIGNUMERIC family handling for expression casts while retaining parameterized numeric DDL  
- Added SQL Server unbounded string casting for STRING_AGG to avoid the 8000-byte aggregation limit  
- Added Fabric Warehouse VARCHAR(MAX) equivalent behavior

#### Query Builder UX

- Added the recursive Portable Expression Editor with user-facing expression controls instead of raw JSON authoring  
- Scoped Window argument column choices to the actual input-node contract  
- Scoped reusable PARTITION BY and ORDER BY choices to the active dataset  
- Added concrete dataset identity to Query Contract and Query Tree pages  
- Added portable/SQL-fallback indicators for expression configuration  
- Kept Query Builder authoring restricted to Bizcore and Serving layers

#### Source Filtering

- Made portable SourceDataset filters the structured architecture contract for source extraction  
- Reused the same source-select generation path for preview and native RAW ingestion  
- Kept runtime increment-boundary resolution separate from predicate structure

---

### 🔒 Governance & Determinism

- Portable expression references resolve by logical names rather than local database IDs  
- Unknown or ambiguous expression references fail closed  
- Vendor-specific functions, vendor-specific types and raw SQL are rejected from portable expression contracts  
- Input-specific expressions are validated against their concrete input mapping  
- Query FILTER predicates are validated against their input-node output contract  
- Same-layer TargetDataset cycles are rejected during authoring  
- UNION output schemas and branch mappings remain explicit and validated  
- Window function signatures, required ordering and required frames are validated before rendering  
- Query-node composition remains explicit through nested Logical Plan boundaries instead of semantic SQL rewrites

---

### 🛠️ Fixed

- Fixed Query Contract synchronization being able to remove authored TargetColumns when a smaller query-head contract was selected  
- Fixed ordinal collisions while synchronizing query-derived columns  
- Fixed full-refresh INSERT target columns diverging from the effective query output contract  
- Fixed Group Key type inference across joined/filter/aggregate chains, including right-side join inputs  
- Fixed SUM/AVG backend type drift by casting aggregate inputs into the canonical result domain before aggregation  
- Fixed BigQuery exact numeric aggregate inserts failing because AVG over integer inputs produced FLOAT64  
- Fixed SQL Server STRING_AGG failing when accumulated values exceeded the bounded VARCHAR/NVARCHAR limit  
- Fixed Window plans omitting hidden required columns used by function arguments, PARTITION BY or ORDER BY  
- Fixed Window argument validation accepting missing or invalid function arguments  
- Fixed pure `former_names` metadata changes being misclassified as physical Execution Impact drift  
- Fixed already-applied schema actions in Shadow Compare not being recognized as fulfilled runtime evidence  
- Fixed history-companion materialization ordering so schema updates are applied before physical schema validation  
- Fixed incompatible historical Architecture Release artifacts blocking discovery and use of valid current releases; incompatible artifacts remain unchanged and excluded from promotion.

---

### ⚠️ Deprecated

The following SQL-text compatibility fields remain executable in 3.2.0 to support migration to the portable contracts:

- `TargetColumn.manual_expression`  
- `TargetColumnInput.manual_expression`  
- `SourceDataset.static_filter`  
- `SourceDataset.increment_filter`  

Migrate existing values to Portable Expressions and portable SourceDataset filters. These deprecated compatibility fields are scheduled for removal in the next release.

Platform-specific logic that cannot be represented by the portable contracts should therefore be reviewed before upgrading beyond 3.2.0.

`TargetDataset.static_filter` has been removed because target-row filtering belongs to explicit Query FILTER semantics.

---

### 🧪 Quality & Stability

- Added regression coverage for Portable Expression normalization, validation, persistence, promotion and rendering  
- Added FILTER query-node contract, rendering and UI coverage  
- Added aggregate result-type and Group Key type-inference coverage  
- Added STRING_AGG ordering and dialect coverage  
- Added Window function, argument, frame and required-input coverage  
- Added Query Contract synchronization and effective materialization regression coverage  
- Added same-layer dependency-cycle protection coverage  
- Added Shadow Compare semantic-fingerprint and already-applied-action coverage  
- Verified representative Full Load and Partial Load execution paths  
- Validated cross-platform execution across supported platforms

---

### ⬆️ Upgrade Notes

- **Run `python manage.py migrate` after installing elevata 3.2.0.**  
- The release uses one consolidated metadata migration: `0015_advanced_transformation_semantics.py`.  
- Existing Query Trees remain compatible.  
- Existing Manual Expression and SourceDataset SQL filter values continue to execute through compatibility fallback semantics in 3.2.0.  
- Migrate these values to Portable Expressions and portable SourceDataset filters before the next upgrade. The deprecated SQL-text compatibility fields are scheduled for removal in the next release.  
- Review intentionally platform-specific logic that cannot be represented by the portable contracts before upgrading beyond 3.2.0.  
- `TargetDataset.static_filter` is removed; model target-row filtering through a Query FILTER node.  
- Regenerate execution manifests after migration when scheduler-managed environments consume generated manifest metadata.

---

## [3.1.0] - 2026-08-22

This release adds **Deterministic Partial Loads** and completes named execution scopes across the elevata Architecture Runtime.

Partial Loads are not a second loading mechanism. They define reusable sets of explicit TargetDataset execution roots. elevata resolves the required upstream dependency closure, adds mandatory execution companions such as SCD2 history datasets, and then executes the resulting scope through the same deterministic load, Architecture Control, immutable Run Plan, audit and scheduler contracts used by full execution.

The execution manifest now exposes all available load scopes, and the Airflow example automatically creates one DAG for the full load and one DAG for every configured Partial Load without duplicating orchestration logic.

---

### ✨ Added

#### Deterministic Partial Load Scopes

- Added a canonical Partial Load scope resolver based on explicit TargetDataset execution roots  
- Added deterministic upstream dependency closure for every Partial Load  
- Added automatic inclusion of mandatory system-managed execution companions  
- Kept downstream consumers outside existing Partial Loads unless users explicitly add them as roots  
- Added fail-closed validation for empty scopes, inactive roots, system-managed history roots and unresolved execution dependencies  
- Preserved explicitly configured roots as user intent even when one root becomes transitively redundant  
- Reserved `full` as the implicit full-scope load identity

#### Architecture Control Partial Load Scope

- Added `partial_load` as a first-class Architecture Control scope  
- Added Partial Load selection to the Architecture Control UI  
- Added separate visibility for explicit roots and fully resolved execution order  
- Reused the existing Architecture Change Report, Execution Impact Plan, review, approval and execution-preview contracts  
- Restricted target-only execution to TargetDataset scopes  
- Added controlled Partial Load execution through the existing Architecture Guard and load-runner path

#### Immutable Partial Load Run Plans

- Added `--partial-load` to `elevata_run_plan`  
- Bound Partial Load identity, explicit root datasets and exact resolved execution decisions into immutable Execution Run Plans  
- Ensured root-definition changes alter the canonical Run Plan fingerprint even when the resolved execution scope remains unchanged  
- Added fail-closed root-intent validation between Architecture Control preview and actual controlled execution  
- Added Partial Load execution-scope evidence to Architecture Execution Records  
- Extended execution records with exact root and resolved dataset scope evidence

#### Partial Load Runtime Execution

- Added `--partial-load` to `elevata_load`
- Reused the normal dataset LoadPlan for Partial Load execution  
- Kept full refresh, merge, incremental ingestion, delete handling and historization semantics unchanged inside Partial Loads  
- Added CLI and controlled-UI execution for named Partial Loads  
- Kept Partial Load execution incompatible with `--no-deps` because the resolved dependency closure is part of the scope contract

#### Execution Manifest v3

- Added manifest-level `load_scopes`  
- Added the implicit `full` scope and all configured Partial Loads to the execution manifest  
- Added explicit `root_dataset_ids` and fully resolved `dataset_ids` per load scope  
- Added resolved `load_scopes` membership to every executable TargetDataset node  
- Derived node membership from resolved scopes rather than direct PartialLoad assignments  
- Kept SourceDataset nodes outside executable load-scope membership  
- Added fail-closed validation when manifest filtering would make a Partial Load incomplete  
- Bumped the execution manifest contract to version 3

#### Dynamic Airflow Load DAGs

- Reworked the Airflow example into one generic DAG factory driven by manifest load scopes  
- Kept the existing `elevata_load` DAG as the implicit full-scope DAG  
- Added automatic DAG creation for every Partial Load, for example `elevata_load_sales`  
- Added scheduler-local `SCHEDULES` configuration with `None` as the safe default  
- Made newly created Partial Loads appear automatically after manifest regeneration and Airflow reparse without requiring DAG-code changes  
- Added scope-specific immutable Execution Run Plan creation for full and Partial Load DAGs  
- Added scope-specific manifest fingerprints so unrelated graph changes do not invalidate independent Partial Load DAGs  
- Kept all dataset task creation and dependency wiring in one shared implementation

---

### 🔄 Improved

#### Historization Execution Contract

- Made an existing `_hist` companion a mandatory execution-scope member whenever its historized Rawcore base is selected directly or enters through dependency resolution  
- Added explicit `hist_base_ready` execution dependencies from history companions to their Rawcore bases  
- Kept history readiness separate from ordinary downstream serialization so `_hist` and normal downstream datasets may run in parallel after the base completes  
- Added the history execution dependency to Execution Impact propagation  
- Kept history datasets on their existing incremental historization strategy even when the Rawcore base requires a full rebuild  
- Made missing, inactive, ambiguous or inconsistent history companions fail closed during execution planning

#### Partial Load Semantics

- Clarified that Partial Loads select architecture scope, not row subsets  
- Kept SourceDataset incremental filters, increment policies, delete-detection scope and per-dataset load strategies authoritative  
- Prevented Partial Loads from introducing separate watermarks, filters or SQL-generation paths  
- Clarified that new required upstream dependencies enter an existing Partial Load automatically while new downstream consumers do not  
- Kept scheduling outside Partial Load metadata so each external scheduler remains free to use its native schedule syntax

#### Architecture Control UX

- Aligned Partial Load scope selection with existing Architecture Control scope controls  
- Standardized bounded execution-order lists so expanded sections show only remaining rows  
- Kept execution-order table columns aligned across collapsed and expanded sections  
- Added concise Partial Load guidance to the metadata landing page

#### Scheduler Documentation

- Documented manifest-driven full and Partial Load DAG generation  
- Documented scheduler-local schedule configuration and automatic unscheduled DAG creation  
- Added separate Linux/macOS Bash and Windows PowerShell examples for manifest regeneration  
- Clarified that the manifest remains the single source of truth for execution scope and ordering

---

### 🔒 Governance & Determinism

- Partial Load metadata defines explicit execution intent; runtime resolution never rewrites that intent  
- The same metadata state and Partial Load definition produce the same resolved execution scope  
- Explicit roots and resolved execution scope remain separate first-class concepts  
- Required upstream dependencies are resolved automatically; downstream expansion always requires explicit user intent  
- Mandatory history companions cannot be silently omitted from a resolved execution scope  
- Partial Load execution reuses the same deterministic Execution Graph and LoadPlan semantics as full execution  
- Partial Loads do not create alternate SQL generation, incremental, delete-detection or historization semantics  
- Architecture Control, immutable Run Plans and Architecture Execution Records bind the exact Partial Load scope used for execution  
- Root-definition drift and resolved-scope drift both fail closed before controlled execution  
- Execution manifests contain resolved scheduler scope and never delegate Partial Load resolution to the scheduler  
- Scheduler configuration controls when a load runs; elevata controls what belongs to that load and in which dependency graph  
- New Partial Loads default to unscheduled scheduler DAGs and therefore cannot begin recurring execution implicitly

---

### 🧪 Quality & Stability

- Added dedicated Partial Load scope-resolution tests  
- Added Architecture Control Partial Load scope and preview tests  
- Added Partial Load runtime execution tests  
- Added immutable Run Plan tests for Partial Load identity, explicit roots and resolved scope  
- Added Architecture Execution Record coverage for execution-scope evidence  
- Added manifest tests for full and Partial Load scopes, resolved node memberships and incomplete-scope rejection  
- Added regression coverage for mandatory history-companion scope expansion  
- Added regression coverage for history execution ordering and parallel downstream behavior  
- Added Execution Impact regression coverage for `hist_base_ready`  
- Verified Partial Load selection, report scope, Execution Impact and execution preview through Architecture Control  
- Verified controlled Partial Load execution successfully with required upstream datasets and SCD2 history companions  
- Verified Execution Manifest v3 against real metadata  
- Verified automatic Airflow creation of full and Partial Load DAGs  
- Verified the Partial Load Airflow graph contains exactly the resolved Partial Load dataset scope  
- Verified the full unit test suite successfully throughout the implementation

---

### 🛠️ Fixed

- Fixed historized Rawcore datasets being executable without their required `_hist` companion when selected as a scoped execution root  
- Fixed history companions being omitted when their Rawcore base entered execution only as an upstream dependency  
- Fixed `hist_base_ready` initially being treated as an unknown Execution Impact dependency and therefore blocking otherwise valid controlled execution  
- Fixed Architecture Control execution-order expansion repeating already visible rows  
- Fixed expanded execution-order table columns no longer aligning with the primary table  
- Fixed outdated Partial Load metadata guidance that described row/window-oriented subset extraction instead of named execution scopes  
- Fixed historization documentation implying that SCD2 processing requires a Rawcore merge strategy rather than the completed Rawcore base load

---

### ⬆️ Upgrade Notes

- **Run `python manage.py migrate` after installing elevata 3.1.0.**  
- The metadata migration updates the Partial Load field descriptions to reflect the named execution-scope contract.  
- Existing PartialLoad records and TargetDataset assignments remain compatible; no Partial Load redesign or data migration is required.  
- Existing PartialLoad assignments are interpreted as explicit TargetDataset execution roots.  
- `full` is reserved as the implicit full-load scope name.  
- Regenerate Execution Manifest v3 after upgrading:  
  `python manage.py elevata_manifest`  
- Airflow users must allow the DAG processor or scheduler to reparse the regenerated manifest before starting a new run.  
- The Airflow example now creates one DAG for the full load and one DAG per Partial Load automatically.  
- Newly discovered Partial Load DAGs use `schedule=None` unless explicitly configured in the Airflow `SCHEDULES` mapping.  
- Existing full-load orchestration remains available as `elevata_load`.  
- Scheduler-managed runs created before the upgrade remain historical evidence and should not be reused after manifest or scope-contract changes.

---

## [3.0.0] - 2026-08-15

This release adds **Controlled Environment Promotion** and extends the elevata Architecture Runtime across separately governed metadata environments.

Architecture no longer stops being controlled when metadata leaves DEV. Authoring metadata can now be captured as an immutable Architecture Release, reviewed deterministically against TEST or PROD, approved as one exact Environment Promotion Plan, bound into an immutable Deployment Package, checked for live target drift, applied through an authenticated headless Promotion Target Runner, and verified through exact post-apply convergence and target-authoritative Promotion History.

This is a major release because it introduces a new operating model, metadata portability contract and runtime boundary. Metadata model migrations are required.

---

### ✨ Added

#### Portable Environment Promotion Contract Foundation

- Added the metadata-model foundation required for deterministic transport between separate authoritative metadata databases  
- Added stable portable identities that do not depend on local database PKs  
- Removed environment-local `TargetSchema.database_name` from the portable model contract  
- Established/strengthened stable `System.short_name`, `QueryNode.logical_key`, SourceDatasetGroup identity and environment-aware increment-policy constraints  
- Migrated reference-derived FK lineage to deterministic logical identity

#### Environment Metadata Snapshots

- Added immutable `EnvironmentMetadataSnapshot` artifacts for portable target-state inspection  
- Added canonical object and relationship serialization  
- Added deterministic metadata and snapshot fingerprints  
- Added read-only snapshot creation for promotion planning and drift checks

#### Immutable Architecture Releases

- Added immutable `ArchitectureReleaseBundle` artifacts containing the complete portable metadata definition  
- Added release name, version, note, source environment, creator, object counts and deterministic fingerprints  
- Added immutable release-coordinate enforcement: an existing release coordinate cannot be overwritten with different content  
- Added release creation, listing, download and validation through services, CLI and the Environment Promotion UI  
- Added validation that excludes secrets, local runtime paths and other non-portable values

#### Deterministic Environment Promotion Plans

- Added `EnvironmentPromotionPlan` as a deterministic comparison between an Architecture Release and the current target metadata snapshot  
- Added canonical CREATE, UPDATE, RETIRE, REACTIVATE, relationship and VERIFY actions  
- Added before/after state, action/change classifications, dependency phases, readiness, blockers, lifecycle/destructive summaries and plan fingerprints  
- Added no-change plans that require no approval or package

#### Environment Promotion Approval & Deployment Packages

- Added a separate `EnvironmentPromotionApprovalArtifact` bound to one exact Promotion Plan  
- Added immutable approval storage  
- Added `EnvironmentPromotionDeploymentPackage` binding the exact Release, Plan, Approval and target environment  
- Added immutable package storage and package download  
- Added exact-plan revalidation before approval/package creation

#### Promotion Target Runner

- Added runtime modes `authoring` and `promotion_target`  
- Added explicit `ELEVATA_ENVIRONMENT` metadata-environment identity  
- Added an authenticated headless Promotion Target Runner for TEST / PROD  
- Added bearer-token protected health, snapshot, check, apply and history endpoints  
- Added target-local package target validation, live drift validation and exact package-ID confirmation  
- Kept target metadata DB credentials local to the target runtime  
- Prevented promotion-target runtimes from exposing the regular modeling UI

#### Environment Promotion UI

- Added the dedicated **Environment Promotion** workspace  
- Added the operator flow **Release → Review → Approve → Deploy → Audit**  
- Added Architecture Release authoring and bundle downloads  
- Added remote target connectivity/current-state checks  
- Added read-only remote Promotion Plan review with summary-first grouped details  
- Added exact Approval and Deployment Package creation  
- Added live target drift checks  
- Added guarded remote apply with explicit exact package-ID confirmation  
- Added post-apply convergence evidence  
- Added remote-authoritative Promotion History with explicit target refresh  
- Added progress spinners, action disabling and scroll-position restoration for long-running UI actions

#### Promotion CLI

- Added `elevata_promotion` actions for snapshot, plan, approve, package, check and apply  
- Added CI-oriented exit codes for changes, blocked plans, destructive changes, drift, invalid packages and operational errors  
- Added exact confirmation and live-target validation options

---

### 🔄 Improved

#### Portable Generated Identity

- Migrated generated TargetDataset lineage away from local schema/source database IDs  
- Added deterministic generated lineage in the form `generated:<schema-short-name>:<sha256>`  
- Kept generated identity stable across rename, lifecycle retire/reactivate and separate metadata databases  
- Aligned reference-derived FK lineage with deterministic TargetDatasetReference transport identity

#### Portable Generated Hash Expressions

- Replaced persisted concrete generated SK/FK pepper values with symbolic `{runtime:pepper}` bindings  
- Resolve the concrete pepper through the environment-local runtime only when generated DSL is parsed for SQL rendering  
- Included active and inactive generated metadata so later reactivation preserves the portable contract  
- Reconciled generated FK DSL with current builder semantics

#### Environment and Artifact Isolation

- Normalized Promotion Release, Approval, Package and History paths relative to the elevata runtime base directory  
- Kept one running process bound to exactly one authoritative metadata database  
- Kept Environment Promotion target labels independent from Django DB switching  
- Added authoring-side target registry configuration without exposing bearer credentials to browser-side code  
- Made target Promotion History authoritative on the remote runner rather than assuming a shared authoring/target filesystem

#### UI Consistency

- Removed URL-bound parent fields from scoped list filters while retaining other useful filters  
- Fixed scoped back navigation so normal metadata pages return to their direct parent while Query Builder remains a separate action  
- Added an actual editable next-release suggestion instead of a misleading placeholder  
- Clarified final Deployment Package confirmation with explicit instruction text

---

### 🔒 Governance & Determinism

- Promotion source is always an immutable Architecture Release, never a live source metadata DB  
- DEV, TEST and PROD keep separate authoritative metadata databases  
- The authoring runtime never switches its local Django DB connection to a target environment  
- Target database credentials, profiles, providers, connection strings, secrets, concrete runtime paths and pepper values are not promoted  
- Local database PKs do not define portable identity  
- The same Release + target metadata state produces the same Promotion Plan  
- Environment Promotion Approval authorizes only the exact reviewed Promotion Plan  
- Deployment Packages bind the exact Release, Plan, Approval and target environment  
- Approval creation re-fetches target state and requires the reviewed plan to remain identical  
- Guarded apply repeats authoritative target/package/drift checks inside the target runtime  
- Apply is transactional and must consume the exact approved actions  
- Post-apply planning must converge to the approved release state  
- Post-apply target metadata fingerprint must equal the Architecture Release metadata fingerprint  
- Promotion History is immutable convergence evidence stored and served by the target runner  
- Environment Promotion Approval remains distinct from Generation Approval and Architecture Approval  
- Environment Promotion deploys metadata only; physical architecture changes remain controlled by target-local Architecture Control

---

### 🧪 Quality & Stability

- Added contract tests covering every portable metadata model and local field classification  
- Added snapshot roundtrip, canonicalization and fingerprint stability tests  
- Added release validation tests for portable and non-portable values  
- Added plan/action/readiness/serialization tests  
- Added approval, deployment-package, drift and guarded-apply tests  
- Added Promotion Target Runner authentication, target binding, package-size and endpoint tests  
- Added remote target registry/client tests  
- Added Environment Promotion UI workflow, history and fail-closed validation tests  
- Added portable lineage lifecycle, rename and reference/FK regression coverage  
- Added symbolic runtime-pepper parser/rendering and migration coverage  
- Verified a full DEV → TEST bootstrap from a fresh metadata DB  
- Verified controlled runtime execution and Reference Integrity after generated hash migration  
- Verified live UI-only DEV → TEST promotion from Release through remote Audit evidence  
- Verified the independent post-apply no-change re-plan after successful UI deployment  
- Verified the full unit test suite successfully throughout the release implementation

---

### 🛠️ Fixed

- Fixed generated TargetDataset lineage that previously depended on local database IDs  
- Fixed reference-derived FK identity so portable child FK lineage does not depend on local PKs  
- Fixed Architecture Control false positives caused by generated lineage participating in semantic/physical column fingerprints  
- Fixed generated SK/FK metadata persisting concrete runtime peppers  
- Fixed generated hash runtime portability while preserving environment-local pepper resolution  
- Fixed Environment Promotion reconstruction triggering normal modeling/query-contract derivation callbacks after metadata transport  
- Fixed a post-commit promotion failure caused by Query Contract TargetColumn synchronization running after an otherwise successful metadata commit  
- Fixed scoped-list filters allowing a contradictory parent selection inside URL-scoped views  
- Fixed scoped back-links unexpectedly opening Query Builder  
- Fixed release-version suggestion appearing filled while remaining an empty HTML value  
- Fixed Environment Promotion actions returning users to the top of the page after every full reload  
- Fixed authoring Promotion History implicitly relying on a locally shared target history filesystem

---

### ⬆️ Upgrade Notes

- **Run `python manage.py migrate` after installing elevata 3.0.0.**  
- Migration `0011_environment_promotion_contract_foundation` establishes the portable metadata model/identity foundation required for cross-environment deployment.  
- Migration `0012_portable_generated_lineage_keys` converts generated TargetDataset and reference-derived lineage from local-ID-based identity to portable logical identity.  
- Migration `0013_portable_generated_hash_expressions` converts generated SK/FK expressions from concrete persisted pepper values to symbolic `{runtime:pepper}` bindings.  
- Before applying migration 0013 to an existing installation, ensure the configured runtime pepper matches the pepper used by legacy persisted generated hash expressions. The migration intentionally fails closed when the legacy binding cannot be proven safely.  
- Back up the metadata database before production upgrades.  
- Configure `ELEVATA_RUNTIME_MODE=authoring` for the normal modeling/control-plane runtime.  
- Configure each TEST / PROD promotion runtime with `ELEVATA_RUNTIME_MODE=promotion_target`, its own `ELEVATA_ENVIRONMENT`, target-local metadata DB connection and a bearer token of at least 32 characters.  
- Configure remote targets on the authoring runtime through `ELEVATA_PROMOTION_TARGETS` and `ELEVATA_PROMOTION_TARGET_<ENV>_URL` / `_TOKEN`.  
- `ELEVATA_PROFILE` and `ELEVATA_ENVIRONMENT` are separate concepts even when they use the same label.  
- Existing Architecture Control approvals remain environment-local and must not be reused as Environment Promotion or target-environment Architecture Approvals.

---

## [2.17.0] - 2026-08-01

This release adds **Controlled Architecture Generation**.

Source-to-target metadata changes are now expressed as immutable Target Generation Plans, reviewed before mutation, approved independently where required, and applied with exact-plan drift guards. Architecture Control guides users through dependency-ordered RAW, STAGE, and RAWCORE convergence while preserving the existing deterministic generation semantics.

No metadata model changes or migrations are required.

---

### ✨ Added

#### Immutable Target Generation Plans

- Added a public, immutable `TargetGenerationPlan` contract for metadata generation  
- Added deterministic source and target metadata fingerprints, generation scope, lifecycle mode, action counts and plan fingerprint  
- Added canonical before and after state for every planned metadata action  
- Added explicit action types for dataset and column creation, update, retirement, reactivation and input synchronization  
- Added effect origins for direct changes, history companions, generated lifecycle and model side effects  
- Added additive, breaking and neutral change classifications

#### Source-to-Target Generation Review

- Added deterministic Target Generation Reviews with SourceDataset-to-TargetDataset impact summaries  
- Added exact plan and review fingerprints  
- Added readable dataset, source and column labels in Architecture Control while retaining technical identifiers in JSON artifacts  
- Added compact action inspection with canonical before and after state  
- Added plan and review JSON downloads from the UI

#### Generation Approval

- Added a distinct Generation Approval artifact for one exact Target Generation Review  
- Kept Generation Approval separate from Architecture Approval in purpose, artifact type, identifier and storage path  
- Added optional Generation Approval for additive and neutral changes  
- Added required Generation Approval for breaking generation changes  
- Added exact approval validation before metadata mutation  
- Added Generation Approval creation and verification through Architecture Control and CLI adapters

#### Guarded Target Metadata Apply

- Added exact-plan application with source metadata, target metadata and generation-decision drift detection  
- Added structured `TargetGenerationApplyResult` evidence with consumed actions, residual actions, processed datasets and columns, review fingerprint and approval identifier  
- Added residual-plan reporting for existing two-pass convergence cases  
- Added explicit convergence status instead of assuming one-pass completion  
- Kept planning and review read-only

#### Controlled Generated-Layer Sequence

- Added a guided `RAW → STAGE → RAWCORE` workflow in Architecture Control  
- Added all-dataset generation overview with the next safe review step  
- Added upstream convergence guards that keep downstream previews provisional  
- Recalculate downstream plans only after the preceding generated layer has converged  
- Added clear all-layers-up-to-date state when no controlled generation action remains

#### Architecture Control UI

- Added Controlled Target Generation to all-dataset and generated schema scopes  
- Added plan summary cards, impact tables, action inspection, approval state and guarded apply results  
- Added navigation, approval and apply progress indicators  
- Added direct SourceDataset entry into the controlled generation review  
- Replaced the regular SourceDataset `Generate Targets` mutation path with `Review target generation`

---

### 🔄 Improved

#### Dry-Run and Apply Parity

- Made dry-run render the same immutable plan consumed by guarded apply  
- Included lifecycle-only plans even when no currently eligible source dataset exists  
- Added canonical plan JSON output for review, CI and automation  
- Kept the existing generator service semantics authoritative instead of redesigning generation behavior

#### Lifecycle, History and Rename Coverage

- Covered metadata-only retirement and in-place reactivation in controlled plans  
- Covered rawcore history companion datasets and columns explicitly  
- Covered rename propagation and `former_names` preservation for base and history columns  
- Covered multi-source input withdrawal and existing two-pass `union → single` convergence  
- Kept generator signals and model side effects intact and inspectable

#### Workflow Consistency

- Established Architecture Control as the primary UI workflow for target generation  
- Kept CLI commands available for debugging, CI and explicit automation  
- Prevented users from bypassing generation review through the SourceDataset list  
- Clarified no-op plans so they do not suggest that an approval is missing or required

---

### 🔒 Governance & Determinism

- Planning never writes metadata  
- The same source metadata, target metadata, scope and generator contract produce the same canonical plan fingerprint  
- Guarded apply rejects stale source metadata, stale target metadata or changed generation decisions  
- A Generation Approval authorizes only the exact reviewed Target Generation Plan  
- A Generation Approval cannot authorize physical schema evolution or load execution  
- An Architecture Approval remains bound to the resulting Architecture Change Report  
- Downstream generated-layer plans cannot be approved or applied while an upstream layer is pending  
- Target generation mutates metadata only; it does not apply physical DDL or load data  
- Existing lifecycle, history, lineage, signal and two-pass convergence semantics remain authoritative

---

### 🧪 Quality & Stability

- Added contract tests for canonical plans, action ordering, serialization and fingerprints  
- Added planning parity tests for RAW, STAGE, RAWCORE, history companions, lifecycle and multi-source behavior  
- Added guarded-apply tests for drift rejection, result validation, residual plans and convergence  
- Added Generation Review and Generation Approval artifact tests  
- Added Architecture Control view, operation, workflow and server-side sequence-guard tests  
- Added UI tests for readable impact labels, action labels and empty-plan approval behavior  
- Verified exact-plan apply, source drift rejection and target drift rejection live  
- Verified rename propagation and `former_names` preservation for rawcore and history columns live  
- Verified Generation Approval storage, lookup and stale-approval rejection live  
- Verified the complete UI-driven RAW, STAGE and RAWCORE convergence workflow live  
- Verified the full test suite successfully

---

### 🛠️ Fixed

- Fixed direct SourceDataset target generation bypassing Architecture Control review  
- Fixed empty generation plans exposing an irrelevant approval check  
- Fixed internal dataset, source and column identifiers dominating the user-facing generation review  
- Fixed downstream generated-layer previews appearing actionable before upstream convergence  
- Fixed long Architecture Control recalculation requests providing no immediate progress feedback

---

### ⬆️ Upgrade Notes

- No metadata database migration is required.  
- Existing metadata, Architecture State, Architecture Approval Artifacts, Execution Run Plans and Architecture Execution Records remain compatible.  
- The SourceDataset UI action is now `Review target generation` and opens the all-dataset Architecture Control generation sequence.  
- Controlled UI generation proceeds through separate RAW, STAGE and RAWCORE reviews; downstream plans are recalculated after each preceding layer converges.  
- Generation Approval artifacts are stored below `.elevata/approvals/<profile>/<target-system>/generation/`.  
- Existing Architecture Approval artifacts remain directly below the profile and target-system approval directory.  
- CLI target generation remains available for debugging, CI and explicit automation.  
- Target generation still performs metadata mutation only; physical schema evolution remains part of controlled load execution.

---

## [2.16.0] - 2026-07-29

This release adds **Immutable Execution Run Plans** and **Controlled Generated Dataset Lifecycle**.

Scheduler-managed executions are now bound to exact active dataset scopes, Execution Impact decisions, and a Planned Architecture State snapshot. Finalization persists the architecture actually applied by the completed run, while later metadata changes remain explicit post-plan drift for the next run.

Generated TargetDatasets can retire and reactivate deterministically without implicit physical deletion. Architecture Control keeps retirement reviewable at schema scope while execution remains active-only.

No metadata model changes or migrations are required.

---

### ✨ Added

#### Immutable Execution Run Plans

- Added a public, immutable Execution Run Plan contract for scheduler-managed execution  
- Bound each Run Plan to profile, target system, Architecture Control scope, dependency mode, review status and approval identifier  
- Bound Run Plans to Architecture State, Architecture Change Report, Execution Impact, Execution Preview and ExecutionPlan fingerprints  
- Added exact ordered dataset decisions for `REUSE`, `INCREMENTAL_EXECUTE` and `FULL_REBUILD`  
- Prevented `REVALIDATE` and `BLOCKED` decisions from becoming executable Run Plans  
- Added immutable Run Plan storage with fingerprint-safe reuse for scheduler retries

#### Planned Architecture State and Finalization

- Added a Planned Architecture State snapshot beside every newly created Run Plan  
- Added dataset-level metadata validation against the planned snapshot before scheduler-step execution  
- Added structured scheduler-step outcome artifacts for every planned dataset  
- Added batch finalization that requires one semantically valid outcome per planned dataset  
- Added finalization evidence and exact persistence of the Planned Architecture State applied by the completed run  
- Added explicit post-plan drift reporting when metadata changes after Run Plan creation  
- Kept newer recorded Architecture State safe from rollback during idempotent finalizer retries

#### Initial Deployment and Recovery

- Added verified empty-target bootstrap for the first full-scope Architecture State  
- Added strict read-only physical validation before establishing an initial baseline  
- Added explicit recovery for legacy interrupted initial deployments without Planned Architecture State snapshots  
- Added recovery evidence with original plan fingerprints, current and physical validation fingerprints, outcome summaries and metadata-change signals  
- Kept recovery non-destructive: no target reset, reload or database deletion is required

#### Generated TargetDataset Lifecycle

- Added schema-level reconciliation for generator-owned TargetDatasets  
- Added metadata-only retirement when a generated dataset leaves the complete eligible source scope  
- Added `active=False` and `retired_at` lifecycle state without automatic physical deletion  
- Added deterministic in-place reactivation when the source scope becomes eligible again  
- Limited lifecycle reconciliation to system-managed datasets with generator-owned lineage keys  
- Kept targeted generation unable to retire unrelated generated datasets

#### Architecture Control Retirement Review

- Added schema review-key resolution across current active datasets and matching previous-state datasets  
- Kept inactive TargetDatasets out of the TargetDataset selector  
- Kept retired datasets visible as approvable schema-level architecture changes  
- Kept Execution Impact, Execution Preview, manifests and Run Plans strictly active-only

---

### 🔄 Improved

#### Execution Impact and Runtime Binding

- Bound FULL_REBUILD decisions to the load runtime and renderer instead of treating them as presentation-only evidence  
- Bound execution decisions to immutable Run Plan dataset order and runtime context  
- Added active-only execution manifest generation  
- Added active-only dataset tasks for scheduler execution  
- Kept external ingestion as an explicit successful skip outcome rather than a failed or ambiguous execution state

#### Architecture Change Reporting

- Represented dataset retirement atomically as `DATASET_REMOVED → RETIRE_DATASET → METADATA_ONLY`  
- Removed one top-level `COLUMN_REMOVED` change per column of a retired dataset  
- Removed retired-column detail payloads that could imply individual physical drop operations  
- Kept previous Architecture State as the historical source for the retired dataset structure

#### Target Generation

- Derived multi-source STAGE UNION nullability from every participating branch  
- Marked a UNION output column nullable when any branch is nullable or does not provide the column  
- Kept synthetic generated columns on their explicit contracts  
- Added structured `TargetGenerationResult` counters  
- Changed Generate Targets summaries from ambiguous `generated/updated` wording to exact `processed` counts  
- Kept retired and reactivated dataset counts separate from processing volume

#### Scheduler Documentation

- Documented `create_execution_run_plan`, Planned Architecture State snapshots, structured outcomes and finalization in the Airflow example  
- Documented the correct metadata-change rescue workflow: create a new DAG run instead of clearing tasks against a superseded Run Plan  
- Documented Run Plan, planned-state, outcome, finalization and recovery artifact paths  
- Documented the explicit interrupted-initial-deployment recovery command and safety boundary

---

### 🔒 Governance & Determinism

- Metadata remains authoritative, but an active scheduler run is governed by its immutable planned snapshot  
- Metadata changes after Run Plan creation never silently reinterpret the active run  
- Dataset tasks fail closed when their metadata no longer matches the planned dataset contract  
- Recorded Architecture State advances only through successful finalization or explicit guarded recovery  
- Finalization records the architecture actually applied, not whichever metadata state happens to be current later  
- Inactive TargetDatasets cannot re-enter execution implicitly  
- Dataset retirement requires explicit review and approval where the selected scope contains the change  
- Metadata-only retirement never implies automatic physical DDL  
- Recovery is limited to verified legacy initial-deployment conditions and rejects foreign or incomplete state

---

### 🧪 Quality & Stability

- Added and updated tests for immutable Run Plan construction, storage, reuse and service binding  
- Added tests for Planned Architecture State persistence, validation and dataset drift guards  
- Added tests for scheduler-step outcome semantics and batch finalization  
- Added tests for interrupted initial-deployment recovery safety and idempotency  
- Added tests for external ingestion outcome compatibility  
- Added tests for generated dataset retirement, reactivation and active-only execution  
- Added tests for schema review scope visibility of retired datasets  
- Added tests for atomic dataset retirement reports  
- Added tests for multi-source UNION nullability  
- Added tests for SQL Server managed-view physical type normalization  
- Added tests for structured Generate Targets processing summaries  
- Verified a 38-dataset legacy initial-deployment recovery successfully  
- Verified a completely new Airflow Run Plan and finalization successfully  
- Verified scheduler decisions across 29 full rebuilds and 9 incremental executions  
- Verified the full test suite successfully

---

### 🛠️ Fixed

- Fixed successful scheduler finalization being rejected only because metadata changed after Run Plan creation  
- Fixed missing-table FULL_REBUILD decisions not reaching the load runtime  
- Fixed legacy initial deployments being left without recoverable Architecture State after successful physical execution  
- Fixed external ingestion `skipped` outcomes being rejected despite representing the explicit `external_ingest` contract  
- Fixed SQL Server managed views being reported as datatype drift when literal-width inference produced a narrower `NVARCHAR` than the logical string contract  
- Fixed removed datasets producing noisy top-level removed-column changes  
- Fixed schema-scoped Architecture Control reports omitting retirement because the dataset was no longer active  
- Fixed multi-source STAGE targets inheriting nullability only from the representative source  
- Fixed Generate Targets summaries implying that every processed object was generated or updated

---

### ⬆️ Upgrade Notes

- No metadata database migration is required.  
- Existing metadata, recorded Architecture State, Approval Artifacts and Architecture Execution Records remain compatible.  
- Newly created scheduler Run Plans are stored together with Planned Architecture State snapshots.  
- After metadata changes, start a new scheduler or Airflow run; do not clear and retry dataset tasks against the previous immutable Run Plan.  
- Legacy interrupted initial deployments can use the explicit guarded recovery command only when all recovery preconditions are satisfied.  
- Target databases do not need to be reset for the supported recovery path.  
- Generate Targets output now reports processed object counts instead of ambiguous generated/updated counts.

---

## [2.15.0] - 2026-07-14

This release adds **Source & Ingestion Readiness** and extends the Architecture Catalog into an end-to-end view from Source Systems through Target Datasets to Data Products.

The focus is deterministic source onboarding transparency: explain whether metadata-defined sources are prepared for RAW landing, expose source posture across the Catalog, and connect SourceDataset-to-RAW handoffs with the existing target-layer rchitecture map.

No metadata model changes or migrations are required.

---

### ✨ Added

#### Source & Ingestion Readiness

- Added deterministic, read-only SourceDataset readiness evaluation  
- Added explicit `ready`, `attention`, `not_applicable` and `unavailable` readiness states  
- Added diagnostic signals for source-system classification, integration scope, RAW landing intent, ingestion mode, integrated SourceColumns and RAW TargetDataset links  
- Added file-ingestion checks for canonical `ingestion_config.uri`, JSON Lines source-type alignment and conflicting Excel sheet selectors  
- Added REST-ingestion checks for dataset path, structured query/cursor/validation/retry configuration and supported cursor modes  
- Added relational incremental checks for missing filters and missing active increment policies  
- Added Source Ingestion Readiness to SourceDataset detail pages  
- Added compact bounded diagnostics with consistent remaining-item expanders

#### Architecture Catalog Source Systems

- Added a dedicated Architecture Catalog Source Systems view  
- Added global Source System, SourceDataset, readiness and diagnostic counts  
- Added grouping by Source System with source type, declared ingestion mode and lifecycle posture  
- Added filters for search, readiness state, Source System, source type and ingestion mode  
- Added prioritized visibility for SourceDatasets requiring attention  
- Added direct drill-down links to Source System and SourceDataset details  
- Added compact expanders for ready and not-applicable datasets without duplicating visible rows

#### End-to-End Architecture Catalog Map

- Added Source System to SourceDataset to RAW TargetDataset handoffs to the Catalog Map  
- Added mapped, no-landing, missing and multiple-target handoff states  
- Added Source-to-RAW posture counts per Source System and across the full architecture  
- Added direct links from handoff rows to SourceDataset and RAW TargetDataset details  
- Kept the existing target-layer dependency matrix limited to TargetDataset dependencies

---

### 🔄 Improved

#### Architecture Catalog Portfolio

- Added Source ingestion readiness beside Data Product readiness  
- Added Source System, SourceDataset, blocking and warning counts  
- Added readiness distribution links to filtered Source Systems worklists  
- Kept TargetDataset coverage metrics, attention areas and layer posture separate from SourceDataset readiness

#### Architecture Review Briefing

- Distinguished allowed and metadata-only policy decisions from decisions requiring reviewer attention  
- Rendered all policy decisions while keeping the first six details directly visible  
- Added explicit remaining-detail expanders instead of silently truncating policy evidence  
- Added policy status to each displayed decision detail

#### Catalog Navigation and UX

- Ordered the Catalog navigation as Portfolio, Source Systems, Target Datasets, Data Products, Insights and Map  
- Clarified Target Datasets as one Catalog lens rather than the full Catalog scope  
- Standardized bounded list behavior so expanded sections show only remaining items  
- Kept Source Systems without SourceDatasets visible as modeled architecture objects

#### Documentation

- Added dedicated Architecture Catalog Source Systems documentation  
- Updated Architecture Catalog documentation for the end-to-end Source Systems to Data Products structure  
- Updated Catalog Portfolio, Architecture Overview, Source Backends and documentation index  
- Updated README workflow, Catalog summary and Source & Ingestion Readiness positioning

---

### 🔒 Governance & Determinism

- Source Ingestion Readiness is derived only from metadata already available to elevata  
- Readiness evaluation does not connect to source systems  
- Readiness evaluation does not resolve secrets or inspect secret values  
- Readiness evaluation does not read files or call REST endpoints  
- Readiness evaluation does not import metadata, mutate configuration or execute loads  
- External ingestion is treated as an explicit architecture contract rather than a native connector check  
- Federated or direct-access datasets without RAW landing remain explicitly not applicable  
- Architecture Catalog Source Systems, Portfolio and Map remain read-only discovery surfaces  
- Architecture Control remains responsible for review, approval, execution and audit evidence

---

### 🧪 Quality & Stability

- Added service tests for relational, file, REST, external and non-applicable readiness states  
- Added tests for canonical file URI requirements and JSON Lines source-type alignment  
- Added tests for SourceDataset readiness detail rendering and bounded diagnostics  
- Added aggregation and filtering tests for Architecture Catalog Source Systems  
- Added Catalog Portfolio tests for Source readiness distribution and drill-down links  
- Added Catalog Map tests for mapped, no-landing, missing and multiple RAW handoffs  
- Added regression tests for collapsed SourceDataset and Source-to-RAW handoff lists  
- Added Architecture Review Briefing tests for allowed, preflight and blocked policy decisions  
- Verified Architecture Catalog, Source Ingestion Readiness and related regression tests successfully

---

### 🛠️ Fixed

- Fixed Architecture Review Briefing policy cards that marked every policy decision as reviewer attention  
- Fixed policy decision summaries that reported a larger count than the visible evidence without an expansion path  
- Fixed SourceDataset diagnostics that repeated already visible signals after expansion  
- Fixed Catalog Source System expanders that described all hidden datasets as remaining when no dataset rows were initially visible

---

### ⬆️ Upgrade Notes

- No metadata database migration is required.  
- Existing Source Systems, SourceDatasets, SourceColumns, TargetDatasets and ingestion configuration remain compatible.  
- Readiness is diagnostic and does not change metadata import, target generation, ingestion or controlled execution behavior.

---

## [2.14.0] - 2026-07-10

This release adds **Architecture Quality Review** to Catalog Detail and continues the internal load runner cleanup started after the Databricks execution hardening work.

The focus is transparent, metadata-defined quality diagnosis for loaded TargetDatasets, combined with smaller runtime-structure improvements that keep execution observability explicit and easier to maintain.

No metadata model changes or migrations are required.

---

### ✨ Added

#### Architecture Quality Review

- Added read-only Architecture Quality Review for TargetDataset scopes in Catalog Detail  
- Added on-demand HTMX execution so target-data checks do not run during initial page load  
- Added NOT NULL violation checks for non-nullable TargetColumns  
- Added duplicate surrogate-key checks for system-managed surrogate-key columns  
- Added duplicate business-key checks for business-key columns  
- Added empty dataset advisory checks  
- Added blank string business-key advisory checks  
- Added bounded example output for interactive review results  
- Added compact passed-check details grouped by subject and sorted alphabetically  
- Added dialect-owned SQL rendering hooks for quality review statements  
- Added T-SQL `TOP` rendering for MSSQL and Fabric Warehouse quality review examples

---

### 🔄 Improved

#### Catalog Detail Quality UX

- Kept Architecture Quality Review out of the initial page load to avoid automatic target-data queries  
- Kept fully passed reviews compact while still allowing users to inspect executed checks on demand  
- Prioritized review findings by status so failed, warning and unavailable checks appear before passed checks  
- Kept SQL text hidden from the UI while preserving deterministic, dialect-owned SQL rendering in the service boundary  
- Kept Architecture Quality Review separate from Reference Integrity Review so dataset quality checks and modeled-reference checks remain explainable

#### Load Runner Cleanup

- Added a batch-scoped runtime state container for load-run provisioning and observability helpers  
- Centralized batch-level ensure-state key handling for schema, `meta.load_run_log` and `meta.load_run_snapshot` helpers  
- Extracted execution snapshot file persistence into a best-effort helper  
- Extracted warehouse `meta.load_run_snapshot` persistence into a best-effort helper  
- Extracted orchestration-only `meta.load_run_log` row persistence into a best-effort helper  
- Extracted CLI summary formatting and failure-to-CommandError mapping helpers  
- Kept dataset-level load semantics, retry behavior, execution ordering and log granularity unchanged

---

### 🔒 Governance & Determinism

- Architecture Quality Review is read-only  
- Architecture Quality Review runs only on demand  
- Architecture Quality Review does not mutate metadata  
- Architecture Quality Review does not execute loads  
- Architecture Quality Review does not create approvals or check approvals  
- Architecture Quality Review does not persist review history  
- Architecture Quality Review does not repair data  
- Architecture Quality Review does not create default members or inferred members  
- Architecture Quality Review does not apply Default Member Fallback  
- Architecture Quality Review is not an execution gate in this release  
- Quality-check SQL shape remains owned by dialect files, not by Catalog or service code  
- Load runner cleanup keeps observability best-effort and execution correctness authoritative

---

### 🧪 Quality & Stability

- Added service tests for Architecture Quality Review result construction  
- Added service tests for NOT NULL, duplicate key, empty dataset and blank business-key checks  
- Added tests for compact passed-check grouping and sorting  
- Added dialect tests for quality review LIMIT rendering  
- Added dialect tests for MSSQL and Fabric Warehouse TOP rendering  
- Added Catalog view tests for Quality Review HTMX rendering  
- Added regression coverage for load runner runtime-state cleanup  
- Added regression coverage for snapshot persistence helpers  
- Added regression coverage for orchestration-only log helper behavior  
- Added regression coverage for CLI summary and failure mapping helpers  
- Verified DuckDB Full Execution successfully after the load runner cleanup

---

### 🛠️ Fixed

- Fixed Architecture Execution Record retention cleanup routing so `Delete old records` resolves to the retention cleanup view instead of the execution record detail view.

---

### ⬆️ Upgrade Notes

- No metadata database migration is required.  
- Existing metadata, references, controlled reference settings and execution artifacts remain compatible.  
- Architecture Quality Review is diagnostic and does not change controlled execution behavior.

---

## [2.13.0] - 2026-07-07

This release hardens **Databricks Full Execution** and reduces unnecessary runtime overhead in the load runner.

The focus is controlled execution performance: fewer redundant remote calls, fewer repeated provisioning checks and a more efficient RAW ingestion path, while preserving deterministic load semantics across supported platforms.

No metadata model changes or migrations are required.

---

### 🔄 Improved

#### Databricks Full Execution Performance

- Reused Databricks SQL execution connections across statements within a load run  
- Reduced repeated `USE CATALOG` overhead by keeping the active execution connection open during the run  
- Added a Databricks table-exists shortcut for target table provisioning  
- Avoided full table introspection when `ensure_target_table` only needs to know whether the table already exists  
- Reduced redundant `SHOW TABLES` / `DESCRIBE TABLE` calls in target provisioning paths where possible without weakening physical schema guards

#### Load Runner Runtime Efficiency

- Added batch-level schema ensure state to avoid repeated `CREATE SCHEMA IF NOT EXISTS` execution for the same schema during one run  
- Added batch-level load-run-log ensure state to avoid repeated `meta.load_run_log` provisioning checks  
- Reused runtime ensure state across SQL load and RAW ingestion paths  
- Kept load-run-log event granularity unchanged: dataset-level and orchestration-level log rows are still written explicitly

#### RAW Ingestion Runtime Path

- Reused the active target execution engine in RAW ingestion where available  
- Propagated runtime ensure state through relational, file and REST RAW ingestion paths  
- Removed redundant RAW truncate/delete execution after successful `DROP TABLE` and `CREATE TABLE` rebuilds  
- Kept RAW rebuild semantics unchanged: RAW landing tables are still rebuilt deterministically before loading  
- Avoided REST cursor snapshot reads and writes when no cursor state is configured  
- Kept REST cursor snapshots available for explicit cursor-based ingestion configurations

---

### 🔒 Governance & Determinism

- Load SQL semantics remain unchanged  
- SQL rendering remains dialect-owned  
- Runtime code only coordinates execution state and provisioning scope  
- Physical schema guards remain active  
- Execution snapshots and load-run logs remain deterministic audit artifacts  
- Reference Integrity Review and Controlled Reference Completion semantics remain unchanged

---

### 🧪 Quality & Stability

- Verified Databricks `schema:raw` execution with significantly reduced runtime overhead  
- Verified Databricks full controlled execution successfully after load runner hardening  
- Verified `meta.load_run_log` completeness and plausibility after optimized runs  
- Verified cross-platform controlled execution across supported platforms  
- Added regression coverage for Databricks connection reuse  
- Added regression coverage for batch-level schema and log ensure deduplication  
- Added regression coverage for RAW ingestion runtime-state propagation  
- Added regression coverage for REST cursor snapshot guarding  
- Added regression coverage for RAW rebuild behavior without redundant truncate/delete

---

### 🛠️ Fixed

- Fixed excessive Databricks connection churn during full execution  
- Fixed repeated load-run-log provisioning during multi-dataset execution  
- Fixed repeated schema provisioning calls across SQL and RAW ingestion paths  
- Fixed redundant RAW `DELETE FROM` / truncate execution after table rebuild  
- Fixed unnecessary REST cursor snapshot persistence for non-cursor REST ingestion  
- Fixed compatibility gaps in ingestion unit tests caused by runtime-state optimization hooks

---

### ⬆️ Upgrade Notes

- No metadata database migration is required.  
- Existing metadata, references, controlled reference settings and execution artifacts remain compatible.  
- Databricks users should see fewer SQL Warehouse queries during full execution and RAW ingestion runs.

---

## [2.12.0] - 2026-07-06

This release adds **Controlled Reference Completion**:  
Default Member Fallback for modeled rawcore TargetDatasetReferences.

Controlled Reference Members can now keep modeled relationships joinable not only by creating inferred parent members for complete missing parent keys, but also by mapping still-unresolved child reference keys to the referenced default member hen explicitly enabled.

Reference Integrity Review remains read-only and diagnostic.  
Default Member Fallback is execution-owned and runs only during controlled load execution.

---

### ✨ Added

#### Default Member Fallback

- Added `default_member_fallback_enabled` on TargetDatasetReference  
- Added explicit Default Member Fallback for still-unresolved child reference keys  
- Added fallback behavior for null, empty, blank and incomplete child reference components when no matching parent row exists  
- Added fallback handling for complete missing parent references when inferred members are not enabled  
- Added automatic fallback enablement when `inferred_members_enabled` is switched on  
- Added migration behavior to enable fallback for existing references where inferred members were already enabled  
- Added tests for default fallback SQL rendering, toggle behavior and controlled execution ordering  
- Added reference-parent execution dependencies for controlled references so parent datasets are scheduled before child loads when inferred members or fallback handling is enabled

---

### 🔄 Improved

#### Controlled Reference Completion

- Clarified the separation between inferred members and Default Member Fallback  
- Kept inferred members responsible for complete child reference values with missing parent rows  
- Kept Default Member Fallback responsible for child reference keys that remain unresolved after real and inferred parents have been considered  
- Preserved user control: fallback can be enabled independently and disabled after inferred members enabled it as a modeling default  
- Kept reference-parent readiness as an execution dependency rather than semantic lineage, so orchestration order is strengthened without changing relationship meaning  
- Kept business-invalid but technically complete values out of runtime interpretation and reserved them for future quality checks

---

### 🔒 Governance & Determinism

- Reference Integrity Review remains read-only, on-demand and bounded  
- Default Member Fallback does not create parent rows  
- Real parent rows and inferred parent rows win before fallback is applied  
- Runtime resolution follows a deterministic priority: real parent, inferred parent, default member, unresolved  
- SQL rendering remains dialect-owned; load/runtime code provides semantic ingredients only

---

### 🧪 Quality & Stability

- Verified unit tests for Controlled Reference Members and Default Member Fallback  
- Verified the UI toggle behavior for `default_member_fallback_enabled`  
- Verified that enabling inferred members activates fallback as a modeling default  
- Verified that enabling fallback alone does not enable inferred members  
- Verified controlled reference parent ordering in Architecture Control execution preview  
- Recommended cross-backend execution validation across supported target platforms

---

### 🛠️ Fixed

- Fixed MSSQL and Fabric Warehouse Default Member Fallback update rendering by using dialect-specific T-SQL update shape  
- Fixed BigQuery idempotent artificial-member inserts by rendering synthetic single-row selects with an explicit source when predicates are required  
- Fixed BigQuery artificial-member inserts by rendering typed NULL placeholders for nullable inferred/default member attributes  

---

### ⬆️ Upgrade Notes

- Added a metadata database migration for `TargetDatasetReference.default_member_fallback_enabled`.  
- Run `python manage.py migrate` after upgrading.  
- Existing references with `inferred_members_enabled=True` are migrated to `default_member_fallback_enabled=True`.

---

## [2.11.0] - 2026-07-04

This release adds **Controlled Reference Members**:  
deterministic default and inferred member handling for modeled rawcore references.

Reference Integrity Review remains read-only and diagnostic.  
Controlled Reference Members extend the runtime side: when a modeled reference explicitly enables inferred members, child dataset loads can create missing parent members in the referenced rawcore dataset.

---

### ✨ Added

#### Controlled Reference Members

- Added controlled default member handling for rawcore reference datasets  
- Added deterministic inferred member creation for explicitly enabled TargetDatasetReferences  
- Added child-load-driven inferred member execution semantics  
- Added marker-column behavior for `inferred_member` and `default_member` system columns  
- Added typed sentinel handling for not-null artificial member attributes  
- Added readable artificial member labels for string attributes: `(Default)` and `(Inferred)`  
- Added idempotent runtime behavior so repeated child loads do not create duplicate inferred members  
- Added tests for controlled reference member SQL rendering and runtime contracts  

#### Airflow Example Documentation

- Added documented local Airflow login credentials  
- Added guidance for resetting the local Airflow admin password when the metadata volume already exists  
- Added guidance for local file source paths when running the Airflow example in Docker  
- Added local line-ending guard guidance for the Airflow example entrypoint  

---

### 🔄 Improved

#### Reference Integrity Runtime Boundary

- Clarified that Reference Integrity Review is diagnostic and never mutates data  
- Clarified that Controlled Reference Members are created only by load execution  
- Clarified that inferred members are created during child dataset loads, not parent dataset loads  
- Clarified that parent full loads can replace inferred members with real source-backed parent rows  
- Kept inferred member creation opt-in per modeled TargetDatasetReference  

#### Architecture Control and Platform Validation

- Improved scope-aware physical baseline discovery so selected schema scopes do not query unrelated schemas unnecessarily  
- Improved architecture artifact paths to include target-system awareness  
- Improved approval artifact creation UX with visible running feedback for longer-running backends  
- Improved schema-evolution rebuild handling for type changes and newly introduced controlled member columns  
- Improved historized companion table provisioning before base loads  

---

### 🛠️ Fixed

#### Cross-Dialect Execution Hardening

- Fixed Postgres full-refresh table rebuilds blocked by managed dependent views  
- Fixed Postgres historized companion table provisioning for missing `_hist` relations  
- Fixed BigQuery incompatible type evolution by routing unsupported changes through deterministic rebuilds  
- Fixed BigQuery idempotent `ADD COLUMN` behavior for repeated hist companion synchronization  
- Fixed idempotent rename handling when migration actions have already been applied physically  
- Fixed Fabric Warehouse drop-table dialect contract compatibility for rebuild paths  
- Fixed Fabric Warehouse rebuild backfill behavior for newly added columns without source columns  
- Fixed Airflow example startup on Windows by guarding against CRLF entrypoint line endings  
- Fixed Airflow example dependency coverage for generic elevata runtime imports  

---

### 🔒 Governance & Determinism

- Controlled Reference Members are deterministic runtime artifacts, not AI-based inference  
- Reference Integrity Review remains read-only, on-demand and bounded  
- Inferred member creation requires an explicit modeled reference opt-in  
- Inferred member creation is limited to controlled rawcore reference semantics  
- Default members and inferred members are marked explicitly through system-managed columns  
- Parent data remains authoritative: normal parent loads can replace artificial members with real source-backed rows  
- SQL rendering remains dialect-owned; load/runtime code provides semantic ingredients only  

---

### 🧪 Quality & Stability

- Added and updated controlled reference member tests  
- Verified runtime behavior for default members and inferred members  
- Verified idempotent inferred member behavior across repeated executions  
- Verified parent reload behavior replacing inferred members with real parent data  
- Verified supported target backends across DuckDB, MSSQL, Postgres, BigQuery, Databricks and Fabric Warehouse paths  
- Verified Airflow example startup and DAG orchestration behavior  
- Kept deferred topics out of this release: Databricks batch logging, schema-scope-only execution and broader Airflow local-data mounting automation  

---

## [2.10.0] - 2026-06-20

This release adds **Reference Integrity Review**:  
a read-only, on-demand review of modeled outgoing references against loaded target data.

The review helps users identify missing parent examples for modeled TargetDatasetReferences directly from Catalog Detail.  
It stays bounded, deterministic and dialect-owned, and does not mutate metadata, execute loads, persist review history or create inferred members.

---

### ✨ Added

#### Reference Integrity Review

- Added read-only Reference Integrity Review service for TargetDataset scopes  
- Added support for modeled outgoing TargetDatasetReferences  
- Added missing parent example detection against loaded target data  
- Added bounded example limit for interactive review output  
- Added null-safe child-key behavior by checking complete non-null child key combinations  
- Added dialect-owned SQL rendering primitive for Reference Integrity Review queries  
- Added T-SQL TOP rendering for MSSQL and Fabric Warehouse  
- Added Catalog Detail HTMX panel for on-demand review execution  
- Added visibility guard so the Reference Integrity panel appears only for datasets with outgoing references

---

### 🔄 Improved

#### Catalog Detail UX

- Kept Reference Integrity Review out of the initial page load to avoid automatic target-data queries  
- Kept datasets without outgoing references visually clean by hiding the review panel  
- Clarified that returned missing parent examples are proven findings, not statistical samples  
- Rendered review results inline inside Catalog Detail without adding a separate workflow  
- Kept unavailable runtime checks contained inside the review panel

#### Documentation

- Added Reference Integrity documentation  
- Updated Architecture Catalog documentation with Catalog Detail review behavior  
- Updated Architecture Overview with Reference Integrity positioning in the Catalog layer  
- Updated documentation index and navigation  
- Updated README Catalog summary  
- Updated CHANGELOG with v2.10.0 release notes

---

### 🔒 Governance & Determinism

- Reference Integrity Review is read-only  
- Reference Integrity Review runs only on demand  
- Reference Integrity Review does not mutate metadata  
- Reference Integrity Review does not create or change TargetDatasetReferences  
- Reference Integrity Review does not execute loads  
- Reference Integrity Review does not create approvals or check approvals  
- Reference Integrity Review does not persist review history  
- Reference Integrity Review does not create inferred members  
- Reference Integrity Review does not introduce AI-based inference  
- Reference Integrity Review does not add database models or migrations  
- SQL shape remains owned by dialect files, not by Catalog or service code

---

### 🧪 Quality & Stability

- Added tests for service-level Reference Integrity Review behavior  
- Added tests for missing parent example detection  
- Added tests for no-reference not-applicable behavior  
- Added tests for incomplete reference metadata handling  
- Added tests proving the service delegates SQL rendering to the dialect  
- Added dialect tests for default LIMIT rendering  
- Added dialect tests for MSSQL and Fabric Warehouse TOP rendering  
- Added Catalog view tests for HTMX review rendering  
- Added Catalog detail context tests for outgoing reference visibility  
- Verified Catalog Detail UI behavior for datasets with and without outgoing references
 
---

## [2.9.0] - 2026-06-15

This release adds **Source Metadata Import Review**:  
a compact, deterministic import report for source metadata onboarding.

The report helps users understand what a metadata import actually did.  
It separates created, changed, unchanged and removed columns, surfaces detected primary key columns, and highlights skipped datasets or unresolved review points without changing the existing import workflow.

---

### ✨ Added

#### Source Metadata Import Review

- Added deterministic Source Metadata Import Report structures for import runs  
- Added dataset-level import review summaries for processed and skipped datasets  
- Added column-level import outcomes for:  
    - created  
    - changed  
    - unchanged  
    - removed  
- Added primary-key detection visibility in import results  
- Added needs-review indicators for skipped datasets and unresolved metadata decisions  
- Added compact import result UI with expandable dataset and column outcome details

---

### 🔄 Improved

#### Metadata Import UX

- Replaced ambiguous updated/refreshed wording with explicit changed and unchanged outcomes  
- Improved user confidence by distinguishing real metadata changes from checked-but-unchanged columns  
- Kept legacy import summary counters compatible for existing callers  
- Added structured report output for SQLAlchemy-backed, file-based and REST-oriented metadata import paths  
- Improved import result rendering inside list and detail contexts with stable left-aligned report content

#### Documentation

- Added Source Metadata Import Review documentation  
- Updated Source Backends documentation with import review positioning  
- Updated Architecture Overview with import review in the metadata ingestion layer  
- Updated README workflow and source ingestion summary  
- Updated CHANGELOG with v2.9.0 release notes

---

### 🔒 Governance & Determinism

- Source Metadata Import Review is deterministic  
- Source Metadata Import Review does not introduce AI-based inference  
- Source Metadata Import Review does not create a new import wizard or workflow  
- Source Metadata Import Review does not persist import history  
- Source Metadata Import Review does not add database models or migrations  
- Source Metadata Import Review does not change existing source import semantics  
- Existing metadata import behavior remains authoritative for actual SourceColumn mutations

---

### 🧪 Quality & Stability

- Added tests for Source Metadata Import Report serialization  
- Added tests for legacy import summary compatibility  
- Added tests for file import report integration  
- Added tests for skipped dataset reporting  
- Added tests for created, changed, unchanged and removed column outcomes  
- Added tests for primary-key detection visibility  
- Verified SourceDataset and system-level import result rendering in the UI
 
---

## [2.8.0] - 2026-06-10

This release adds **Architecture Review Briefing**:  
a compact, deterministic reviewer guidance panel inside Architecture Control.

The briefing helps reviewers understand the selected architecture scope before approval or execution.  
It summarizes review state, change volume, policy attention, destructive or blocking signals,  
execution readiness and suggested reviewer focus without replacing Architecture Change Reports,  
Approval Artifacts or Execution Preview.

---

### ✨ Added

#### Architecture Review Briefing

- Added deterministic Architecture Review Briefing service for Architecture Control scopes  
- Added compact briefing sections for:  
    - scope summary  
    - review state  
    - change summary  
    - policy attention  
    - destructive and blocking attention  
    - execution readiness  
    - suggested reviewer focus  
- Added support for all-dataset, schema and TargetDataset Architecture Control scopes  
- Added execution-preview awareness for dependency mode, gate state and execution step count  
- Added compact Architecture Control UI panel with attention badges and on-demand detail expansion  
- Added reviewer-focus guidance derived from existing report, review status and execution preview signals

---

### 🔄 Improved

#### Architecture Control Review UX

- Improved Architecture Control readability by surfacing the most important review signals near the selected scope  
- Kept detailed briefing sections collapsed by default to avoid duplicating existing Review Status, Report and Execution Preview details  
- Kept suggested reviewer focus visible because it is the decision-oriented value of the briefing  
- Kept the briefing inside the existing Architecture Control page instead of adding a separate workflow  
- Added defensive view integration so an unavailable briefing does not break Architecture Control rendering

#### Documentation

- Updated Architecture Control Plane documentation with Architecture Review Briefing behavior  
- Updated Architecture Overview with Review Briefing in the Architecture Control runtime flow  
- Updated documentation index with Review Briefing positioning  
- Updated README Architecture Control summary with compact reviewer guidance  
- Updated CHANGELOG with v2.8.0 release notes

---

### 🔒 Governance & Determinism

- Architecture Review Briefing is read-only  
- Architecture Review Briefing does not mutate metadata  
- Architecture Review Briefing does not create Approval Artifacts  
- Architecture Review Briefing does not run approval checks  
- Architecture Review Briefing does not execute loads  
- Architecture Review Briefing does not change approval or execution logic  
- Architecture Review Briefing does not introduce AI-based inference  
- Architecture Review Briefing does not add database models or migrations  
- Architecture Change Reports, Approval Artifacts, Execution Preview and Architecture Execution Records remain authoritative artifacts

---

### 🧪 Quality & Stability

- Added tests for no-change Architecture Control scopes  
- Added tests for pending review briefing state  
- Added tests for approved matching changes  
- Added tests for blocked policy attention  
- Added tests for destructive migration attention  
- Added tests for approval drift reviewer focus  
- Added tests for TargetDataset, schema and all-dataset scope summaries  
- Added tests for read-only service behavior  
- Added tests for Architecture Control view briefing context  
- Added regression coverage for optional briefing rendering with lightweight view test doubles  
- Verified compact briefing display and expandable detail sections in the UI
 
---

## [2.7.0] - 2026-06-04

This release adds **Metadata Naming Guidance**:  
deterministic, project-specific naming assistance for TargetColumn modeling.

Naming Guidance helps modelers reuse already established column naming decisions directly while editing columns.  
It learns from existing metadata mappings without AI, without a global dictionary and without enforcing rules.

---

### ✨ Added

#### Metadata Naming Guidance

- Added deterministic Naming Guidance service for TargetColumn modeling  
- Added guidance states for:  
    - new  
    - suggested  
    - conflict  
- Added usage counts for known target names  
- Added transparent example datasets behind each known target name  
- Added dominant-name detection for clear naming patterns  
- Added TargetColumn inline rename integration  
- Added one-click recommendation button that applies the recommended column name through the existing rename flow  
- Added advisory guidance display for both valid rename previews and validation feedback

---

### 🔄 Improved

#### TargetColumn Modeling UX

- Improved TargetColumn rename workflow with immediate, context-aware naming suggestions  
- Reused existing HTMX rename preview instead of adding a separate workflow  
- Kept recommendation application aligned with existing validation, collision checks, audit fields and former-name handling  
- Reduced manual lookup effort when standardizing cryptic source-system field names such as SAP-style technical columns  
- Kept guidance compact by hiding empty new-state guidance in the UI

#### Guidance Scope

- Naming Guidance now uses the immediate input-column name for the current modeling step  
- Direct source inputs use the SourceColumn name  
- Upstream target inputs use the immediate upstream TargetColumn name  
- Guidance is scoped to rawcore and bizcore technical naming decisions  
- Serving-layer friendly names are excluded from technical naming suggestions  
- Historized rawcore datasets are excluded because they are synchronized from their base datasets  
- Ambiguous multi-input column cases are excluded from recommendation evidence

---

### 🔒 Governance & Determinism

- Naming Guidance is advisory only  
- Naming Guidance does not enforce column names  
- Naming Guidance does not mutate metadata while building suggestions  
- Naming Guidance does not introduce AI-based inference  
- Naming Guidance does not use a global dictionary or glossary workflow  
- Naming Guidance does not add new database models or migrations  
- Existing TargetColumn rename validation remains authoritative  
- Recommendations are derived transparently from existing TargetColumnInput metadata

---

### 🧪 Quality & Stability

- Added tests for empty guidance  
- Added tests for single known naming usage  
- Added tests for conflicting known target names  
- Added tests for dominant naming usage  
- Added tests for immediate upstream input-name behavior  
- Added tests for excluding current TargetColumn usage  
- Added tests for excluding historized datasets  
- Added tests for excluding serving-layer friendly names  
- Added tests for excluding ambiguous multi-input evidence  
- Added tests for read-only service behavior  
- Added tests for inline UI guidance context  
- Verified TargetColumn rename preview, recommendation button and existing apply/cancel flow in the UI

---

## [2.6.0] - 2026-06-04

This release extends the **Architecture Catalog** with **Architecture Catalog Portfolio**:  
a read-only executive lens across metadata-defined executable architecture.

The Portfolio summarizes architecture posture across readiness, ownership, contracts, health,  
review state, execution evidence and layer distribution without becoming a second Insights page  
or an Architecture Control workflow.

---

### ✨ Added

#### Architecture Catalog Portfolio

- Added dedicated Architecture Catalog Portfolio page  
- Added portfolio-level KPI cards for:  
    - active datasets  
    - ownership coverage  
    - contract coverage  
    - metadata health clearance  
    - Architecture Control review clearance  
    - Architecture Execution Record evidence coverage  
- Added Data Product readiness distribution to the Portfolio page  
- Added Portfolio attention areas for aggregated governance and quality posture  
- Added layer portfolio overview with ownership, contract, health, execution evidence and custom query signals  
- Added drill-down links from actionable Portfolio KPIs to filtered Catalog worklists  
- Added drill-down links from layer rows to filtered Catalog layer views  
- Added clickable Portfolio attention areas for actionable worklists  
- Added full Catalog reset link for Portfolio worklists and other active Catalog filters  
- Added direct Portfolio navigation across Catalog, Data Products, Insights, Map and Catalog Detail pages

#### Catalog Worklist Filters

- Added Portfolio-oriented Catalog signal filters for:  
    - missing ownership  
    - missing contract columns  
    - metadata health attention  
    - Architecture Control review attention  
    - missing Architecture Execution Record evidence  
    - inactive datasets with active downstream consumers  
- Added active filter context for Catalog worklist views  
- Added full Catalog reset handling for schema and signal-driven filtered Catalog views

---

### 🔄 Improved

#### Architecture Catalog Navigation

- Improved Catalog-to-Portfolio navigation consistency across Catalog lenses  
- Kept Portfolio actions as filtered read-only worklists instead of operational forms  
- Kept completed KPI cards non-actionable to avoid empty drill-downs  
- Improved Portfolio metric readability and removed redundant general navigation buttons  
- Improved Portfolio rendering compatibility with editor HTML validation  
- Optimized Portfolio review-state aggregation by reusing shared Architecture Control review context

#### Documentation

- Added Architecture Catalog Portfolio documentation  
- Updated Architecture Catalog documentation with Portfolio positioning and worklist drill-downs  
- Updated Architecture Catalog Data Products documentation with Portfolio relationship  
- Updated documentation index with Architecture Catalog Portfolio  
- Updated README Architecture Catalog summary with Portfolio posture and worklist visibility  
- Updated CHANGELOG with v2.6.0 release notes

---

### 🔒 Governance & Determinism

- Architecture Catalog Portfolio remains read-only  
- Portfolio does not mutate metadata  
- Portfolio does not create Approval Artifacts  
- Portfolio does not run approval checks  
- Portfolio does not execute loads  
- Portfolio drill-downs use existing Catalog, Data Product and Architecture Control boundaries  
- Architecture Control remains responsible for approval state, execution preview, controlled execution,  
execution records, execution history and retention workflows

---

### 🧪 Quality & Stability

- Added tests for Architecture Catalog Portfolio context construction  
- Added tests for Portfolio metric aggregation  
- Added tests for Data Product readiness distribution inside Portfolio  
- Added tests for layer portfolio summaries and drill-down URLs  
- Added tests for Portfolio Catalog signal worklist filters  
- Added tests for active Catalog filter reset context  
- Added tests for Architecture Catalog Portfolio view rendering  
- Verified Portfolio, Catalog worklists, Data Products, Insights, Map and Catalog Detail navigation in the UI  
- Verified Portfolio page load performance after shared review-context optimization

---

## [2.5.0] - 2026-06-02

This release extends the **Architecture Catalog** with **Catalog Data Products**:  
a read-only consumer-readiness perspective for serving-layer datasets.

The Catalog now connects discoverable architecture with trusted consumption by showing which serving assets  
have the ownership, health, lineage, contracts, review state and execution evidence needed for responsible use.

---

### ✨ Added

#### Architecture Catalog Data Products

- Added dedicated Architecture Catalog Data Products page  
- Added serving-layer Data Product candidate selection  
- Added transparent consumer-readiness groups:  
    - Consumption-ready  
    - Review recommended  
    - Not consumption-ready  
- Added Data Product cards with dataset key, layer, description and readiness state  
- Added ownership, contract column, upstream, downstream, health and query logic summaries  
- Added Architecture Control review state summary per Data Product  
- Added latest Architecture Execution Record evidence summary per Data Product  
- Added expandable readiness signals for each Data Product  
- Added filters for search, consumer layer, readiness group and lifecycle status  
- Added direct links from Data Product cards to Catalog detail, lineage, query contract and Architecture Control

#### Catalog Detail Consumer Readiness

- Added dataset-specific Consumer Readiness card to Catalog detail pages  
- Added readiness signal summaries for selected TargetDataset scopes  
- Added non-consumer layer explanations for datasets outside the serving layer  
- Added direct navigation between Catalog Detail and Catalog Data Products

---

### 🔄 Improved

#### Architecture Catalog Navigation

- Added direct navigation from Architecture Catalog to Catalog Data Products  
- Added direct navigation from Catalog Insights to Catalog Data Products  
- Added direct navigation from Catalog Map to Catalog Data Products  
- Added explicit Catalog and Back navigation on Catalog Detail pages  
- Improved Data Product card action labels for clearer dataset-level navigation  
- Kept Data Products as a Catalog perspective instead of a separate workflow

#### Documentation

- Added Architecture Catalog Data Products documentation  
- Updated Architecture Catalog documentation with Data Product readiness  
- Updated Architecture Overview with consumer-readiness positioning  
- Updated documentation index and MkDocs navigation  
- Updated README Architecture Catalog summary with Catalog Data Products  
- Updated Getting Started with Catalog Data Products entry point

---

### 🔒 Governance & Determinism

- Catalog Data Products derive readiness from existing architecture metadata  
- Readiness groups are transparent and signal-based rather than hidden scores  
- Serving remains the consumer-facing layer; bizcore remains the business logic implementation layer  
- Architecture Catalog remains read-only  
- Architecture Control remains responsible for approval, execution, execution records,  
execution history and retention workflows

---

### 🧪 Quality & Stability

- Added tests for Catalog Data Products context construction  
- Added tests for serving-layer candidate selection  
- Added tests for readiness group counts  
- Added tests for ownership, contract, lineage, review and execution evidence signals  
- Added tests for excluding bizcore datasets from the Data Products list  
- Added tests for Catalog Detail Consumer Readiness context  
- Added tests for Catalog Data Products view rendering  
- Verified Catalog Data Products, Catalog Detail, Lineage, Query Contract and Architecture Control navigation in the UI

---

## [2.4.0] - 2026-05-31

This release extends the **Architecture Catalog** with **Catalog Maps**:  
a read-only architecture lens across layers and direct TargetDataset dependencies.

The Catalog now shows not only which datasets exist and where architecture signals need attention,  
but also how metadata-defined architecture is structured across populated schemas and layer transitions.

---

### ✨ Added

#### Architecture Catalog Maps

- Added dedicated Architecture Catalog Map page  
- Added layer summary cards grouped by schema / layer  
- Added canonical layer ordering for raw, stage, rawcore, bizcore and serving  
- Added compact dataset examples per layer with Catalog detail and lineage links  
- Added expandable layer dataset lists for complete layer visibility  
- Added layer flow overview across populated architecture layers  
- Added direct dependency counts between adjacent populated layers  
- Added source-to-target layer dependency matrix  
- Added layer transition groups for direct TargetDataset dependencies  
- Added expandable transition examples with source, target and lineage links

---

### 🔄 Improved

#### Architecture Catalog Navigation

- Added direct navigation from Architecture Catalog to Catalog Map  
- Added direct navigation from Catalog Detail to Catalog Map  
- Added direct navigation between Catalog Map, Catalog Insights and Catalog workspace  
- Kept Catalog Map separate from Catalog Insights to preserve clear discovery responsibilities  
- Improved Catalog Map readability with compact cards, matrix layout and expandable details

#### Theme and Documentation Styling

- Centralized custom UI color values in the main elevata theme stylesheet  
- Replaced scattered custom color literals with theme variables  
- Separated the MkDocs Material documentation theme from the Django application theme  
- Renamed the documentation-specific theme file to make the styling boundary explicit  
- Preserved the visual appearance of the documentation while improving theme maintainability

#### Documentation

- Updated Architecture Catalog documentation with Catalog Maps  
- Updated Architecture Overview with Catalog Map positioning  
- Updated documentation index with Catalog Maps  
- Updated README Architecture Catalog summary with layer map and dependency matrix visibility

---

### 🔒 Governance & Determinism

- Architecture Catalog Maps remain read-only  
- Catalog Maps do not mutate metadata  
- Catalog Maps do not create Approval Artifacts  
- Catalog Maps do not run approval checks  
- Catalog Maps do not execute loads  
- Catalog Maps use direct TargetDataset dependencies without replacing dedicated lineage views  
- Architecture Control remains responsible for approval, execution, execution records,  
execution history and retention workflows

---

### 🧪 Quality & Stability

- Added tests for Catalog Map context construction  
- Added tests for layer summary grouping and layer ordering  
- Added tests for layer flow overview construction  
- Added tests for dependency matrix counts  
- Added tests for collapsed and expanded layer dataset handling  
- Added tests for collapsed and expanded transition example handling  
- Added tests for Catalog Map view rendering and navigation links  
- Verified Catalog Map, Catalog, Catalog Insights, Catalog Detail and Lineage navigation in the UI  
- Verified the documentation theme separation with MkDocs rendering

---

## [2.3.0] - 2026-05-30

This release extends the **Architecture Catalog** with **Catalog Insights**:  
read-only architecture quality and governance signals for metadata-defined executable architecture.

The Catalog now highlights where ownership, metadata health, lineage usage, review state  
and execution evidence need attention without turning discovery into editing or execution.

---

### ✨ Added

#### Architecture Catalog Insights

- Added dedicated Architecture Catalog Insights page  
- Added read-only insight cards for:  
    - datasets without assigned ownership  
    - datasets with metadata health issues  
    - datasets with metadata health warnings  
    - datasets with custom query logic  
    - datasets without downstream consumers  
    - inactive datasets with downstream consumers  
    - datasets without Architecture Execution Record evidence  
- Added expandable insight card lists for complete dataset visibility  
- Added direct links from insight items to Catalog detail pages

#### Catalog Detail Insight Signals

- Added dataset-specific Catalog insight signals to Catalog detail pages  
- Added signals for missing ownership, metadata health findings, custom query logic,  
missing downstream consumers, inactive consumer relationships and missing execution evidence  
- Added relevant Architecture Control review states as dataset-specific Catalog detail signals  
- Added read-only Architecture Control review status summary on Catalog detail pages  
- Added review state, review message, report fingerprint, change indicator and policy status  
to Catalog detail context  
- Added direct Catalog detail link to the selected Architecture Control scope

---

### 🔄 Improved

#### Architecture Catalog Navigation

- Added direct navigation from Architecture Catalog to Catalog Insights  
- Added direct navigation from Catalog Detail to Catalog Insights  
- Improved Catalog Detail action button ordering  
- Improved expanded insight list labels with clear show/collapse behavior  
- Kept review status evaluation off the main Catalog list to preserve lightweight discovery

#### Documentation

- Updated Architecture Catalog documentation with Catalog Insights, dataset-specific insight signals  
and review status summaries  
- Updated Architecture Overview with Catalog Insights positioning  
- Updated README Architecture Catalog summary with quality and governance signals

---

### 🔒 Governance & Determinism

- Architecture Catalog Insights remain read-only  
- Catalog Insights do not mutate metadata  
- Catalog Insights do not create Approval Artifacts  
- Catalog Insights do not run approval checks  
- Catalog Insights do not execute loads  
- Catalog Insights do not delete execution records  
- Architecture Control remains responsible for approval, execution, execution records,  
execution history and retention workflows  
- Review status is surfaced in Catalog detail context without moving Architecture Control  
responsibilities into the Catalog

---

### 🧪 Quality & Stability

- Added tests for Catalog Insights context construction  
- Added tests for ownership, health, query logic and execution evidence signal grouping  
- Added tests for collapsed and expanded insight item handling  
- Added tests for Catalog Insights view rendering  
- Added tests for Catalog Detail dataset-specific insight signals  
- Added tests for Catalog Detail review status summaries  
- Added tests for Catalog Detail navigation additions  
- Verified Catalog, Insights page, Catalog Detail, Review Status, Architecture Control links  
and expandable insight lists in the UI

---

## [2.2.0] - 2026-05-29

This release introduces the **Architecture Catalog** as a read-only discovery layer  
for metadata-defined executable architecture.

The Catalog makes architecture easier to find, inspect and navigate without turning discovery  
into editing or execution.

---

### ✨ Added

#### Architecture Catalog

- Added central Architecture Catalog workspace to the main navigation  
- Added read-only TargetDataset discovery with search and filters for:  
    - dataset key and name  
    - schema / layer  
    - owner  
    - active status  
    - system-managed status  
    - materialization type  
    - incremental strategy  
    - query logic  
- Added compact Catalog dataset summaries with:  
    - dataset key and description  
    - architecture layer  
    - effective materialization type  
    - incremental strategy  
    - ownership  
    - upstream and downstream counts  
    - metadata health  
    - query logic  
    - direct links to Details, Lineage, Query Contract and Architecture Control  
- Added Architecture Catalog detail view for TargetDataset scopes  
- Added Catalog detail cards for architecture summary, ownership, health and execution evidence  
- Added Catalog detail upstream input and downstream consumer sections  
- Added Catalog detail column contract table  
- Added latest Architecture Execution Record summary on Catalog detail pages  
- Added direct link from Catalog detail to Architecture Control execution history  

---

### 🔄 Improved

#### Architecture Navigation

- Added context-aware back navigation across Catalog, Details, Lineage, Query Contract and Architecture Control  
- Kept Catalog navigation read-only and separate from execution actions  
- Improved button group consistency in Catalog action links  
- Added Query Contract back navigation for Catalog-driven workflows  

#### Documentation

- Added Architecture Catalog documentation  
- Added Architecture Catalog to documentation index and MkDocs navigation  
- Updated README with a compact Architecture Catalog summary  
- Updated Architecture Overview with Architecture Catalog positioning  
- Updated Architecture Control Plane documentation with Catalog boundary semantics  
- Updated Getting Started with Architecture Catalog UI entry point  
- Updated Platform Strategy with Architecture Catalog as discovery layer for the Architecture Runtime contract  

---

### 🔒 Governance & Determinism

- Architecture Catalog does not mutate metadata  
- Architecture Catalog does not execute loads  
- Architecture Control remains responsible for approval, execution, execution history and retention workflows  
- Latest execution evidence references do not change stored Architecture Execution Record payloads  
- Catalog views preserve the separation between discovery, control and execution  

---

### 🧪 Quality & Stability

- Added tests for Architecture Catalog context construction and filtering  
- Added tests for custom query logic filtering  
- Added tests for Catalog detail context construction  
- Added tests for Catalog detail execution evidence summary  
- Added view tests for Catalog workspace and Catalog detail rendering  
- Verified Catalog, Detail, Lineage, Query Contract and Architecture Control navigation in the UI  

---

## [2.1.0] - 2026-05-27

This release makes Architecture Execution Records operable from Architecture Control.

Controlled UI executions are retained as deterministic audit artifacts and can be reviewed, filtered,  
downloaded and governed through retention cleanup without changing the controlled execution path.

---

### ✨ Added

#### Architecture Execution History

- Added Architecture Execution Record history to Architecture Control  
- Added scope-aware history filtering for the selected Architecture Control scope  
- Added option to inspect records across all scopes  
- Added history filters for execution status, dependency mode and execution date range  
- Added stored execution record summaries with execution identifier, timestamps, duration,  
status, scope, dependency mode and fingerprint references  
- Added Architecture Execution Record detail view  
- Added Architecture Execution Record JSON download  
- Added retention cleanup for stored execution records older than selected retention windows

---

### 🔄 Improved

#### Architecture Control Workflow

- Extended Architecture Control from last-result inspection to persisted execution history inspection  
- Kept execution history read-only except for explicit retention cleanup  
- Kept controlled execution, approval checks and Architecture Guard enforcement unchanged  
- Preserved Architecture Execution Records as compact file-backed audit artifacts

#### Documentation

- Updated Architecture Control Plane documentation with execution history and retention behavior  
- Updated Load Execution Architecture with Architecture Execution Record history semantics  
- Updated Determinism & Execution Semantics with history and retention fingerprint behavior  
- Updated README Architecture Control summary

---

### 🔒 Governance & Determinism

- Architecture Execution Record fingerprints remain derived from canonical record payloads  
- History filtering and detail rendering do not change stored execution record payloads  
- Retention cleanup removes stored execution record artifacts only  
- Approval Artifacts, Architecture State artifacts, load run logs and load run snapshots  
are not affected by execution record retention

---

### 🧪 Quality & Stability

- Added tests for execution record loading, summary construction, filtering and retention cleanup  
- Added tests for Architecture Control history rendering  
- Added tests for execution record detail rendering and JSON download  
- Added tests for retention action messaging

---

## [2.0.0] - 2026-05-25

This major release introduces **Architecture Control** for controlled, gated and auditable  
execution of metadata-defined architecture from the UI.

Architecture review workflows now extend into execution: users can select controlled scopes,  
inspect the Execution Preview, verify approval readiness, run controlled loads, inspect captured  
output, and retain deterministic Architecture Execution Records.

The focus is closing the Architecture Runtime loop:

```text
Architecture State
  ↓
Architecture Change Report
  ↓
Architecture Approval Artifact
  ↓
Execution Preview
  ↓
Controlled Execution
  ↓
Architecture Execution Record
```

---

### ✨ Added

#### Architecture Control UI

- Added a central Architecture Control workspace to the main navigation  
- Added settings-driven support for non-model main menu entries  
- Added scope-aware Architecture Control for:  
    - all active target datasets  
    - schema scopes  
    - TargetDataset scopes  
    - TargetDataset scopes with target-only execution  
- Kept TargetDataset-level Architecture Control as a contextual deep link  
- Added guided scope selection with automatic TargetDataset and schema context handling  
- Added UI controls for dependency mode selection where applicable  
- Added full-scope visibility for selected roots and execution order through expandable sections

#### Execution Preview

- Added Architecture Control Execution Preview for selected scopes  
- Added root dataset and execution-order inspection before execution  
- Added execution gate status for:  
    - ready  
    - ready without architecture changes  
    - pending approval  
    - blocked by policy  
- Added dependency mode visibility:  
    - `with_dependencies`  
    - `target_only`  
- Added deterministic preview fingerprints

#### Controlled Execution

- Added controlled UI execution for approved or no-change Architecture Control scopes  
- Added constrained `elevata_load --execute` invocation from Architecture Control  
- Added enforced Architecture Guard mode for UI-driven controlled execution  
- Added target-only execution for TargetDataset scopes  
- Added execution confirmation and in-page running feedback  
- Added captured command output and error output in the UI  
- Added expandable full captured output and error details  
- Added session-bound execution result display after redirect  
- Prevented stale execution results from appearing on unrelated or fresh Architecture Control page loads

#### Architecture Execution Records

- Added deterministic Architecture Execution Records for controlled Architecture Control executions  
- Added file-backed Architecture Execution Record store  
- Added configurable execution record directory via `ELEVATA_ARCH_EXECUTION_DIR`  
- Added execution record JSON payload with:  
    - execution identifier  
    - operator  
    - timestamps and duration  
    - execution status and message  
    - Architecture Control scope  
    - dependency mode  
    - report fingerprint  
    - approval identifier  
    - preview fingerprint  
    - command invocation metadata  
    - output and error tails  
    - output and error line counts  
    - deterministic record fingerprint  
- Added UI display of stored execution record path and fingerprint

#### Execution Output Usability

- Added command output tail display for controlled executions  
- Added expandable captured output and captured error sections  
- Added ANSI escape sequence cleanup for captured command output  
- Added show/hide labels for expandable details sections  
- Added clearer controlled execution failure messages with details retained in the execution result panel

---

### 🔄 Improved

#### Architecture Control Workflow

- Renamed the UI concept from Architecture Operations to Architecture Control  
- Promoted Architecture Control from TargetDataset-only workflow to a central scope-aware workspace  
- Preserved TargetDataset deep links for direct contextual entry  
- Improved scope handling to avoid accidental all-dataset execution when a TargetDataset is selected  
- Improved schema and TargetDataset selection behavior for clearer user expectations  
- Kept target-only execution restricted to TargetDataset scopes  
- Kept schema and all-dataset execution lineage-aware by default

#### Execution Semantics

- Treated no-change Architecture Control scopes as executable without requiring an Approval Artifact  
- Kept controlled execution blocked when reports contain blocking policy decisions  
- Kept controlled execution blocked when architecture changes require but do not have matching approval  
- Ensured UI-driven execution uses the same load runner and guardrails as CLI execution  
- Kept arbitrary diagnostic and debug flags CLI-only

#### Shadow Compare and Guard Diagnostics

- Refined schema-operation shadow compare for Full Refresh scopes  
- Suppressed non-actionable Full Refresh `ALTER_COLUMN` expectations  
- Restricted expected schema-operation comparison to materialization-relevant datasets  
- Improved shadow-compare output with comparable action counts and suppression counters

#### Documentation

- Updated Architecture Control Plane documentation for controlled execution and execution records  
- Updated Architecture Overview for the Architecture Control runtime flow  
- Updated Load Execution Architecture with Architecture Control execution semantics  
- Updated Schema Evolution documentation with controlled execution and audit records  
- Updated Determinism & Execution Semantics with Architecture Execution Record fingerprints  
- Updated Getting Started with Architecture Control workflow and execution record configuration  
- Updated Platform Strategy to reflect Architecture Runtime, Architecture Control and audit evidence  
- Updated README Architecture Control summary  
- Added `.env.example` entry for `ELEVATA_ARCH_EXECUTION_DIR`

---

### 🔒 Governance & Determinism

- Architecture Control execution remains gated by report state, approval matching and policy decisions  
- Controlled execution does not bypass preflight validation, materialization policy checks or Architecture Guard enforcement  
- Architecture Execution Records provide deterministic audit references for controlled UI executions  
- Execution Preview fingerprints include scope, dependency mode, report fingerprint, approval state and execution dataset set  
- Approval Artifacts remain bound to exact Architecture Change Report fingerprints  
- Target-only execution is explicit, visible and restricted to TargetDataset scopes  
- Full captured output remains inspectable in the UI while persisted execution records retain compact audit payloads

---

### 🧪 Quality & Stability

- Added tests for Architecture Execution Preview gate behavior and target-only execution  
- Added tests for controlled Architecture Control execution command construction  
- Added tests for controlled execution failure handling and Architecture Guard enforcement  
- Added tests for Architecture Execution Record creation, rendering and storage  
- Added tests for scope-aware menu configuration  
- Added tests for Architecture Control view execution feedback and session-bound result handling  
- Updated shadow-compare tests for Full Refresh suppression behavior  
- Verified controlled execution through the UI for TargetDataset and target-only scopes

---

## [1.9.0] - 2026-05-21

This release introduces the **Architecture Operations UI** for the Architecture Control Plane.

Architecture review workflows can now be operated directly from the TargetDataset Architecture Review page:  
reports can be generated, inspected, downloaded, approved, checked and refreshed from the UI.

The focus is making architecture review workflows actionable while keeping load execution protected by  
the load runner and materialization guardrails.

---

### ✨ Added

#### Architecture Operations UI

- Added an Architecture Operations panel to the TargetDataset Architecture Review page  
- Added UI action to show the scoped Architecture Change Report  
- Added UI action to download the scoped Architecture Change Report as deterministic JSON  
- Added UI action to create an Architecture Approval Artifact for the current report fingerprint  
- Added UI action to check the stored Approval Artifact against the current scoped report  
- Added UI action to refresh the Architecture Review Status  
- Added Django message feedback for approval creation and approval checks

#### Architecture Operations Service

- Added shared Architecture Operations service functions for TargetDataset-scoped artifact workflows  
- Added shared context construction for scoped Architecture Change Report, Review Status and Approval Store  
- Added guarded Approval Artifact creation from the current scoped report  
- Added stored Approval Artifact checks with explicit valid, missing, drift and invalid outcomes  
- Added deterministic report rendering paths for UI preview and JSON download

### 🔄 Improved

#### Architecture Review Workflow

- Replaced manual command guidance on the Architecture Review page with UI-driven artifact actions  
- Kept Approval Artifact creation disabled when the report has no changes, is blocked by policy,  
or already has a matching approval  
- Kept policy decisions authoritative: approval does not override blocked execution policy  
- Surfaced approval check results through standard UI messages  
- Added global message rendering for success, warning and error feedback

#### Documentation

- Documented the Architecture Operations UI in the Architecture Control Plane guide  
- Documented server-side artifact storage semantics for shared deployments  
- Clarified persistent storage requirements for `ELEVATA_ARCH_STATE_DIR` and `ELEVATA_ARCH_APPROVAL_DIR`  
- Updated README Architecture Control Plane summary with UI-operable review workflows

### 🔒 Governance & Determinism

- Architecture Operations UI actions operate on deterministic Architecture Control Plane artifacts  
- Report preview and JSON download use the scoped Architecture Change Report contract  
- Approval Artifacts remain bound to exact report fingerprints  
- Approval checks compare stored artifacts against the current scoped report  
- Load execution remains separated from Architecture Operations UI actions

### 🧪 Quality & Stability

- Added tests for Architecture Operations service context construction  
- Added tests for report rendering through Architecture Operations service functions  
- Added tests for guarded Approval Artifact creation  
- Added tests for approval check outcomes  
- Added tests for Architecture Operations UI view behavior and feedback messages

---

## [1.8.0] - 2026-05-19

This release introduces **Architecture Review Decisions** for the Architecture Control Plane.

Architecture Change Reports can now be approved as deterministic Approval Artifacts, verified against their  
original report fingerprint, and surfaced through a read-only Architecture Review Status UI.

The focus is closing the architecture review loop: planned architecture changes become reviewable,  
approvable, verifiable, and visible as stable artifacts.

---

### ✨ Added

#### Architecture Approval Artifacts

- Added deterministic Architecture Approval Artifacts for Architecture Change Reports  
- Added approval artifact fingerprints derived from canonical JSON payloads  
- Added stable approval identifiers derived from approval artifact fingerprints  
- Added approval report references containing:  
    - report fingerprint  
    - report scope  
    - report state  
    - report summary  
    - policy block status  
- Added review decision metadata:  
    - decision  
    - reviewer  
    - decision timestamp  
    - review note

#### Architecture Review Commands

- Added `elevata_approve` for creating Architecture Approval Artifacts  
- Added `elevata_approval_check` for verifying approval artifacts against Architecture Change Reports  
- Added `--store` support for storing approval artifacts by report fingerprint  
- Added configurable approval artifact directory via `ELEVATA_ARCH_APPROVAL_DIR`  
- Added fingerprint-only output for Approval Artifacts

#### Architecture Review Status UI

- Added read-only Architecture Review Status page for TargetDataset architecture scopes  
- Added visual review states for:  
    - approved and matching  
    - pending review  
    - approval drift  
    - blocked by policy  
    - no architecture changes  
    - invalid approval artifact  
- Added visible report fingerprint, approval identifier, approval fingerprint, policy status,  
  architecture scope, state fingerprints and change summary  
- Added TargetDataset navigation entry for Architecture Review Status

### 🔒 Governance & Determinism

- Approval artifacts bind review decisions to exact Architecture Change Report fingerprints  
- Approval checks fail when the artifact payload, approval identifier, report reference or review decision is invalid  
- Approval does not override policy decisions or load execution guardrails  
- The Architecture Control Plane remains read-only; load execution remains protected by preflight and materialization checks

### 🧪 Quality & Stability

- Added tests for Architecture Approval Artifact determinism  
- Added tests for approval artifact store behavior and fingerprint validation  
- Added tests for `elevata_approve --store`  
- Added tests for `elevata_approval_check`  
- Added tests for Architecture Review Status states

---

## [1.7.1] - 2026-05-18

This patch release hardens the **Architecture Control Plane** report contract by making scoped  
architecture reports precise, self-contained, and fingerprint-stable for review and CI workflows.

The focus is reliable scope semantics for deterministic architecture artifacts.

---

### 🔄 Improved

#### Architecture Control Plane

- Hardened scoped Architecture Change Reports so report payloads only contain  
  dataset changes, column changes, MigrationPlan actions, policy decisions and  
  summary counts that belong to the selected scope  
- Refined scope mode semantics:  
    - `elevata_plan --all` reports `all`  
    - schema-scoped and dataset-scoped reports report `scoped`  
    - scoped promotion reports expose the selected target dataset in the  
      embedded Architecture Change Report  
- Strengthened report fingerprints so scoped report fingerprints represent the  
  selected architecture scope precisely

### 📘 Documentation

- Documented Architecture Control Plane scope semantics for `all` and `scoped` 
  report modes  
- Clarified that `--schema` is optional for unique dataset names and useful for  
  explicit schema-scoped CI workflows  
- Added operational smoke checks for Architecture State, Architecture Change  
  Reports, Architecture Promotion Reports and no-change exit behavior

### 🧪 Quality & Stability

- Added tests for scoped report payload consistency  
- Added tests for `elevata_plan` scope mode behavior  
- Added tests for `elevata_promote` scoped target metadata

---

## [1.7.0] - 2026-05-16

This release introduces the **Architecture Control Plane** for deterministic architecture review, comparison,  
and promotion workflows.

Architecture changes can now be rendered as explicit, policy-aware reports before execution.  
Architecture State, Change Reports, and Promotion Reports expose stable fingerprints, making architecture   
intent reviewable, comparable, and CI-friendly.

The focus is controlled lifecycle management for executable architecture.

---

### ✨ Added

#### Architecture Control Plane

- Added deterministic Architecture Change Reports via `elevata_plan`  
- Added Architecture State export via `elevata_state`  
- Added Architecture Promotion Reports via `elevata_promote`  
- Added JSON and text rendering for architecture reports  
- Added deterministic fingerprints for:  
    - Architecture State  
    - Architecture Change Report  
    - Architecture Promotion Report  
- Added CI-oriented exit policies:  
    - `--fail-on-changes`  
    - `--fail-on-blocked`  
    - `--fail-on-destructive`  
- Added explicit baseline support for `elevata_plan` via `--previous-state`  
- Added configurable architecture state directory via `ELEVATA_ARCH_STATE_DIR`

#### Architecture State Artifacts

- Added public Architecture State file serialization and deserialization helpers  
- Added explicit Architecture State export for review, CI, and promotion workflows  
- Added fingerprint-only output for Architecture State inspection  
- Added controlled baseline handling for persisted runtime architecture state  

#### Shared Architecture Services

- Added shared architecture scope resolution for report and load paths  
- Added shared policy decision reporting for MigrationPlan actions  
- Added shared schema-operation shadow compare utilities  
- Added deterministic report rendering helpers for architecture and promotion reports

---

### 🔄 Improved

- `elevata_load` uses shared architecture scope resolution while preserving execution guard behavior  
- `elevata_load` uses shared shadow-compare utilities while preserving enforce-mode blocking semantics  
- Architecture state persistence keeps a stable runtime baseline while allowing explicit state artifact exports  
- Architecture report generation uses the same semantic path as execution:  
  Architecture State → Architecture Diff → MigrationPlan → Policy Decisions  
- README highlights Architecture Control Plane capabilities in a compact form  
- Documentation now describes Architecture State, Change Reports, Promotion Reports, CI exit policies,  
and deterministic fingerprints

---

### 🔒 Governance & Determinism

- Architecture changes can be reviewed as deterministic artifacts before execution  
- Promotion comparisons use stable Architecture State files as input artifacts  
- Destructive schema actions are surfaced through explicit policy decisions  
- Report fingerprints provide stable references for review, CI, and promotion workflows  
- Load execution remains protected by its own preflight and guard checks

---

### 🧪 Quality & Stability

- Added tests for Architecture Change Reports
- Added tests for Architecture Promotion Reports
- Added tests for Architecture State export and file roundtrips
- Added tests for report fingerprints and deterministic JSON output
- Added tests for scope resolution and `_hist` scope expansion
- Added tests for shared shadow-compare behavior
- Added CLI tests for `elevata_state`, `elevata_plan`, and `elevata_promote`
- Preserved Architecture Guard enforce-mode behavior in `elevata_load`

---

## [1.6.0] - 2026-05-14

This release completes the cutover to **Architecture-driven Materialization**.  
Schema evolution is now driven by Architecture State → Architecture Diff → MigrationPlan,  
and the resulting materialization steps are applied deterministically before load SQL execution.

The focus is turning architecture from an observable plan into an executable runtime contract.

---

### ✨ Added

#### Architecture-driven Materialization

- MigrationPlan is now the authoritative schema-evolution intent for materialization  
- Materialization steps are derived from architecture changes instead of planner-side drift heuristics  
- Deterministic execution path for:  
    - dataset renames  
    - column renames  
    - additive schema changes  
    - type evolution  
    - rebuild-based remediation where required  
- Shadow compare can enforce consistency between architecture intent and planned materialization DDL

#### Controlled rebuild execution

- Deterministic rebuild flows can now execute all required steps when policy allows them:  
    - temporary table cleanup  
    - temporary table creation  
    - backfill via `INSERT ... SELECT`  
    - source table replacement  
    - final table rename  
- Rebuild steps remain policy-aware and are only applied after preflight validation

---

### 🔄 Improved

- `elevata_load` now requires Architecture MigrationPlan intent for deterministic materialization paths  
- Preflight behavior is stricter and more explainable before DDL or DML execution starts  
- Destructive schema operations are now executable only after explicit policy approval  
- `_hist` physical drops remain separately gated via `ELEVATA_ALLOW_AUTO_DROP_HIST_COLUMNS`  
- Full-refresh materialization suppresses redundant column-level DDL while preserving dataset rename intent  
- Architecture guard enforcement now runs even with `--no-print`, preventing execution from bypassing shadow-compare blocking

---

### 🛠️ Fixed

- Prevented destructive-but-approved materialization steps from being silently skipped by the applier  
- Fixed enforcement behavior where `--no-print` could suppress Architecture guard execution  
- Stabilized MaterializationPolicy compatibility for direct test and caller instantiation  
- Cleaned up outdated preview-only wording around MigrationPlan semantics

---

### 🔒 Governance & Determinism

- Architecture is now the source of truth for schema evolution intent  
- Materialization is no longer driven by implicit planner-side schema changes  
- Policy gates remain explicit for destructive operations  
- Execution blocks before applying schema changes when architecture intent and materialization output diverge

---

## [1.5.1] - 2026-04-28

This patch release improves developer experience and UI consistency.  
It adds safe test isolation (preventing accidental writes to the metadata DB),  
updates the recommended Python version, and polishes list view actions.

### 🔄 Improved

- Recommended Python version updated to **3.14** (supported: **Python 3.11+**)
- Safer test runner setup:
    - `pytest-django` added to base requirements
    - test settings enforce isolated DB behavior (SQLite tests run in-memory)
    - `runtests.py` now uses test settings by default and fails fast if `pytest-django` is missing

### 🛠️ Fixed

- UI list actions: consistent button group dividers across mixed button styles (solid/outline/disabled)
- SourceDataset list: Import action now renders consistently (disabled placeholder when unsupported), avoiding visual “jitter”
- Reduced pytest warning noise by avoiding premature plugin imports

---

## [1.5.0] - 2026-04-24

This release strengthens elevata’s Architecture Runtime by making architecture drift visible,  
scoping changes to the executed dataset set, and introducing policy-gated destructive schema operations.

The focus is deterministic, explainable schema evolution across supported warehouses.

---

### ✨ Added

#### Architecture State & Diff (scoped)

- Architecture state persistence with stable fingerprinting  
- Scoped architecture diff for the current execution order (includes related `_hist` targets)  
- Migration plan preview for renames, adds, drops and type evolution signals  
- Shadow compare that cross-checks migration intent vs. planned materialization DDL

#### Policy-gated destructive schema operations

- Base-table `DROP COLUMN` support gated by `ELEVATA_ALLOW_AUTO_DROP_COLUMNS`  
- Optional `_hist` physical drops gated by `ELEVATA_ALLOW_AUTO_DROP_HIST_COLUMNS`  
- Minimal CLI notice when destructive DDL is planned/executed (prevents “silent cleanup” surprises)

---

### 🔄 Improved

- Clearer CLI output for architecture drift and migration intent  
- More robust cross-dialect type normalization and equivalence handling  
- Improved determinism for drift detection across warehouse-specific type representations

---

### 🛠️ Fixed

- Multiple edge cases in schema drift planning around rename/add/drop interactions  
- Improved correctness for historization-related schema sync scenarios  
- Miscellaneous stability improvements in execution + materialization tooling

---

## [1.4.3] - 2026-04-04

This patch release restores the correct logo asset reference in elevata's UI.

The focus of this release is a complete and consistent default UI experience  
for users cloning and starting elevata locally.

---

### 🛠️ Fixed

#### UI Logo Asset Reference

- Corrected the UI logo asset reference used by the web interface  
- Restored the intended default UI appearance for fresh local setups  
- Removed a visual regression that could make the interface appear incomplete  
  despite an otherwise successful startup

---

## [1.4.2] - 2026-03-11

This patch release introduces deterministic audit attribution for metadata mutations  
created through ManyToMany relations and scoped metadata editing workflows.

The focus of this release is to ensure that all metadata mutations performed within  
elevata's architecture runtime are consistently attributed to the initiating user.

---

### ✨ Added

#### Deterministic Audit Attribution for Through Models

- Introduced automatic audit propagation for ManyToMany through models
  created via `form.save_m2m()`  
- Added audit backfill logic ensuring `created_by` and `updated_by`
  are populated for lineage relations such as `TargetColumnInput`  
- Ensured consistent audit attribution across scoped metadata editors
  and Query Builder operations

---

### ⚙ Improved

#### Metadata Mutation Audit Consistency

- Hardened audit attribution across metadata CRUD operations,
  scoped views, and contract synchronization workflows  
- Centralized audit backfill logic for ManyToMany through models
  created outside standard ORM save paths

#### Audit Backfill Performance

- Optimized audit propagation for through models using
  SQL-based updates instead of row-by-row ORM updates

---

## [1.4.1] - 2026-03-01

This patch release introduces and stabilizes elevata’s
dialect-specific SQL keyword registry.

The focus of this release is deterministic, dialect-owned handling
of reserved identifiers across all supported warehouses.

---

### ✨ Added

#### Deterministic SQL Keyword Registry

- Introduced dialect-specific reserved keyword modules  
  (`rendering/dialects/keywords/*.py`)  
- Added `elevata_generate_reserved_keywords` management command  
- Engine-truth extraction for:  
  - Databricks (`sql_keywords()`)  
  - DuckDB (`duckdb_keywords()`)  
- Documentation-based extraction with strict validation for:  
  - PostgreSQL  
  - Snowflake  
  - MSSQL  
  - Fabric Warehouse  
  - BigQuery  
- Sanity checks guarding against incomplete or malformed keyword sets  
- Optional core SQL overlay for defensive fallback safety

---

### 🔄 Improved

- Fully restored dialect-owned SQL rendering for keyword extraction  
- Ensured no vendor-specific SQL remains in management commands  
- Stabilized documentation parsing across vendor doc layouts  
- Harmonized quoting behavior across all dialects

---

### 🔒 Architectural Integrity

- Keyword extraction is deterministic and reproducible  
- All SQL used in extraction is owned by the dialect layer  
- Identifier quoting behavior is now fully dialect-driven

---

## [1.4.0] - 2026-02-28

This release significantly expands elevata’s ingestion capabilities (REST + Files)  
while further strengthening deterministic, dialect-owned execution semantics  
across all supported warehouses.

---

### ✨ Added

#### Ingestion Framework (RAW)

- Native RAW ingestion for REST APIs and file-based sources via `SourceDataset.ingestion_config`  
- Support for CSV, JSON, JSONL, Excel and Parquet sources  
- Environment variable expansion for file URIs (e.g. `${ELEVATA_INGEST_ROOT}/...`)  
- CSV parsing options (`delimiter`, `quotechar`, `encoding`)  
- Excel ingestion options (`sheet_name` / `sheet_index`, `header_row`, `max_rows`) with strict validation  
- Chunked file processing for large datasets with accurate total row tracking  
- Standardized RAW landing with preserved JSON `payload` (system role)  
- Deterministic JSON path–driven column mapping for REST and JSON ingestion

#### Ingestion Routing

- Unified ingestion dispatcher as single entry point (`ingest_raw_for_source_dataset(...)`)

---

### ✨ Improved

#### Dialect-Owned Merge Rendering

- Refactored merge rendering to delegate SQL shape entirely to dialects  
- `load_sql` now provides semantic ingredients only (source select, keys, columns)  
- Cross-platform MERGE fallbacks where native MERGE is not available  
- Improved dialect diagnostics and merge validation behavior

#### Fully Executable Historization (SCD Type 2)

- History datasets (`*_hist`) now generate execution-ready SQL  
- Historization pipeline fully dialect-owned (incremental history primitives)  
- Strict validation for required SCD technical columns and INSERT alignment

---

### 🛠️ Fixed

- SQLAlchemy 2.0 execution compatibility in ingestion landing paths  
- Correct cumulative row reporting for chunked RAW ingestion  
- Cross-dialect merge, historization and delete-detection edge cases  
- BigQuery hashing stability and literal rendering correctness  
- Windows file URI normalization for file-based ingestion

---

## [1.3.1] - 2026-02-18

This release stabilizes the Airflow example environment and resolves several issues  
that could prevent successful execution when testing elevata with external target  
systems.

The focus of this release is usability and reliability of the Airflow example setup,  
ensuring that users can immediately validate elevata orchestration against their own  
target database without requiring additional infrastructure.

---

### ✨ Improved

#### Airflow Example Stability

- Airflow example now installs backend-specific dependencies at container startup  
  instead of build time  
- Backend selection is now driven entirely by environment configuration
  via `ELEVATA_SQL_DIALECT`
- Removed hardcoded backend assumptions from Dockerfile and docker-compose  
- Airflow containers now run elevata inside an isolated virtual environment,  
  preventing dependency conflicts with Airflow itself  
- Improved compatibility with Databricks, PostgreSQL, MSSQL, Snowflake,  
  BigQuery and other supported targets

#### Configuration & Environment Handling

- Environment configuration now consistently sourced from `.env`  
- Removed docker-compose defaults overriding user configuration  
- Simplified switching between target systems without rebuilding images  
- Improved portability for local testing and Open Source usage

#### Dependency Handling

- Backend-specific requirements are installed only when required  
- Prevented SQLAlchemy version conflicts with Airflow dependencies  
- Optional dialect imports (e.g. DuckDB) no longer fail when backend is not active

---

### 🛠️ Fixed

- Airflow example failing to start due to dependency conflicts  
- SQLAlchemy downgrade caused by backend requirement installation  
- Incorrect backend loading when multiple dialects were present  
- Environment variable precedence issues between `.env`,  
  docker-compose defaults and container runtime  
- Multiple startup issues related to entrypoint execution  
- Improved robustness of dialect imports across environments

---

### 🔧 Internal

- Refactored Airflow entrypoint initialization logic  
- Added backend installation stamp mechanism to avoid repeated installs  
- Improved separation between Airflow runtime dependencies  
  and elevata execution dependencies

---

## [1.3.0] - 2026-02-17

This release introduces execution safety improvements, deterministic schema evolution,  
and orchestration-level predictability enhancements.

The focus of this release is long-term stability and reproducible execution behavior  
across platforms, rather than expanding modeling capabilities.

Execution planning, schema evolution, and load execution are now aligned around a  
deterministic preflight model that guarantees predictable outcomes before execution begins.

---

### ✨ Added

#### Execution Safety & Predictability

- Introduced preflight validation phase before execution  
- Deterministic failure behavior for unsafe schema evolution scenarios  
- Execution now blocks before SQL execution when unsafe changes are detected  
- Consistent error vs warning classification during materialization planning  
- Improved transparency of execution behavior and failure causes

#### Schema Evolution & Type Drift Handling

- Canonical datatype comparison across all supported dialects  
- Type drift detection during materialization planning  
- Drift classification into:  
  - equivalent  
  - widening (safe)  
  - narrowing / incompatible (unsafe)  
- Automatic schema evolution for safe widening changes  
- Dialect-aware ALTER COLUMN generation where supported  
- Deterministic rebuild fallback for dialects without ALTER support  
- Consistent schema evolution behavior across Snowflake, Databricks, PostgreSQL,  
  MSSQL and DuckDB

#### Materialization & Execution Architecture

- Materialization split into planning and application phases  
- MaterializationPlan now explicitly represents:  
  - required DDL steps  
  - warnings  
  - blocking errors  
- Structural synchronization of rawcore `_hist` datasets aligned with base datasets  
- Improved consistency between schema introspection, metadata, and execution behavior

#### Orchestration & Execution Planning

- Metadata-driven execution manifest generation  
- Deterministic dependency graph for dataset execution order  
- Airflow example DAG for lineage-based execution orchestration  
- Execution planning fingerprint for reproducibility validation

#### Query Builder UX Improvements

- Query Builder now displays inline validation and dependency conflict messages  
  directly in the editing context instead of failing silently  
- Blocking mutations caused by downstream dataset dependencies are surfaced  
  as contextual warnings in the grid UI  
- Inline editors remain open when a mutation is rejected, allowing users to  
  immediately correct input  
- Conflict warnings are automatically cleared when cancelling or completing edits  
- Improved transparency when renaming or modifying query-derived columns  
  referenced downstream

---

### 🛠️ Fixed

- Multiple edge cases where schema drift could result in inconsistent execution behavior  
- Incorrect handling of schema evolution across dialect-specific type representations  
- Improved stability of materialization planning for renamed datasets and columns  
- Various internal consistency improvements in execution planning and validation

---

### 🔒 Governance & Determinism

- Execution behavior is now fully determined before execution begins
- Unsafe schema changes are blocked deterministically
- Reduced risk of partial schema application or inconsistent load states
- Improved alignment between metadata contracts and physical schema evolution

---

## [1.2.0] - 2026-02-08

This release introduces a major upgrade to Query Builder contract handling,  
query-derived schema synchronization, and datatype inference.

It significantly improves determinism, usability, and correctness of  
metadata-driven query modeling while simplifying internal typing logic.

### ✨ Added

#### Multi-platform execution support

- Added native execution dialects for:  
  - Snowflake  
  - Databricks SQL (Unity Catalog)  
  - Microsoft Fabric Warehouse  
- Unified execution semantics across platforms using the same metadata model  
- No platform-specific modeling required  
- Architecture defined once, executed consistently across engines

This release marks the first version where elevata execution semantics are aligned across  
multiple modern cloud data warehouse platforms.

#### Query Builder & Contract Handling
- Query-derived TargetColumns are now fully synchronized with the Query Tree output contract  
- Automatic creation, rename, update and deletion of query-derived columns  
- Contract-based schema alignment between:  
  - SQL preview  
  - logical plan  
  - materialized dataset schema  
- Aggregate nodes now redefine output contracts explicitly as:  
  - group keys + measures only  
- Window and Aggregate operators expose correct upstream input columns  
  without requiring intermediate target column assignment

#### Datatype inference
- Deterministic datatype inference for:  
  - window functions (ROW_NUMBER, RANK, DENSE_RANK)  
  - aggregate measures (COUNT, SUM, MIN, MAX, AVG)  
- COUNT and ranking functions now default to INTEGER instead of BIGINT  
- Datatypes inferred from upstream input columns where possible  
- Canonical datatype resolution aligned with DATATYPE_CHOICES

#### Query Builder UX improvements
- Aggregate editor now shows input dataset columns directly  
- Window and Aggregate nodes operate on input contracts instead of
  materialized target schema  
- Eliminates unnecessary intermediate column creation

#### Databricks execution improvements
- Improved raw ingestion performance for Databricks SQL Warehouse by batching multi-row INSERT execution
- Eliminates per-row execution overhead caused by connector-level executemany behavior
- No changes required to metadata models or query definitions

### 🛠️ Fixed

- Window columns incorrectly defaulting to STRING datatype  
- Aggregate measures not inheriting input column datatype  
- Contract sync overriding inferred datatypes  
- Missing input columns in Aggregate editor selection  
- Incorrect system-managed flag for query-derived columns  
- Multiple contract sync race conditions caused by partial state inference

### 🔒 Governance & Determinism

- Query contract inference now consistently evaluates against query_head  
- Dataset schema always reflects effective query output contract  
- Deterministic datatype normalization across query-derived columns  
- Reduced risk of schema drift between metadata and generated SQL

---

## [1.1.0] - 2026-01-31

This release introduces a major upgrade to the Query Builder and UNION workflow,  
together with critical stability and governance improvements across metadata,  
schema sync, and historization.

### ✨ Added

#### Query Builder & UNION workflow
- Full UNION operator support with:  
  - Branch management  
  - Output schema contracts  
  - Column mappings per branch  
- Guided UNION toolbar with:  
  - Output / Branch navigation  
  - Schema copy from branch  
  - Auto-map by name  
  - Validation and “Set as head”  
- Contract snapshot with input → output diff  
- Determinism and governance indicators (ordering, window/aggregate checks)  
- Contextual node summaries (SELECT, AGGREGATE, WINDOW, UNION)

#### Metadata-driven governance
- Clear separation of **query_root** (anchor) and **query_head** (current output)  
- Head-based validation, SQL preview and contract inference  
- Guardrails for destructive operations with downstream dependents

#### Schema sync & historization
- Robust metadata-driven rename propagation via `former_names`  
- Orphan preservation in `_hist` (inactive, detached, not dropped)  
- Safe FK reference deletion that never removes hist columns  
- Technical tail columns always appended last  
- Deterministic ordinal normalization for system-managed schemas

### 🛠️ Fixed

- UNIQUE constraint violations in hist regeneration  
- Broken rename propagation across rawcore → hist  
- False-positive orphan deletions  
- Inconsistent candidate column inference in query builder  
- UNION validation / navigation not triggering correctly  
- Output schema copy errors due to field mismatches  
- Multiple signal / sync race conditions

### 🔒 Governance & Safety

- UNION validation enforces compatible schemas  
- Set-as-head explicitly marks final dataset output  
- Defensive rebuild of hist metadata with key lineage preservation  
- Deterministic ordering guarantees for window and aggregate functions

---

## [1.0.0] - 2026-01-25 — First stable release

This release marks the **first stable, backwards-compatible version** of elevata.

elevata has evolved from a SQL generation layer into a **metadata-driven, deterministic data platform engine**.  
From this version onwards, interfaces, metadata structures and execution semantics are considered stable.

### ✨ Highlights

#### 🪄 Query Builder (Major Feature)
- Explicit, metadata-driven **query planning** with SELECT, AGGREGATE, WINDOW and UNION nodes  
- Deterministic query execution via a formal **Query Tree**  
- Clear separation between **query structure** and generated SQL  
- Guided UI for building and evolving queries without writing SQL  
- SQL preview reflects the *exact* executed query

#### 🧠 Query Contracts
- Explicit, inspectable **output schema contracts**  
- Field-level validation and error reporting  
- Early detection of incompatible unions, missing mappings and invalid transformations

#### 🧬 Lineage & Explainability
- End-to-end lineage across datasets, fields and query nodes  
- Full traceability from source to serving layer  
- Query tree visualization for complex transformations

#### 🔒 Determinism & Governance
- Deterministic execution guarantees for aggregates and window functions  
- ORDER BY / PARTITION BY governance with clear warnings and errors  
- Clear distinction between execution errors and policy violations

#### 🧩 Platform Maturity
- Stable execution semantics  
- Backwards compatibility guarantees from this release onwards  
- Foundation for orchestration and governance integrations in future releases

---

## [0.9.1] – 2026-01-14

### ✨ Improved
- Refined lineage visualization with configurable multi-hop upstream and downstream views  
- Clearer lineage semantics distinguishing direct inputs from extended execution dependencies  
- Improved lineage UX with consistent ordering and scope labeling

### 🧠 Serving Layer
- Serving datasets now support presentation-oriented identifiers (friendly names)  
- Dataset and column naming in Serving layer allows casing, spaces, and special characters  
- Identifier handling is dialect-aware and uses proper quoting where required

### 🛡️ Validation & Health
- Extended metadata validation to distinguish blocking vs advisory findings  
- Improved health checks for Serving and Bizcore datasets  
- Validation logic consolidated and aligned across layers

### 🧩 Internal
- Improved consistency between lineage analysis, validators, and UI  
- Minor internal cleanups in metadata services and views

---

## [0.9.0] – 2026-01-12

### 🧠 Bizcore: Business Semantics as First-Class Metadata

This release introduces **Bizcore**, a dedicated layer for modeling  
business meaning, rules, and calculations as explicit metadata —  
executed deterministically alongside technical datasets.

Bizcore makes elevata **business-capable by design**, without introducing  
BI-style semantic layers or query-time abstractions.

### ✨ Added
- Bizcore datasets and columns as first-class metadata objects  
- Multi-upstream join support for Bizcore datasets  
- UI support for building and validating Bizcore structures  
- Deterministic SQL preview for Bizcore datasets  
- Lineage-driven qualification of expressions and joins  
- End-to-end traceability from Core → Bizcore → Serving

### 🔄 Changed
- SQL generation now fully respects semantic lineage in expressions  
- Join aliasing and qualification are applied consistently across layers

### 🧪 Quality & Stability
- Extensive validation of join correctness and expression rendering  
- Scoped and non-scoped UI flows aligned under a single metadata model  
- No breaking changes to existing Raw, Stage, or Core pipelines

### ✨ Improved
- Manual expressions now automatically qualify unaliased column references  
  with the correct input alias during SQL generation.  
  This ensures consistent, unambiguous SQL for Bizcore calculations  
  without requiring users to manually prefix column names.

> This release marks a major milestone: elevata now supports  
> **explicit business semantics as metadata**, not as BI-layer logic.

---

## [0.8.0] – 2026-01-04

### ⚙️ Execution & Orchestration as First-Class Architecture

This release introduces an explicit, metadata-driven execution model,  
establishing **orchestration, failure semantics, and observability** as first-class concerns in elevata.

Execution is now planned, executed, and explained independently of SQL generation,  
providing a robust foundation for platform-native orchestration and governance.

### ✨ Added
- Explicit **Execution Plan** model separating planning from execution  
- Dependency-graph–based dataset execution with deterministic ordering  
- Multi-dataset batch execution with a shared `batch_run_id`  
- Structured execution policies (`continue_on_error`, `max_retries`)  
- Retry semantics with per-attempt tracking (`attempt_no`)  
- Distinct failure semantics:  
  - `blocked` (dependency-based non-execution)  
  - `aborted` (policy-based fail-fast non-execution)  
- **Load Run Snapshot** (`meta.load_run_snapshot`)  
  - Batch-level, JSON-based execution state  
  - Captures plan, policy, dependencies, and aggregated outcomes  
- Extended **Load Run Log** (`meta.load_run_log`)  
  - Orchestration-only events (blocked / aborted)  
  - Best-effort, non-blocking meta logging  
- CLI execution diagnostics:  
  - Execution snapshot printing (`--debug-execution`)  
  - Snapshot persistence (`--write-execution-snapshot`)  
- Deterministic BigQuery table qualification for execution and metadata writes    
  (prevents sporadic cross-project `NotFound` errors during streaming inserts)  
- Global execution modes:  
  - single-dataset execution with dependencies (default)  
  - platform-wide execution in deterministic order (`--all`)  
  - optional schema-scoped execution (`--schema`)

### 🔄 Changed
- Execution semantics are no longer implicit in SQL or CLI flow  
- Load execution is now driven by an explicit execution model  
- Fail-fast behavior is deterministic and explicitly reported  
- Execution observability is metadata-first and dialect-agnostic  

### 🧪 Quality & Stability
- Extensive unit tests for execution ordering, retries, fail-fast, and blocking  
- Guardrails for orchestration-only events and best-effort persistence  
- Clear separation of execution core vs CLI and dialect adapters  
- No destructive changes to existing materialization or SQL generation logic

> This release establishes elevata as a **self-orchestrating, explainable  
> data platform core**, laying the groundwork for native scheduling,  
> governance rules, and external orchestration integrations.

---

## [0.7.1] – 2025-12-29

### 🧱 Metadata-Driven Schema Evolution

This release completes and stabilizes the first materialization layer for  
**safe, deterministic schema evolution** in target warehouses.

Schema changes are now derived explicitly from metadata and applied in a  
controlled, lineage-aware manner — without implicit inference from SQL.

### ✨ Added
- Metadata-driven materialization planning for target datasets  
- Automatic provisioning of missing target tables  
- Deterministic column synchronization (additive, non-destructive)  
- Explicit handling of dataset and column renames via `former_names`  
- Lineage-aware propagation of renames into history (`_hist`) datasets  
- Deterministic `INSERT … (column list)` generation across all dialects  
- DuckDB-native introspection via PRAGMA with execution-engine consistency

### 🔄 Changed
- Materialization is now planned separately from SQL rendering  
- Table existence is determined by effective provisioning steps, not schema creation alone  
- Incremental loads reliably auto-provision target tables when required  
- History datasets are provisioned deterministically and stay structurally aligned with base tables

### 🧪 Quality & Stability
- Extensive unit tests for materialization planning and rename scenarios  
- Guardrails for ambiguous rename situations (multiple former matches)  
- Improved separation of introspection vs execution concerns  
- Removed duplicate provisioning paths and race conditions  

> This release lays the foundation for controlled schema evolution,  
> future governance rules, and automated validation layers.

---

## [0.7.0] – 2025-12-21

### Added
- Dataset-driven, lineage-aware execution with automatic dependency resolution  
- Unified RAW execution semantics via physical ingestion (Source → RAW)  
- Stable technical column model across all layers  
- BigQuery execution backend with native ingestion support  
- Dialect-aware hashing and surrogate key generation (BigQuery, DuckDB, Postgres, MSSQL)  
- SourceDataset-level static and incremental filters with runtime {{DELTA_CUTOFF}} resolution  

### Changed
- Execution operates on datasets rather than layers  
- RAW datasets are treated as an optional ingestion layer  
- RAW ingestion always rebuilds tables, while source extraction may be incrementally scoped  

### Fixed
- Load plan debug output and execution logging consistency  
- Signal handling for historization execution order  
- Correct application of incremental filters during ingestion and delete detection  
- Lineage-based translation of incremental scope filters across renamed columns  
- Cross-dialect consistency for incremental execution (DuckDB, MSSQL, Postgres, BigQuery)  

---

## [0.6.1] – 2025-12-15

### Fixed
- Correct introspection of SQL Server alias types (e.g. `dbo.Name`, `dbo.Flag`)
- Proper handling of `bit` columns during ingestion (no fallback to string types)
- Correct precision and scale mapping for `money` and `smallmoney` columns
- Stable and deterministic column ordering during metadata import

### Improved
- Lossless ingestion of source datatypes via `source_datatype_raw`
- Strict, fail-fast dialect-specific type rendering to prevent silent fallbacks

### Notes
- This release significantly improves correctness for SQL Server as a source system.
- Re-importing source metadata is recommended to benefit from the improved typing behavior.

---

## [0.6.0] – 2025-12-14

### 🚀 Warehouse-Native Execution & SCD Historization
This release introduces the foundation for a fully warehouse-native execution framework.  
elevata now manages entire data load pipelines end-to-end — from metadata to SQL generation to execution, historization and observability.

### ✨ Major Features

#### 1. Execution Engine (`--execute`)
elevata can now execute rendered SQL directly against target systems, measure performance, record affected rows, and log complete run metadata.  
This shifts elevata beyond SQL rendering into a full pipeline engine.

#### 2. Full SCD Type 2 Historization
A deterministic, metadata-driven historization framework:  
- automatic change detection via row-hash  
- version closing for changed and deleted keys  
- insertion of new and changed versions  
- lineage-aware attribute propagation  

#### 3. Metadata-Driven Incremental Merge Loads
Complete incremental pipeline including:  
- new-row inserts  
- changed-row updates  
- delete detection  
- MERGE or UPDATE+INSERT fallback depending on dialect

#### 4. Auto-Provisioning of Warehouse Structures
elevata can automatically create:  
- target schemas (raw, stage, rawcore, ...)  
- the `meta.load_run_log` table  
- all required objects for execution and logging  

Controlled via `.env` flags.

#### 5. Warehouse-Level Load Logging
A new table `meta.load_run_log` provides full observability into load executions:  
- load mode, historization flags, dialect  
- start/end timestamps, render/execution duration  
- rows affected, error messages, status  
- batch and run identifiers  

#### 6. Documentation Expansion
- New historization architecture document  
- Extended execution, logging, and provisioning sections  
- Revised dialect and SQL generation chapters  

### 🧪 Testing Improvements
- Deterministic SQL tests for merge and historization pipelines  
- Combined historization pipeline tests  
- Prepared E2E execution flow for dialect-specific execution engines  

> This release establishes the execution foundation on which future orchestration, validation and automation layers will be built.

---

## [0.5.3] — 2025-12-10
### 🔹 Historization Structure & Dialect Engine Enhancements

This release completes the metadata foundation required for full historized
incremental loading in v0.6.0. It finalizes *_hist dataset structure, ensures
cross-dialect consistency, and extends SQL rendering to use dialect-driven
identifier rules.

## ✨ Highlights

### Metadata / Historization
- Automatic creation and maintenance of `<dataset>_hist` datasets in RAWCORE
- Full rename propagation for datasets and columns
- All *_hist fields are system-managed and read-only
- New technical field in RAWCORE: `row_hash` for change detection (persisted expression)
- Versioning strategy established:
  - `version_started_at` inclusive, `version_ended_at` exclusive
  - open-ended validity via max timestamp
  - `version_state` (`current`, `changed`, `deleted`)

### SQL Generation / Dialects
- Unified `render_identifier()` and `render_table_identifier()` for consistent quoting
- All SQL generation now uses dialect identifier rendering
- Delete detection routing tested and guarded per dialect capability

### Load Runner
- `elevata_load` supports `--execute` with safe stub execution via `ExecutionEngine`
- Logging improvements and full dry-run support remain functional

### Testing & Stability
- Expanded test coverage for historization and dialect routing
- Full suite green across merge, delete detection & *_hist scenarios

---

## [0.5.2] — 2025-12-07
### 🛠️️ Metadata stability & History (HIST) foundation

This release significantly improves the robustness, determinism, and safety of 
history metadata generation in the RAWCORE schema.

## ✨ Highlights

### Metadata / Historization
- Deterministic generation of *_hist datasets based on lineage_key.  
- Robust schema sync between RAWCORE and *_hist (idempotent, safe deletes).  
- History SK expression based on rawcore SK + version_started_at.  
- History BK definition: rawcore SK + version_started_at.  
- History datasets and columns are fully system-managed (no UI unlock).

### Signals & UI
- Automatic *_hist sync on dataset rename and column changes in rawcore.  
- Inline rename refreshes both rawcore and corresponding *_hist rows.  
- Inline editing is disabled for *_hist datasets and columns.  

### SQL Preview
- build_sql_preview_for_target returns a clear comment for history targets instead of misleading SQL.
- Tests added to guard the _hist-preview behaviour.

---

## [0.5.1] — 2025-12-04
### 🧹 Documentation & Consistency Release

This patch focuses on improving the clarity, coherence, and structure of elevata’s developer documentation.

## ✨ Highlights
- Full harmonization of all architecture documents  
- Removal of outdated version references and legacy wording  
- Unified heading and layout style across all Markdown files  
- Consistent terminology for LogicalPlan, Expression DSL, Dialects, and Load SQL  
- Improved mkdocs navigation structure  
- Minor text corrections and consistency fixes across the docs

## 🚫 No functional changes
This release does not modify the SQL engine, metadata model, or any public API surface.  
All test suites remain unchanged and green.

---

## [0.5.0] — 2025-12-01
### 🛠️️ Multi-Dialect Engine, MSSQL Support & Deterministic FK Hashing

This release delivers the next major milestone of elevata’s SQL engine:
full **multi-dialect SQL generation**, an extensible dialect factory,
runtime dialect switching in the UI, and a complete rewrite of the
surrogate-key and foreign-key hashing system using a vendor-neutral DSL AST.

---

## 🚀 Major Features

### **1. Multi-Dialect SQL Rendering (Postgres, DuckDB, MSSQL)**
- New pluggable dialect architecture (`SqlDialect`, `dialect_factory`).
- Three fully operational dialects:
  - **DuckDBDialect**
  - **PostgresDialect**
  - **MssqlDialect** (new)
- Centralised dialect registry & runtime resolution via:
  - profile  
  - env (`ELEVATA_SQL_DIALECT`)  
  - URL parameter in SQL preview  

All SQL generation (preview + Load Runner) now passes through a unified,
dialect-aware pipeline.

---

### **2. SQL Preview Dialect Selector (UI)**
- New dropdown in TargetDataset detail view.
- Instant SQL refresh via HTMX request.
- Clean display of dialect-specific SQL functions (quoting, hashing, concat, types).

---

### **3. Deterministic, Cross-Dialect Hashing via DSL AST**
A full rewrite of surrogate-key and FK hashing:

- New DSL expression system (`Hash256Expression`, `ConcatWsExpression`, `Literal`, `ColumnRef`).
- Dialect-specific SQL rendering happens **exclusively in dialect classes**.
- Identical logical lineage yields identical hash values across vendors.
- Fully deterministic ordering + null replacement semantics.
- Clean child-lineage FK hashing:
  - BK1, child BK1, BK2, child BK2…
  - `~` and `|` literal separators, ordered alphabetically

All existing hashing tests green after the rewrite.

---

### **4. Multi-Source Stage Identity Mode**
- Correct logical union builder for Stage datasets with multiple upstream sources.
- Clean identity (no ranking) vs. non-identity (ranking) handling.
- Injected `source_identity_id` literal per upstream branch.
- All multi-source identity tests fully passing.

---

### **5. Dialect-Aware FK Rendering**
- Parent surrogate keys and child FK keys now rendered via DSL → dialect.
- MSSQL: `CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', …), 2)`
- Postgres: `ENCODE(DIGEST(CONCAT_WS(...), 'sha256'), 'hex')`
- DuckDB: `SHA256(CONCAT_WS(...))`

---

## 🔧 Internal Improvements
- Entire `builder.py` cleaned, simplified, and refactored.
- Unified `render_select_for_target()` and load-SQL paths.
- Removed legacy manual hashing logic.
- No raw SQL string assembly left in hashing pipeline.
- Strict quoting rules per dialect.
- Sauber extrahierte DSL operators (`col()`, `lit()`, `concat_ws()`, `hash256()`).

---

## 🧪 Testing
- New tests:
  - `test_dialect_postgres.py`
  - `test_hashing_dialects.py`
  - `test_fk_hashing.py`
  - Full MSSQL hashing coverage
- Updated test helpers for DSL AST inspection.
- All Stage multi-source tests green after identity-mode rewrite.

---

## 📘 Documentation
- Updated architecture docs:
  - *Dialect System*
  - *SQL Rendering Conventions*
  - *Hashing Architecture*
- README modernised with new capabilities and architecture.

---

## 🧭 Roadmap Shift
With the 0.5.0 SQL backend complete, the next stage focuses on execution:

- Load Runner CLI (Full, Merge, Dry-Run)
- Caching & improved SQL formatting
- Multi-source incremental merges
- Additional dialects (Snowflake, BigQuery, Databricks)

---

**Impact**  
Version **0.5.0** transforms elevata into a **true multi-backend SQL generator**  
with deterministic hashing, dialect-specific rendering, and a stable architectural core  
for future execution engines.

---

## [0.4.0] — 2025-11-20
### 🧠 Dialect Architecture & Load SQL Modernization

This release marks a major leap for elevata:  
a complete SQL dialect abstraction layer, a unified Load-SQL pipeline,  
and extensive new documentation that sets the foundation for future multi-backend support.

---

### 🚀 Core Features

#### **Fully Modular SQL Dialect System**
A new, extensible dialect layer powers all SQL generation:

- Central `SqlDialect` base class  
- Concrete `DuckDBDialect` reference implementation  
- Dialect resolution via `ELEVATA_SQL_DIALECT`, `ELEVATA_DIALECT`, and active profile  
- Dialect capabilities:
  - `supports_merge`
  - `supports_delete_detection`
- Expression-level hooks:
  - `concat_expression()`
  - `hash_expression()`
  - `cast_expression()`
  - `render_literal()`

This architecture enables clean, vendor-neutral SQL generation for future backends  
(Postgres, MSSQL, Snowflake, BigQuery, Databricks).

---

### 🔧 Load SQL Architecture 2.0

A fully redesigned, dialect-aware Load SQL engine:

#### **Full Load**
- `render_create_replace_table`  
- `render_insert_into_table`  
- Uses dialect quoting, casting, literal handling

#### **Incremental Merge Load**
- Native dialect-specific `MERGE` for DuckDB  
- Clean failure modes for dialects without merge support  
- Deterministic key handling  
- Automatic update/insert column mapping

#### **Delete Detection**
- Dialect-specific implementation (`DELETE … WHERE NOT EXISTS`)  
- Guardrails when delete detection is requested but dialect does not support it

All Load SQL now flows through a single, coherent pipeline via `load_sql.py`.

---

### 🧪 Testing Enhancements

- New test suite for:
  - literal rendering (`NULL`, booleans, strings, dates, datetimes)
  - cast expression rendering
  - concat & hash expression helpers
  - merge & delete detection dialect hooks
- End-to-end tests for Full and Merge load generation
- All tests green across the refactor

This ensures reliable future extensions to new SQL dialects.

---

### 📘 Documentation

Three major new documents added:

- **Dialect System** — full architectural overview of dialect abstraction  
- **Load SQL Architecture** — how Full, Merge, and Delete Detection SQL are generated  
- **Incremental Load Architecture** — planner, merge semantics, delete detection

All are linked from:
- `index.md`
- `README_docs.md`
- `mkdocs.yml` navigation

---

### 🔍 Internal Improvements

- Harmonized `get_active_dialect()` with environment and profile resolution  
- Consolidated SQL preview and load paths to use the same dialect entrypoints  
- Removed legacy assumptions and duplicated logic  
- Fully revised DuckDB implementation as reference for new dialects

---

### 🗺️ Roadmap Impact

With 0.4.0 released, the following items shift to **0.5.x**:

- Target System Selector (Profiles → target backend)  
- Additional SQL dialects (MSSQL, Postgres, Snowflake)  
- Pseudo-Lineage Graph in UI  
- Multi-Source Incremental Loads  
- Load-Runner CLI

These features build directly on the new architecture introduced in 0.4.0.

---

**Impact**  
Version 0.4.0 delivers the foundational SQL engine for elevata’s future:  
clean, extensible, and ready for multiple SQL backends.  
It stabilizes the path toward 0.5.x — where elevata becomes a multi-dialect metadata-driven ETL generator.

---

## [0.3.0] — 2025-11-12
### Lineage-Aware Target Generation & SQL Preview

#### 🚀 Core Features

**Lineage-Driven Target Generation**
- Added a stable `lineage_key` to both `TargetDataset` and `TargetColumn`:
  - Enables fully **idempotent target generation**.
  - Prevents duplicate targets after renaming (`lineage_key` is preserved).
- `TargetGenerationService.apply_all()` refactored into modular steps:
  - Existing datasets are now matched and updated via `lineage_key` instead of physical names.
  - Clean dataset-level and column-level re-numbering during regeneration.

**Three-Layer Data Lineage**
- Explicit dataset-level lineage:
  - `TargetDatasetInput` defines upstream relationships (`source_dataset` and/or `upstream_target_dataset`).
  - `combination_mode` (`single` or `union`) indicates how multiple inputs are combined.

- Explicit column-level lineage:
  - `TargetColumnInput` mirrors the same relationships for individual columns.
  - `upstream_columns` now correctly map transformations between layers.

- Layer-specific rules:
  - **Raw** = only `source_datasets`
  - **Stage** = prefers Raw as upstream (or Source directly if `generate_raw_tables=False`)
  - **Rawcore** = always built from Stage

**Multi-Source Consolidation**
- New `SourceDatasetGroup` + `SourceDatasetGroupMembership` model:
  - Supports joining multiple SourceDatasets into a single Stage target.
  - The “primary system” flag defines which source drives column order.
- `TargetDatasetInput.role` classifies inputs as:
  - `primary`, `enrichment`, `reference_lookup`, or `audit_only`.

**Surrogate & Business Keys**
- Surrogate key columns are automatically renamed when their dataset is renamed  
  → e.g. renaming `rc_aw_productmodel` → `rc_aw_product_model` auto-renames the key column to `rc_aw_product_model_key`.
- Surrogate key expressions now reference **upstream column names** (Raw or Stage), not renamed targets.
- Deterministic column ordering:
  1. Surrogate keys  
  2. Business keys  
  3. Integrated source columns  
  4. Artificial columns

**Column Generation Enhancements**
- Automatic assignment of `ordinal_position` on save:
  - Newly created columns append at the end in numeric sequence.
  - Safe against manual reordering.
- Integrated columns added after initial generation are correctly appended and re-numbered without violating unique constraints.

---

#### 🧠 Logical Query Model & SQL Preview

**Logical Plan Layer**
- New internal model (`logical_plan.py`) represents canonical SQL structure for a target dataset:
  - Supports `LogicalSelect`, `LogicalUnion`, `LogicalExpression`, and lineage mapping.
- `builder.py` now constructs expressions (Surrogate Key, BK, and regular fields) from `TargetColumnInput` lineage.
- Dialect-specific type mapping handled cleanly via `map_logical_to_duckdb_type`.

**SQL Preview 2.0**
- SQL preview now generates **true lineage-based SELECT statements**, e.g.:
  - **Stage:**  
    ```sql
    SELECT … FROM "raw"."raw_aw1_person"
    UNION ALL
    SELECT … FROM "raw"."raw_aw2_person"
    ```
  - **Rawcore:**  
    ```sql
    SELECT hash256(…) AS rc_aw_person_key, … 
    FROM "stage"."stg_aw_person"
    ```
- Automatic field alignment:
  - Columns missing in one upstream are rendered as `NULL AS <column>`.
  - Integrated columns retain their target aliases.
- Supports both `manual_expression` and templated (`{{ … }}`) syntax.
- New visually distinct **green preview box** in UI with proper formatting:
  - Keywords capitalized  
  - Indentation after `SELECT`  
  - Clean separation before `FROM`

---

#### 🧩 UI, Governance & Behavior

- **Context-aware lineage display** in detail views:
  - `Source Datasets` and `Upstream Datasets` shown based on layer.
  - Input relations now read like:
    ```
    raw_aw1_person · businessentityid -> stg_aw_person · businessentityid
    ```
- **System-managed field handling** refined:
  - Layer-specific read-only fields controlled by settings.
  - `lineage_key` treated as an internal system field (hidden in forms and lists).
  - Surrogate key names locked for user editing but updated automatically when renaming datasets.

---

#### 🧪 Testing & Quality

**Structured Testing Foundation**
- Introduced the first complete automated test framework for the metadata generation platform.
- Added dedicated `runtests.py` launcher for reliable execution across environments.
- Integrated **realistic DB-based lineage tests** (`Raw → Stage → Rawcore`).
- Added **logic-only tests** for hashing, naming, and validators.
- Prepared **SQL Preview test templates** for the future rendering pipeline.
- New documentation: [🧪 Testing & Quality](docs/tests.md)

**Impact**  
This milestone establishes a solid foundation for test coverage,  
ensuring safe refactoring, reproducibility, and confidence in every release.

---

## [0.2.6] — 2025-11-03
### ⚙️ Target Generation & Surrogate Key Implementation

**Core Features**
- Introduced fully automated `TargetDataset` and `TargetColumn` generation service (`TargetGenerationService`).
- Deterministic surrogate key creation using SHA-256 and runtime-loaded pepper.
- Added `business_key_column` and `surrogate_key_column` flags to differentiate logical vs. physical keys.
- Layer-aware naming now based on `TargetSchema.physical_prefix` (no hardcoded prefixes).
- Integrated filtering: only `integrate=True` columns included across all layers.

**UI Enhancements**
- Added **“Generate Targets”** button to SourceDataset list with progress spinner & success message.
- Improved error feedback and runtime validation for pepper and target schema scope.
- Consistent Bootstrap iconography (`bi-lightning-charge`) and visual feedback for active operations.

**Technical Refinements**
- Surrogate key expressions persisted in metadata for transparency and traceability.
- Environment-based pepper resolution via `.env` and `get_runtime_pepper()`.
- Refactored naming logic (`naming.py`, `rules.py`, `mappers.py`) for consistent layer-specific conventions.

**Impact**  
This release completes the **Target Automation foundation** for elevata —  
paving the way for v0.3.0’s Meta-SQL and rendering engine. 🚀

---

## [0.2.5] — 2025-10-27  
### 🧩 Metadata Model Finalization & UI Polish  

**Core Enhancements**  
- Completed redesign of the **core metadata model** — fully aligned with the 0.3.x architecture.  
- Added **TargetSchema** as a first-class model defining platform layers (`raw`, `stage`, `rawcore`, `bizcore`, `serving`).  
- Introduced **TargetDatasetInput** and **TargetColumnInput** for multi-source mappings and lineage tracking.  
- Added lifecycle flags (`active`, `retired_at`) for controlled dataset and column deprecation.  
- Simplified incremental-load logic (`increment_filter` placeholder on SourceDataset).  
- Unified naming conventions (`*_schema_name`, `*_dataset_name`) across all models.  
- Extended governance primitives (`sensitivity`, `access_intent`) and surrogate-key configuration per layer.  
- Removed obsolete fields (`get_metadata`, `stage_dataset`, etc.) and harmonized field semantics.  

**UI & Usability**  
- Introduced **SourceDatasetGroup** for managing groups of structurally identical source tables.  
- Added governance badges and toggles for better lineage and visibility cues.  
- Revised navigation order for more natural workflows.  
- Improved help texts, icons, and consistent color themes across all metadata entities.  

**Impact**  
This release finalizes the **metadata foundation** for elevata — stable enough for automation development in 0.3.x.  
No breaking structural changes expected before 0.3.0.  

---

### 🪶 UI Comfort Continuation  

- Unified color scheme for governance badges (`badge-pii-high`, `badge-pk`, …).  
- Improved hover feedback and spacing in list views.  
- All badges defined declaratively via `ELEVATA_CRUD` — no model-specific logic required.  
- Updated `elevata-theme.css` for consistent badge geometry and hover states.  

---

**Why it matters**  
Version 0.2.5 concludes the **“Model & Comfort”** milestone:  
the framework now combines a stable metadata core, polished UI, and ready groundwork for automated target generation in 0.3.x. 🚀  

---

## [0.2.4] — 2025-10-26
### Strategic Documentation & Architecture Alignment

This release finalizes the strategic and architectural foundation for the upcoming **metadata model freeze (v0.3.x)**.  
It does not yet include model changes — instead, it defines the *why* and *how* for the next major milestone.

**Highlights**
- New and refined **README** with philosophy, vision, and AGPLv3 licensing
- Updated **roadmap** outlining the transition toward declarative architecture
- Strategic **dbt decoupling paper**, defining the new “governed SQL through architecture” direction
- Preparations for **TargetSchema**, **TargetDatasetReference**, and **deterministic key generation** to follow in v0.3.x

**Why it matters**  
This release marks the calm before the model storm — the documentation is ready, the vision is clear, and the next step is building it. 🚀


## [0.2.3] – 2025-10-25
### 🪶 UI Comfort Release 

**Highlights**
- Added generic, reusable filter bar for all CRUD list views  
- Added dynamic toggle buttons for boolean fields  
- Improved badge rendering for PII & PK indicators  
- Added sticky table headers for long datasets

**Why it matters**  
This release focuses purely on usability and governance visibility.  
It lays the groundwork for 0.3.0 (TargetDataset automation and lineage features).

---

## [0.2.2] – 2025-10-25
### 🧹 Maintenance Release — dbt Dependency Cleanup

#### Summary
This minor maintenance release removes all remaining dbt-related artefacts and clarifies elevata’s independent direction ahead of the 0.3.x milestone.

#### 🔧 Changes
- Removed unused `dbt_project/` folder from repository.
- Deleted all `DBT_*` variables from `.env` and example configuration files.
- Removed dbt references from `NOTICE.md` and documentation.
- Updated `README.md` and `dbt_decoupling.md` to reflect full **runtime independence**.
- Adjusted Roadmap and strategy wording in `CHANGELOG.md` (dbt now optional adapter, not dependency).
- Minor documentation clean-ups and license consistency fixes (MIT → AGPL v3 in trademark notice).

#### 💡 Notes
This release does **not** introduce new features but marks an important architectural boundary:
elevata ≥ 0.2.2 operates entirely without dbt or its configuration files.  
The foundation for native rendering and execution begins with v0.3.x.

---

## [0.2.1] – 2025-10-23
### 🪶 Improved
- Added truncation for long text fields (`Description`, `Remark`) in list views to improve readability.  
- Full text now appears on hover for better UX.  
- Refined visual highlighting for primary and integrate columns.  
- Minor CSS polish and layout consistency fixes across metadata tables.  

---

## [0.2.0] - 2025-10-22

### 🧩 Metadata Introspection & Profiles Integration

#### Overview  
This release marks a major milestone – elevata now connects to relational sources via SQLAlchemy and imports full schema metadata directly into its core models. The new profile and secret management architecture lays the foundation for secure, declarative, and environment-aware metadata operations.

---

#### 🚀 Highlights  

- **Generic Metadata Import via SQLAlchemy**  
  - Engine factory supporting multiple relational backends (MSSQL, Postgres, SQLite).  
  - Reads column definitions, data types, PK information from `SourceDataset` entries.  
  - Automatic datatype normalization across dialects (e.g. `NVARCHAR` → STRING, `BIT` → BOOLEAN).  

- **Flexible Secrets & Profiles**  
  - Unified `elevata_profiles.yaml` config with environment-based secret resolution.  
  - Connection references derived convention-based from `type` and `short_name`.  
  - Optional Azure Key Vault integration.  

- **Security & Configuration**  
  - Sensitive data never stored in the database.  
  - Secrets resolved dynamically at runtime via `.env` or Key Vault.  
  - Clear separation of metadata and operational configuration.  

- **Developer Experience**  
  - Simplified connector interfaces and improved error reporting.  
  - Cleaner model relationships for `SourceSystem` and `SourceDataset`.  
  - New code organization: `connectors.py`, `resolver.py`, `ref_builder.py`.

---

#### 🧭 Next: v0.3.0 will focus on automated target model generation and metadata lineage.

---

#### 🧠 Technical Notes  

- Fully decoupled from dbt profiles; all runtime connections and secrets resolved through `elevata_profiles.yaml`.  
- All SQL renderers return expressions as plain text templates — ready for downstream ELT tools or custom runners.  
- Surrogate Key hashing implemented engine-specifically (Postgres pgcrypto / MSSQL HASHBYTES).  
- Supports per-profile Overrides for multi-DB systems (e.g. `sap1`, `sap2` → `sap`).  
- Improved ordering, idempotency and error reporting in import and generation routines.  

---

## [0.1.1] - 2025-10-19

### 🪶 *UI Polish & PostgreSQL Power*

#### Overview  
A refinement release that makes **elevata** smoother and more flexible:  
a polished Django UI meets full **PostgreSQL** support — available via Docker or your own setup.  
Better visuals, faster workflows, and real database choice.

---

#### ✨ Improvements  

- **UI & UX Enhancements**  
  - Polished Django interface with cleaner layouts and spacing  
  - Improved responsiveness and overall visual consistency  
  - Optimized inline interactions and usability tweaks  

- **Database Support**  
  - Full PostgreSQL backend support  
  - Works with Docker Compose or a user-provided instance  
  - Updated settings for seamless configuration and migrations  

- **Developer Experience**  
  - Simplified environment setup (SQLite or PostgreSQL)  
  - Improved local testing through Docker Compose  

---

## [0.1.0] - 2025-10-14

### 🧩 *Metadata Management Comes Alive*

#### Overview  
This release marks a major milestone:  
**elevata** now provides a fully functional, metadata-driven web interface for managing your data platform’s core structures — built with **Django**, **HTMX**, and a clean **Bootstrap 5** theme.  

It’s the first end-to-end usable version:  
from user login → to inline editing → to audit tracking — all running securely and responsively out of the box.

---

#### 🚀 Highlights  

- **Complete Metadata Management Module**  
  - Inline CRUD with audit fields and user tracking  
  - Automatic URL & view generation for all models  

- **Modern UI & UX**  
  - Responsive elevata theme (Bootstrap 5.3)  
  - Autofocus & usability improvements for inline editing  
  - Unified form and grid styling  

- **Security & Reliability**  
  - Integrated authentication (login, logout, password change)  
  - Safe CSRF handling for all HTMX requests  

- **Developer Experience**  
  - Default SQLite backend for easy setup  
  - Clean folder structure: `core/`, `metadata/`, `dbt_project/`  
  - Ready for future extensions (PostgreSQL, dbt, etc.)

---

## [0.0.1] - 2025-10-06

### Added
- Project documentation scaffold (`README.md`)
- License file (`LICENSE`) under AGPLv3
- Notice file (`NOTICE.md`) for third-party licenses
- `.gitignore` for Python and dbt projects
- Placeholder `requirements/base.txt`
- Initial backend support for **DuckDB** (`requirements/duckdb.txt`)
- Base `dbt_project/` folder
