# elevata®

<p align="center">
  <img src="https://raw.githubusercontent.com/elevata-labs/elevata/main/docs/elevata_logo.png" alt="elevata logo" width="130"/>
</p>

**elevata® is an Architecture Runtime for modern data platforms.**

It turns **metadata into deterministic, executable data architecture** - from source integration through governed transformation and business logic to analytical semantics and native consumption.

**From Source to Insight. Driven by Metadata.**

SQL becomes an artifact. Architecture becomes metadata.

---

## ⚡ What elevata enables

The same metadata-defined architecture can be rendered, reviewed, and executed consistently on:

Snowflake · Databricks · Fabric · MSSQL · Postgres · DuckDB · BigQuery

Transformation logic is defined once, independently of the target platform. Each dialect translates this generic logic into native SQL - without rewriting business logic or introducing dialect-specific modeling.

elevata separates:

- **Logical architecture**  
- **Dialect rendering**  
- **Execution backend**

This makes data architecture portable, reproducible, governable, and auditable.

**Functional Portability. Native Execution. Maximum Achievable Safety.**

## License & Dependencies

[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](https://github.com/elevata-labs/elevata/blob/main/LICENSE)
[![Built with Django](https://img.shields.io/badge/Built%20with-Django-092E20?logo=django)](https://www.djangoproject.com/)
[![Frontend: HTMX](https://img.shields.io/badge/Frontend-HTMX-3366CC?logo=htmx)](https://htmx.org/)
[![UI: Bootstrap 5](https://img.shields.io/badge/UI-Bootstrap%205-7952B3?logo=bootstrap)](https://getbootstrap.com/)

---

## 🧭 What is elevata?

elevata is an **Architecture Runtime** for metadata-defined data platforms.

It models datasets, lineage, contracts, governance, and execution semantics as explicit metadata.

From these definitions, elevata derives deterministic Target Generation Plans and SQL Logical Plans, creates immutable architecture releases for controlled Environment Promotion, renders dialect-owned SQL, reviews architecture changes, and executes platform-native pipelines through controlled runtime scopes.

Target metadata generation, schema evolution, incremental loads, historization, approvals, and execution evidence are planned, validated, and applied deterministically.

<p align="center">
  <img src="https://raw.githubusercontent.com/elevata-labs/elevata/main/docs/elevata_overview.png" alt="elevata UI preview" width="900"/>
  <br/>
  <em>elevata user interface spanning Architecture Catalog, Architecture Control, Query Builder, and Semantic Catalog.</em>
</p>


## ✨ Why elevata is different

Most data platforms encode architecture implicitly in SQL and pipeline code.

elevata makes architecture explicit.

- Metadata defines behavior.  
- Dialects own SQL shape.  
- Control makes changes reviewable and auditable.  
- Execution is deterministic, observable, and evidence-based.

The result is governed, explainable, portable, and executable data architecture.

AI can assist in designing architecture. Explicit, machine-readable metadata gives people and AI systems a shared architectural foundation. **AI does not eliminate the need for explicit architecture. It makes explicit architecture even more valuable.**

---

> *Modern data platforms often fail not because of missing tools, but because*  
> *architecture, lineage, and governance are encoded implicitly in SQL and pipeline code.*  
> *elevata exists to make these concerns explicit, declarative, and reproducible.*

---

## 🧩 Architecture Overview

The core elevata architecture pipeline consists of five explicitly separated layers:

1. **Metadata Model**  
2. **Controlled Target Metadata Generation**  
3. **Deterministic SQL Logical Plan**  
4. **Dialect Rendering**  
5. **Platform-Native Execution**

Each layer has its own contract. A Target Generation Plan describes metadata mutation; a SQL Logical Plan describes the query that is rendered and executed. Environment Promotion is a separate cross-environment control boundary that moves immutable portable metadata releases between authoritative metadata environments.

The physical architecture separates **raw**, **stage**, **rawcore**, **bizcore** and **serving**. The Semantic Catalog defines analytical meaning over Serving datasets, independently of a specific consumer. A canonical metadata contract and qualified native model exports connect that meaning to external analytical environments without introducing another physical data layer or a universal query engine.

---

## 🔎 Source Metadata Import Review

elevata makes source metadata import reviewable.

Metadata import results explain what was discovered across SQLAlchemy-backed systems, files and REST sources.  
Instead of showing only that columns were processed, elevata distinguishes whether source columns were created, actually changed, unchanged, removed, or need manual review.

This gives users immediate confidence after import:

- **Created** columns are new in elevata metadata.  
- **Changed** columns existed before and now differ from the previous technical metadata state.  
- **Unchanged** columns were checked and still match the previous metadata state.  
- **Removed** columns no longer exist in the imported source shape.  
- **PK columns** show detected primary key candidates.  
- **Needs review** highlights skipped datasets or unresolved metadata decisions.

The import review is deterministic, transient and read-only as a report. It does not introduce a new wizard, does not persist import history, and does not change the existing source import semantics.

---

## 🚦 Source & Ingestion Readiness

elevata makes the handoff from source metadata into executable architecture inspectable before load execution.

For each SourceDataset, Source Ingestion Readiness evaluates metadata-defined conditions such as lifecycle and integration scope, Raw landing intent, native or external ingestion mode, integrated SourceColumns, active Raw TargetDataset links, file or REST configuration shape, JSON paths and incremental policy requirements.

Readiness is expressed through transparent states:

- **Ready** - no blocking or warning signal is present.  
- **Attention** - metadata contains a blocking or warning signal that should be resolved or reviewed.  
- **Not applicable** - the dataset is inactive, outside integration scope, or intentionally uses direct or federated access without elevata-managed Raw landing.  
- **Unavailable** - the dataset cannot be evaluated as a valid source architecture object.

The same readiness semantics appear on SourceDataset detail pages, in the Architecture Catalog Source Systems view, in the Catalog Portfolio and in Source-to-Raw handoffs on the Catalog Map.

Readiness is deterministic and read-only. It does not connect to sources, resolve secrets, read files, call REST endpoints, import metadata, edit configuration or execute loads.

---

## 🏷️ Metadata Naming Guidance

elevata supports deterministic Metadata Naming Guidance while editing TargetColumns.

Guidance is derived from existing column mappings and previously used target names. It helps modelers reuse project-specific naming decisions without AI, without a global dictionary and without enforcing naming rules.

For direct source inputs, elevata uses the technical SourceColumn name. For upstream target inputs, it uses the immediate upstream TargetColumn name, so guidance follows the current modeling step instead of tracing back to the original source-system field.

Naming Guidance focuses on rawcore and bizcore technical naming decisions. Serving-layer friendly names and historized rawcore datasets are excluded from recommendation evidence.

Recommended names can be applied directly from the TargetColumn inline editor, but they remain advisory. Existing validation, collision checks and rename handling stay authoritative.

---

## 📐 Query Builder

elevata keeps complex transformation logic **explicit in metadata instead of hiding it in platform-specific SQL**.

The Query Builder separates relational query shape from calculated values: **FILTER, AGGREGATE, UNION, and WINDOW** define transformation steps, while structured Expressions define calculated values and predicates through platform-neutral contracts. Joins remain explicit dataset relationships so lineage and execution dependencies stay visible.

The visual Query Structure canvas follows the actual graph order and supports position-aware **Add, Move, and Remove** operations. Every graph mutation is validated against downstream query contracts and fails closed when a change would make the transformation invalid.

Compatible **JOIN** extension, modification and removal, and compatible output-column evolution protect established downstream contracts. The Grain Analyzer provides structural evidence without silently confirming business meaning. Declared Business Keys and adopted or generated Surrogate Keys are distinct from Grain.

UNION branches converge through an explicit output contract. Reconciliation highlights valid mappings, safe same-name matches, stale mappings and datatype conflicts; safe matches add only missing deterministic mappings and never overwrite explicit user decisions.

Advanced Bizcore and Serving logic remains portable and reviewable:

- filters and calculated values use structured expression contracts rather than embedded SQL  
- aggregates support explicit group keys and measures, including ordered `STRING_AGG`, `COUNT(*)`, `SUM`, `AVG`, `MIN`, and `MAX`  
- window functions support partitioning, ordering, explicit frames, ranking, navigation, and windowed aggregates  
- UNION and UNION ALL compose independently shaped branches under one stable output schema  
- query-derived output contracts stay synchronized with physical materialization  
- SQL Preview uses deterministic structure-aware formatting for nested queries, joins, predicates, windows and unions without changing executable SQL semantics  

The same metadata-defined logic compiles into a vendor-neutral Logical Plan and is rendered by the active dialect. SQL remains inspectable, but it is the **artifact of the architecture - not the place where the architecture is defined**.

---

## 🧭 Semantic Layer

The Semantic Catalog defines analytical meaning over Serving datasets. Models bind a confirmed Fact Grain to reusable Dimensions through explicit Relationship Roles. Calendar Definitions generate managed Bizcore tables and their Serving views; typed hierarchies provide verified period contracts. Base and Derived Metrics define aggregation, arithmetic, presentation and evaluation contexts, including time intelligence and axis-specific Aggregation Overrides.

Semantic metadata is validated, reference-protected and included in architecture change evidence and portable release definitions. It is distinct from physical data transformation and does not itself execute consumer queries.

The canonical consumer contract is available through a versioned, read-only session-authenticated API. TMDL export translates qualified models into native analytical artifacts. Instead of importing the complete Serving field inventory, it imports only the fields required by the declared Dimensions, Relationships, hierarchies and Metrics. This avoids transferring and storing unused fields in the analytical model.

Technical fields required for evaluation may remain hidden in the report model; the complete Serving field inventory remains available through the canonical metadata API.

Optional **Consumer Keys** provide compact, persistent BIGINT representatives of eligible SHA-256 identities without replacing the canonical warehouse keys. On DuckDB and SQL Server, Architecture Control supports verified allocation, automatic refresh of initialized mappings, controlled Serving publication and explicit retirement. Supported exports substitute the published integer fields automatically while preserving semantic field identities and Relationship definitions.

Together, selective Import and integer relationships enable lean analytical models while protecting canonical identity. Representative Power BI development measurements and their boundaries are documented in the [Changelog](https://github.com/elevata-labs/elevata/blob/main/CHANGELOG.md).

Power BI Import is the first reference consumer. SQL Server and Databricks SQL bindings have been verified with native import and refresh; DuckDB uses an ODBC/DSN Preview binding, also verified with Power BI Desktop import and refresh. Fabric Warehouse remains Preview (automated rendering tests; native import and refresh not yet verified). Consumer Key substitution is supported on SQL Server and DuckDB only. Other target bindings are not currently supported for TMDL.

Canonical validity, consumer compatibility, physical data readiness and actual analytical results remain separate checks. See [Semantic Layer & Catalog](https://github.com/elevata-labs/elevata/blob/main/docs/semantic_layer.md).

**Define once. Deploy across platforms. Consume natively.**

---

## 🧭 Architecture Catalog

elevata provides a read-only Architecture Catalog for discovering metadata-defined executable architecture from **Source Systems through Target Datasets to Data Products**.

Catalog, Portfolio, Insights and Map views bring together ownership, lineage, contracts, readiness, lifecycle, health, execution evidence and Architecture Control state. Source views expose ingestion readiness and Raw landing intent; Target Dataset views expose architecture and runtime posture; Data Product views derive trusted-consumption readiness from Serving-layer metadata and evidence.

Catalog Detail also provides bounded, read-only **Architecture Quality Review** and **Reference Integrity Review**. These diagnostics inspect loaded target data against metadata-defined expectations without repairing data, creating reference members or mutating architecture. Controlled load execution remains responsible for enabled reference-member handling.

The Catalog does not edit metadata or execute loads. It is the discovery and trust surface for the architecture managed elsewhere by Target Generation, Environment Promotion, Architecture Control and runtime execution.

---

## 🧭 Architecture Control

elevata makes target metadata generation and physical architecture changes reviewable before mutation or execution.

**Controlled Target Generation** turns source-to-target generation into an immutable, inspectable contract:

```text
Source Metadata
  ↓
Target Generation Plan + Review
  ↓
Generation Approval, when required
  ↓
Guarded Target Metadata Apply
  ↓
Architecture Change Report
  ↓
Architecture Approval
  ↓
Controlled or Scheduler Execution
```

Generation Approval and Architecture Approval remain intentionally separate: one authorizes the reviewed metadata mutation, the other authorizes the resulting physical architecture change.

Architecture State, Change Reports, Approval Artifacts, Execution Impact Plans, immutable Execution Run Plans, Planned Architecture State snapshots, structured outcomes and Execution Records expose deterministic fingerprints, policy decisions, review decisions and execution evidence. Architecture Review Briefing summarizes scope, change volume, policy posture, blocking signals and reviewer focus before approval or execution.

Generated TargetDatasets that leave the eligible source scope are retained as inactive architecture history rather than being deleted. If they become eligible again, the same metadata objects are reactivated. Execution manifests, Run Plans and runtime tasks remain active-only.

Applied Architecture State advances atomically for successfully executed scopes. Incomplete column contracts remain unknown until verified; administrative reconciliation can attest established contracts without modifying warehouse data. Identity changes and unsafe physical evolution remain subject to explicit safeguards.

The on-demand **Initial Load** review allows eligible incremental datasets to be processed in full once, within the selected execution scope and with the ordinary runtime guards intact. Existing history is preserved by default; a destructive reset of affected history requires explicit review and confirmation. Subsequent loads retain the configured incremental policies. See [Architecture Control Plane](https://github.com/elevata-labs/elevata/blob/main/docs/architecture_control_plane.md).

This keeps CI checks, scheduler integration, approvals, execution guardrails, architecture-state comparison and exact state finalization inside one controlled runtime model.

---

## 💻 Execution

Pipelines are executed dataset-driven and lineage-aware.

Execution supports full loads, Rawcore incremental merge and historization, qualified Bizcore full-source merge, schema evolution, controlled reference members, and structured load logging. Bizcore identity and optional delete detection are governed by explicit completeness and safety contracts. External Raw landing tables are protected by physical contract checks and supported non-destructive schema evolution.

Behavior is deterministic and observable.

**Native execution extends to data movement.** Qualified relational RAW loads use platform-specific transports: Arrow for DuckDB, COPY for PostgreSQL, ODBC parameter arrays for SQL Server, adaptive streaming or Parquet load jobs for BigQuery, and native JSON binding or Parquet COPY INTO for Databricks. Generated Calendar loads use dialect-aware write batching. These paths preserve the modeled data contract, extraction scope and execution evidence rather than introducing a separate transformation engine. Transport selection respects physical capabilities; a failed write does not trigger a replay through an alternative writer. See [Load SQL Architecture](https://github.com/elevata-labs/elevata/blob/main/docs/load_sql_architecture.md) and [Target Backends](https://github.com/elevata-labs/elevata/blob/main/docs/target_backends.md).

Schema drift is reconciled through Architecture MigrationPlan-driven materialization:  
renames, adds, type evolution and controlled rebuilds are derived from architecture state, while destructive changes remain explicitly policy-gated.

Scheduler-managed execution is bound to an immutable **Execution Run Plan**. The plan fixes the active dataset scope, execution order, Execution Impact decisions, review context, and architecture fingerprints for one batch. It is stored together with a matching **Planned Architecture State** snapshot.

Each dataset task validates its metadata against the planned snapshot and writes structured scheduler-step outcome evidence. Finalization advances the recorded Architecture State only after every required outcome succeeds, and it persists exactly the architecture applied by that run. Metadata changes made after Run Plan creation remain visible as post-plan drift and become input for a new run rather than silently redefining the active one.

Execution manifests, Run Plans, and dataset tasks contain active TargetDatasets only. Inactive generated targets remain reviewable architecture history but cannot re-enter execution implicitly.

Controlled Reference Members complement modeled rawcore references. Default members are maintained as artificial fallback rows, inferred members can be created during child dataset loads when a modeled TargetDatasetReference explicitly enables them, and Default Member Fallback can map still-unresolved child reference keys to the parent default member. Parent datasets remain authoritative: a later parent full load can replace inferred members with real source-backed rows. When controlled reference completion is enabled, referenced parent datasets become execution dependencies so parent readiness is enforced before child loads.

---

## 🚀 Environment Promotion

elevata extends deterministic control across separate metadata environments through **Controlled Environment Promotion**.

```text
Release → Review → Approve → Deploy → Audit
```

The authoring runtime captures one immutable portable Architecture Release, compares it with the current TEST / PROD metadata state through an authenticated headless Promotion Target Runner, approves one exact deterministic Promotion Plan, binds Release + Plan + Approval into an immutable Deployment Package, rejects live target drift, applies metadata transactionally, and records exact convergence evidence on the target.

DEV does not switch its metadata database connection to TEST or PROD and does not need target metadata DB credentials. Runtime profiles, providers, secrets, concrete connection strings, paths and pepper values remain environment-local.

Environment Promotion deploys **metadata only**. The resulting physical architecture is reviewed independently through Architecture Control in the target environment.

Three approval boundaries remain distinct:

- **Generation Approval** - authorizes one exact Source-to-Target metadata mutation inside an environment  
- **Environment Promotion Approval** - authorizes one exact release-to-environment metadata deployment  
- **Architecture Approval** - authorizes one exact resulting physical architecture change

---

## 📚 Example Workflow

1. Import or define source metadata, lineage, contracts, and execution semantics  
2. Review source metadata import outcomes before generation  
3. Open **Review target generation** and inspect the dependency-ordered **raw**, **stage**, and **rawcore** sequence  
4. Review the exact Source-to-Target plan, create a Generation Approval where required, and apply the plan through guarded metadata mutation  
5. Create an immutable **Architecture Release** from the converged authoring metadata  
6. Use **Environment Promotion** to review the release against TEST / PROD, approve the exact Promotion Plan, build an immutable Deployment Package, check live target drift, deploy metadata, and audit convergence evidence  
7. Discover the resulting architecture from Source Systems through Target Datasets to Data Products using Catalog, Portfolio, Insights, and Map  
8. Inspect generated SQL, lineage, contracts, health, quality review, reference integrity, and execution evidence  
9. Review the target environment's resulting physical architecture changes through Architecture Review Briefing and approve them through Architecture Control  
10. Bind scheduler-managed runs to an immutable Execution Run Plan and Planned Architecture State  
11. Execute approved or unchanged active scopes deterministically on your target platform  
12. Finalize structured outcomes so recorded Architecture State advances only after successful execution  
13. Audit execution through Run Plan evidence, Architecture Execution Records, load logs, snapshots, and target-side Promotion History  
14. Define confirmed Fact Grain, Dimensions, Relationship Roles, hierarchies and Metrics over Serving datasets  
15. Optionally review, provision and publish integer Consumer Keys on a supported runtime target  
16. Validate the Semantic Model, retrieve its canonical contract or export a supported native model, and verify physical readiness and analytical results in the consumer

---

## 🔮 Roadmap

elevata evolves along five strategic axes:

**1. Architecture Discovery & Trust**  
Keeping executable architecture discoverable across lineage, contracts, readiness, quality and evidence.

**2. Controlled Runtime Operation**  
Strengthening identity protection, reference integrity, safe architecture evolution and recoverable execution across environments.

**3. Source & Ingestion Readiness**  
Keeping source onboarding, ingestion modes, external landing contracts and federated access explicit and inspectable.

**4. Platform Coverage & Runtime Hardening**  
Improving dialect capabilities, physical safety and reproducible execution across supported platforms.

**5. Semantic Portability & Native Consumption**  
Extending qualified consumer bindings and native Consumer Key support beyond DuckDB and SQL Server, with Databricks SQL and Fabric Warehouse as the next planned platforms.

---

## 📖 Getting Started & Documentation

Explore elevata, set up your first environment, and discover how metadata-defined architecture becomes executable.

**[Getting Started](https://github.com/elevata-labs/elevata/blob/main/docs/getting_started.md)** · [Documentation](https://github.com/elevata-labs/elevata/blob/main/docs/index.md) · [Changelog](https://github.com/elevata-labs/elevata/blob/main/CHANGELOG.md)

---

## ♟️ Architecture, Strategy & Publications

Explore the architectural principles, conceptual foundations, and strategic direction behind elevata:

- [elevata Platform Strategy](https://github.com/elevata-labs/elevata/blob/main/docs/strategy/elevata_platform_strategy.md)  
- [Architecture Runtime Manifesto](https://github.com/elevata-labs/elevata/blob/main/publications/architecture-runtime-publication/architecture-runtime-manifesto.md)  
- [Why Modern Data Platforms Need an Architecture Runtime](https://github.com/elevata-labs/elevata/blob/main/publications/architecture-runtime-publication/architecture-runtime-essay.md)

These publications explain why modern data platforms need metadata-defined, deterministic, controllable, executable, and auditable architecture.

---

## 🛡️ Data Privacy (GDPR/DSGVO)

elevata itself does not require personal data.  
If used with customer datasets, responsibility for compliance remains with the implementing organisation.  
The system supports pseudo-key hashing and consistent pseudonymisation-oriented strategies via its hashing DSL.

---

## 📌 Open Source & Professional Services

elevata® is an independent open-source software project created and maintained by Ilona Tag.

The software is released under the **GNU Affero General Public License v3 (AGPL-3.0)** and remains available for use by any organization under the terms of that license.

Professional services related to **Data Platform Architecture, Architecture Control, implementation, elevata adoption, and enablement** are offered separately by Ilona Tag.

The availability of professional services does not change the open-source nature or licensing of elevata.

For professional services, see [ilonatag.de](https://ilonatag.de).

---

## 🧾 License & Trademark Notice

© 2025-2027 Ilona Tag - All rights reserved.  
**elevata®** is an open-source software project for metadata-defined data architecture.

elevata® is a registered trademark in Germany.  
Other product names, logos, and brands mentioned here are property of their respective owners.

Released under the **GNU Affero General Public License v3 (AGPL-3.0)**.  
See [LICENSE](https://github.com/elevata-labs/elevata/blob/main/LICENSE) for terms and [NOTICE.md](https://github.com/elevata-labs/elevata/blob/main/NOTICE.md) for third-party license information.