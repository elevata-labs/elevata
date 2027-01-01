# ⚙️ Semantic Layer & Catalog

The Semantic Catalog defines analytical meaning over published Serving datasets. It complements executable Bizcore business logic rather than replacing it. The catalog is an authoring and validation boundary: a valid metadata contract is not evidence that a consumer query has been executed or that the underlying data satisfies a declared cardinality.

## 🔧 1. Semantic Models and Domains

A Semantic Model selects one active Serving Fact Dataset. Its analytical observation level must be described by a confirmed Grain with active components belonging to the Fact Dataset. An optional Semantic Domain groups models by business meaning. A model can be edited while its contract is incomplete; activation alone is not proof of readiness.

## 🔧 2. Semantic Dimensions and Relationships

Define a Semantic Dimension once per Serving dataset. Select its key fields, optional label and exposed attributes. The initialization assistant proposes a single declared Surrogate Key where available, otherwise a declared Business Key; the modeler confirms the selection. It does not infer a business label from column names.

A Relationship connects the model's Fact Dataset to a Dimension by explicit key mappings and declared cardinality. Every Dimension key component must be mapped exactly once using active Fact and Dimension fields. Multiple uses of the same Dimension require distinct business roles, for example Order Date and Shipment Date. Relationship names must be unique within a model.

A semantic Relationship does not create or enforce a physical foreign key, execute a join, or prove uniqueness. Cardinality and key integrity remain part of the underlying data contract.

Dimension keys, hierarchy level keys (including every component of a composite key), and Dimension-side Relationship keys must be declared NOT NULL in Serving. Descriptive attributes, separate labels, Metric source values and Fact-side Relationship fields may be nullable.

The semantic authoring and publication validators enforce the key prerequisite; referenced Serving keys cannot be changed to nullable in the column editor. A compatible upstream change does not become invalid merely because an unchanged nullable Serving attribute is used in the Semantic Layer.

Establish any required non-null result in the appropriate transformation layer and declare its contract explicitly. The author chooses the meaning of any replacement value. elevata does not invent missing members or prove arbitrary expressions NULL-free. A declared non-null field is not proof of actual member uniqueness or a physical constraint on a View.

## 🔧 3. Calendar Definitions and Hierarchies

A Calendar Definition owns a generated Bizcore table. Its Serving view publishes the Calendar through ordinary dataset and column lineage. The definition controls the generated date range, retention and optional fiscal configuration.

A Semantic Dimension uses the published Serving dataset. For a generated Calendar, the existing lineage identifies its Calendar Definition; no separate Calendar association is authored or stored on the Dimension.

Calendar-specific contracts require a confirmed daily Grain and a direct, unchanged Date or Calendar Code identity. Calendar hierarchies and time contexts validate this contract rather than relying on dataset names or DATE datatypes alone. An ambiguous or incomplete source does not establish a valid Calendar contract.

When creating a hierarchy on a generated Calendar Dimension, choose Gregorian, ISO Week or Fiscal (when enabled). elevata initializes the complete detail-to-coarse period path using unchanged Serving column lineage. Period keys and ordering are fixed in the Calendar hierarchy editor; Custom hierarchies remain manually configurable. Missing or ambiguous period keys prevent initialization.

Hierarchy names, descriptions and level labels can be edited without replacing logical identities. Calendar period keys and paths are protected.

A Custom hierarchy referenced by a Metric evaluation context retains its complete ordered key path; remove the context reference before making structural changes. Unreferenced Custom hierarchies support level insertion, key changes, reordering and removal. Entire hierarchies can be deleted when no Metric context references them; the underlying Dimension and Serving dataset remain intact.

Custom hierarchies describe an ordered path from detailed to coarser levels, with one or more key fields and an optional label at each level. A label does not replace the level identity. A custom path is a declared analytical contract, not a proof of functional dependencies between its levels.

A newly created Calendar Definition generates the managed Bizcore table, a directly mapped Serving view and a confirmed daily Serving Grain. The normal load pipeline owns physical Calendar generation and the Serving view uses the normal SQL renderer.

Fixed or rolling year ranges, optional fiscal periods and retention (Keep history or Prune to range) are explicit settings. Physical Calendar initialization and range maintenance are distinct from semantic Time Contexts.

## 🔧 4. Base and Derived Metrics

A Base Metric selects an active Fact Serving Field and a Base Aggregation: SUM, COUNT, COUNT DISTINCT, AVERAGE, MIN or MAX. Numeric and orderable type requirements are validated.

A Derived Metric instead references Metrics from the same model. The editor supports a single reference or two operands combined using addition, subtraction, multiplication or division. Referencing other Derived Metrics permits composition without copying their definitions. Cyclic and retired references are invalid.

For example, Average Selling Price is Sales Amount / Quantity. At a coarser analytical level, the intended ratio is the ratio of the respective evaluated operands, not an unweighted average of previously calculated ratios. Derived Metrics do not define a separate Base Aggregation or Aggregation Overrides.

### 🧩 4.1 Aggregation Overrides

Override the Base Aggregation for individual analysis axes where a different aggregation behavior is required. For example, inventory balances may be summed across products but require the last available value over time.

Each override belongs to one Relationship Role. Add Override offers only roles without an existing override, and Edit changes the aggregation for the existing role. Remove restores the Base Aggregation for that role. First Available and Last Available require a verified Calendar relationship and at least one valid typed Calendar hierarchy; Average requires numeric Metric results. An override requires a many-to-one or one-to-one relationship.

Additivity is derived, not independently authored: valid SUM with no override is additive; SUM with only First/Last Available overrides is semi-additive; other valid Base Metric combinations are non-additive. Invalid contracts yield unknown. This classification describes metadata, not a measured property of the stored data.

### 🧩 4.2 Presentation

Format and Unit are optional presentation metadata, independent of calculation. A single Metric Reference inherits both properties dynamically; addition and subtraction inherit matching values independently. Multiplication and division do not infer presentation. Explicit values override inheritance without changing the calculation or converting units. The effective properties are resolved from the expression, not copied into the derived Metric.

Currency expresses a monetary display preference; an optional Unit such as EUR or CHF identifies the declared currency for presentation. ISO currency codes are recommended, not required. Units may also describe non-monetary quantities.

Presentation does not establish dimensional compatibility, perform conversion, or verify that an aggregated result represents a single currency. For mixed currencies, model the intended conversion or qualified aggregation explicitly before assigning a static currency unit. Dynamic context-dependent currency display is not part of this contract.

### 🧩 4.3 Evaluation Context

The Metric Expression displays operations and their ordered operands, including numerator and denominator for division. Each reference can retain the current evaluation context, remove grouping and filters for one Relationship Role, or roll up to a level of a hierarchy on that Role's Dimension. Other Roles remain unchanged.

The editor offers hierarchy and level selections only for Roll Up. Selecting Current removes an existing override for that Role.

For example, Customer Sales Share references Sales Amount twice. The numerator retains the current Customer context; the denominator removes that Role's grouping and filters. A Roll Up to Year instead selects a declared hierarchy level while leaving other Roles unchanged. Roll Up chooses an analytical level; an Aggregation Override chooses how a Base Metric aggregates along a Role.

### 🧩 4.4 Time Context

A Time Context selects a Calendar Relationship Role, a typed hierarchy, a range and a shift. The editor narrows the available hierarchies and period choices to the selected Role. Rolling ranges additionally require a positive count and a level of the selected hierarchy. Cumulative ranges require the corresponding Gregorian or Fiscal period; ISO Week hierarchies support Current Period and Rolling ranges.

Range choices are Current Period, Year to Date, Quarter to Date, Month to Date and Rolling, subject to the selected hierarchy. Shift choices are No Shift, Previous Period and Previous Year. A single reference can express a cumulative range and a shift together, without duplicating the underlying Metric. Time intent is declarative; the contract does not implicitly select today's date.

## 🔧 5. Lifecycle and reference protection

Relationships can be deleted when no Metric references their Role through an Evaluation Context, Time Context or Aggregation Override, including references from retired Metrics. Deleting a Relationship removes only its owned key mappings; the shared Dimension and Serving datasets remain intact. Remove the dependent Metric contexts or overrides before deleting a protected Role.

Metrics can be deleted when no other Metric references them (including retired Metrics). Deleting a Metric removes its owned expression, contexts and rollup metadata, not its referenced Metrics.

Deleting a Semantic Model removes its complete owned Metric and Relationship graph in one transaction, provided no external references block deletion. Shared Serving datasets, Dimensions, hierarchies and Calendar definitions remain intact. Delete actions require the corresponding authoring permission and explicit confirmation.

A typed Calendar hierarchy may be removed when another valid typed path satisfies an existing First Available or Last Available contract and no explicit reference blocks removal. The last valid path is protected until the dependent override is removed. No redundant hierarchy reference is stored for that purpose. A referenced Custom hierarchy protects its whole ordered key path but allows descriptive changes.

A shared Dimension cannot be removed while Relationships depend on it. A Calendar Definition owns its generated dataset and publication; deletion is guarded by references and the managed architecture contract. Removing the owning definition through the authoring workflow removes the eligible owned dataset metadata, not arbitrary external consumers. Physical warehouse changes remain subject to Architecture Control.

The catalog distinguishes actions that do not apply from actions that are temporarily protected: the former are hidden; the latter remain visible and disabled with an explanation. Protected key fields remain inspectable. Authoring permissions and runtime mode still apply.

## 🔧 6. Validation and control boundary

The catalog validates model Grain, Dimension keys and attributes, Relationships, hierarchies, Metric expressions, Evaluation Contexts, Time Contexts and Aggregation Overrides. Publication validation aggregates those contracts without executing queries. Portable semantic definitions participate in Environment Promotion and architecture change evidence. Semantic changes alone do not imply physical dataset changes.

The authoring contract defines references, aggregation choices, analytical axes, period intent and presentation. The [Semantic Evaluation Contract](semantic_evaluation_contract.md) specifies the required interpretation for supported consumer evaluations, including NULL handling, missing observations, safe division and context resolution.

The catalog itself does not execute these evaluations. A valid catalog entry is not a guarantee of consumer support or evaluated results. These distinctions also apply to examples in this document.

### 🧩 6.1 Consumer Key demand planning

Consumer Keys provide an optional integer representation of hash-based identities for analytical consumers. The original SHA-256 Surrogate Keys in the warehouse remain unchanged.

The Semantic Layer has one global, portable **Use Consumer Keys** configuration, disabled by default. The read-only indicator in the Semantic Catalog shows this setting, not physical readiness.

Planning starts with Relationships of active Semantic Models. A candidate must use the explicitly declared, single-column Serving Surrogate Key of the Dimension, preserved from its Bizcore identity, with a proven generated SHA-256 origin. elevata currently represents its generated hashes as 64-character hexadecimal strings.

Native integer keys and DATE keys remain unchanged. Calendar Relationships retain the date itself, the Calendar Business Key. A compatible Fact field is identified by the declared Relationship, not by a field-name convention.

Multiple Dimensions, Roles and Models consuming the same Bizcore identity share one mapping demand. Unused identities do not create demand.

The consolidated management command `elevata_consumer_key` provides five diagnostic and controlled actions: `plan`, `register`, `physical-plan`, `allocate` and `serving-plan`. Run `python core/manage.py elevata_consumer_key --help` to list them, or append `--help` to an action for its options.

The following command evaluates the configured demand without accessing the warehouse:

```bash
python core/manage.py elevata_consumer_key plan --output consumer_key_plan.json
```

Omit `--output` to print the JSON plan. The file option creates a new file and refuses to overwrite an existing one.

The plan reports `disabled`, `no_demand`, `planned` or `blocked`, with relationship-level explanations and a deterministic metadata fingerprint. The existing Promotion identity resolver supplies the dataset and column references; `has_stable_lineage` distinguishes explicit lineage from name-based identity fallbacks.

Planning is read-only. It neither registers mapping identities nor allocates values, changes warehouse objects or substitutes fields in exports.

### 🧩 6.2 Consumer Key Mapping identity and lifecycle

Each portable Consumer Key Mapping definition is bound to the owning Bizcore Surrogate Key metadata row and has its own immutable Logical Key (UUID). The UUID is independent of dataset and column names and is shared by all Relationships consuming that identity.

A physical rebuild or a temporary absence of demand is not grounds for losing that mapping identity. Disabling Consumer Keys keeps existing registered identities. The plan distinguishes unregistered, registered and retired demands and lists retained definitions separately.

**Changes to source identity** are evaluated against the current provenance. A corrected native/non-hash Relationship remains unchanged; a still-declared hash-shaped Surrogate Key with unproven provenance is blocked.

A different eligible Bizcore identity requests its own mapping. The old one remains available to other consumers or is retained without current demand. Removing an owner detaches its definition, preserving the Logical Key without automatically transferring it to a new field.

The normal authoring workflow registers reviewed demand through Consumer Key Provisioning. For local diagnostics, the equivalent authoring-only command accepts the fingerprint from a fresh read-only plan:

```bash
python core/manage.py elevata_consumer_key register --expected-fingerprint <plan-fingerprint>
```

Registration changes authoring metadata only. It rejects disabled or blocked plans and stale fingerprints. A freshly reviewed repeat reuses the same identities; it does not create warehouse objects or authorize physical provisioning.

Environment Promotion transports the definitions and protects them against reassignment to a different owner. A detached definition is not silently rebound, including when promoting an older release. Recovery of deliberately detached identities is not implemented.

Demand is always re-derived from the current metadata. Pause concurrent metadata edits during review and registration; the fingerprint does not establish a concurrent-edit snapshot guarantee.

### 🧩 6.3 Physical Consumer Key Mapping contract

Mapping tables live in their own technical warehouse namespace, `keymap` by default, alongside the modeled layers. This is not a TargetSchema or an additional modeling layer.

The namespace can be configured per deployment using `ELEVATA_KEYMAP_SCHEMA_NAME`. It follows the existing lowercase Short Name convention (up to 10 characters) and must not collide with a declared warehouse layer/schema or the configured meta schema. Changing the namespace after allocation requires controlled relocation, not reallocation.

Each demanded, registered Logical Key maps to one physical table named `ck_<32 lowercase UUID hex digits>`. The full UUID, rather than a truncated identifier or a dataset/column name, determines the table name.

| Column | Logical type | Contract |
| --- | --- | --- |
| `hash_key` | STRING(64) | NOT NULL, unique, full unchanged hexadecimal SHA-256 identity |
| `consumer_key` | BIGINT | NOT NULL, unique, positive signed 64-bit integer |

Allocation starts at 1 per mapping and appends values above the existing maximum. No previously assigned Consumer Key is reassigned, recycled, truncated or dropped automatically.

An existing table and a valid DDL contract alone do not prove successful allocation, valid comparison semantics, exact hash width/content, uniqueness, concurrency safety, reference coverage or readiness. A missing previously allocated table requires recovery; it must not be silently initialized with different integer values.

Preview the physical contract and dialect-owned schema/table DDL after reviewing and registering the semantic demand:

```bash
python core/manage.py elevata_consumer_key physical-plan --dialect duckdb --output keymap_duckdb.json
```

Omit `--dialect` for the active profile and `--output` to print the JSON. The output is fingerprinted and marked `preview_only` and `execution_ready: false`. Disabled, unused, blocked and not-yet-registered demand yields no schema or table DDL. Retained but undemanded mappings are excluded from a creation preview.

DuckDB, PostgreSQL and SQL Server previews include primary, unique and positive-value constraints. SQL Server uses a nonclustered hash PK with binary collation and a clustered unique Consumer Key index. Other dialects preview structural table DDL without claiming native enforcement of uniqueness or range.

The native Consumer Key lifecycle is supported on DuckDB and SQL Server. Integrated provisioning includes registration, reviewed allocation, automatic refresh of initialized mappings, controlled additive Serving publication and controlled retirement. Regular Serving loads preserve applied Consumer Key fields.

Consumer Key substitution in semantic exports is supported on both platforms. Platform-specific practical verification is described in the respective lifecycle sections.

DDL previews for other platforms do not imply execution support. Each target requires native validation, comparison semantics, namespace ownership, safe append-only allocation and appropriate recovery and concurrency safeguards.

### 🧩 6.4 Consumer Key Provisioning in Architecture Control

Open **Consumer Keys…** in Architecture Control, or follow the corresponding link from the Semantic Catalog. The review is global to the Semantic Layer on the active runtime target, independent of the dataset load scope. It retains contextual back navigation to the entry point.

The review separates configuration, registration, physical readiness and publication. Opening the page does not assign identities, change metadata or create warehouse objects.

Complete the steps required by the current target:

1. **Register and review** records missing portable Mapping identities or reactivates existing ones after confirmation. Existing UUIDs are retained. The next physical review uses those durable identities.  
2. **Provision Consumer Keys** explicitly initializes or extends the physical mappings. The preflight lists mapping tables, initialization/append actions and current and new key counts. An unchanged, verified target requires no execution.  
3. **Publish Consumer Keys to Serving** adds any newly required integer fields to the managed views after a separate review. Subsequent qualifying semantic exports can then substitute these fields automatically.

Physical provisioning requires the current Bizcore identity and hash-origin dataset contracts to be recorded as applied. Complete the ordinary controlled load first if the contracts are missing or stale, and complete initial Serving deployment before publication.

Each confirmed action rechecks the reviewed fingerprint and records a target-scoped Architecture Execution Record with its actor and review/result fingerprints. Blocked or unsupported reviews cannot be confirmed. Existing assigned keys are preserved and unrelated data models are not rebuilt.

Controlled provisioning requires the authoring runtime and an active DuckDB or SQL Server target. Registration requires Semantic Layer change permission; review and provisioning require TargetDataset change permission. The review also remains reachable for retirement of previously published fields when the configuration is disabled.

### 🧩 6.5 Controlled Consumer Key allocation

Physical allocation operates on registered demand and the declared Bizcore identities. It does not rewrite Serving objects, Fact relationships or semantic exports.

The read-only preflight verifies the physical key contract, owner identity values, existing mappings and target-bound runtime evidence. A genuinely new mapping requires explicit first-init authorization. Allocation appends missing distinct hashes in deterministic hash order, starting at one or after the greatest previously assigned key. Existing assignments are unchanged, including entries whose source members have disappeared.

The Provisioning page is the regular control boundary on DuckDB and SQL Server. The following local management command is available for diagnostics and reviewed allocation (PowerShell):

```powershell
cd core
python manage.py elevata_consumer_key allocate --initialize --output ../keymap_allocation_initial_plan.json
$fingerprint = (Get-Content ../keymap_allocation_initial_plan.json -Raw | ConvertFrom-Json).fingerprint
python manage.py elevata_consumer_key allocate --initialize --execute --expected-fingerprint $fingerprint --output ../keymap_allocation_initial_result.json
python manage.py elevata_consumer_key allocate --output ../keymap_allocation_repeat_plan.json
```

The command uses the selected active target. Use `--target-system` to select it explicitly. Run from the same working directory as the normal elevata runtime if the connection string contains a relative DuckDB file path (typically `core`).

Execute only after reviewing a `ready` preflight; resolve any `blocked` issues first. The command allocates registered mappings against existing, materialized Bizcore owners; it is not authorization to provision Serving fields.

Subsequent allocations follow the same review and execution process, without `--initialize` for already initialized mappings. A repeat without new identities should report `no_changes`.

**Allocation evidence and recovery.** The execution fingerprint binds the reviewed demand, target, existing mappings and candidate set. All writes for an allocation occur in one native transaction. Complete key-set and content-fingerprint checks protect existing assignments, not just row counts or the maximum key.

On SQL Server, allocation requires native ordered `STRING_AGG` support (SQL Server 2017 or later, database compatibility level 110 or higher). The runtime verifies the exact hexadecimal domain, binary comparison semantics, physical index and constraint contract, and connected server/database identity. Its evidence records a dialect-specific digest version.

A database-scoped, transaction-owned application lock coordinates Consumer Key writers. Held native table locks protect the inspected owner and mapping rows during the transaction. Concurrent conflicting operations may wait or stop rather than commit an unverified allocation.

Native allocation and repeat preflight have been practically verified on DuckDB and SQL Server against materialized Bizcore identities.

The separate, target-scoped `consumer_key_allocation_state.json` artifact in the architecture state directory records the mapping evidence and an in-flight allocation marker. Preserve it together with the mapping tables across backups, restores and rebuilds.

Allocation refuses missing or altered previously recorded mappings, unregistered physical mapping tables and unresolved in-flight evidence. Never remove runtime evidence or use `--initialize` to repair a lost mapping; recover and reconcile the original mapping instead. Automated recovery is not provided. Loss of both the mapping and its runtime evidence cannot be detected from those two stores alone.

### 🧩 6.6 Serving field binding

A generated Serving Consumer Key field represents the combination of an original Serving field and a Mapping Identity. One Fact field can participate in Relationships to different dimension identities; each independent identity requires its own mapping lookup. Multiple Roles using the same original field and Mapping Identity share a binding.

Technical field aliases consist of `ck_` and a 32-character naming fingerprint of the portable field identity and Mapping UUID. They are checked for collisions and preserve their identity when the same qualified binding is reintroduced. The **Field mappings** detail in Consumer Key Provisioning shows the original Serving fields, generated field names and corresponding Bizcore datasets.

The native candidate renderer uses the existing canonical logical SELECT of each demanded managed Serving view as a derived relation. Consumer Key lookups are appended as LEFT JOINs outside that complete SELECT. Existing columns, filters, aggregation, distinctness and the declared analytical Grain are not redefined.

A separate generated BIGINT field is appended for each distinct field and Mapping Identity pair. A null original key remains null. Non-null hashes without a mapping are reported explicitly and do not receive fabricated keys.

### 🧩 6.7 Serving candidate and relationship preflight

From the normal runtime working directory (typically `core`), use the read-only diagnostics:

```powershell
python manage.py elevata_consumer_key serving-plan --inspect --output ../consumer_key_serving_plan.json
python manage.py elevata_consumer_key serving-plan --render --output ../consumer_key_serving_render.json
python manage.py elevata_consumer_key serving-plan --render --inspect --output ../consumer_key_serving_candidate_inspection.json
```

Without flags, `serving-plan` evaluates metadata only. On DuckDB, `--inspect` verifies allocation evidence and inspects existing Serving objects for null, unmapped, duplicate and distinct identity values.

On DuckDB and SQL Server, `--render` alone renders prospective view definitions without opening the warehouse; `--render --inspect` inspects the prospective projection and its relationship coverage.

For performance diagnostics, add `--timings` to `--render --inspect`. Phase durations are written to the diagnostic console (stderr), separately from the JSON report and its deterministic fingerprint.

With both flags, the diagnostic uses the selected target's applied baseline and inspects the generated candidate SELECTs against applied upstream objects. It compares the original projected schema and row counts, checks generated BIGINT fields and measures null, unmapped and distinct values. SQL containing a resolved runtime pepper is withheld from the artifact; native queries remain internal. Runtime-dependent placeholders cannot be invented for inspection.

On SQL Server, the result-set contract includes native type arguments, nullability and collation. The lookup uses binary hash comparison with an exact-length guard. Inspection also checks valid hexadecimal values and verifies that native and binary comparison semantics do not collapse distinct identities. All checks use native scalar counts and mapping evidence; no warehouse rows are transferred for comparison.

**Relationship coverage.** The candidate inspection compares original-hash and prospective Consumer Key membership for each planned semantic Relationship. Reused physical field pairs are inspected once. Calendar and other unchanged Relationships are not substituted or inspected by this diagnostic.

The coverage checks distinguish missing mappings from mapped but absent current Dimension members, detect duplicate or null Dimension identities and detect changed relationship membership or a match to a different member. They also verify that the relationship probe accounts for the complete candidate Fact row count.

An existing orphan is reported rather than silently repaired.

**Architecture State preflight.** The prospective state represents generated fields as system-managed, nullable Consumer Key column contracts; no editable TargetColumn metadata is created. The ordinary Architecture Diff and Migration Planner must produce only the eligible managed view replacement actions. Missing or stale recorded declared dataset contracts block the review.

The prospective projection is idempotent. A qualified reduction in demand changes only the derived fields in the projected contract; it does not authorize removal from applied views.

The diagnostic output includes `relationship_coverage_status`, `architecture_preview` and `deployment_preflight`. A `verified_for_review` preflight means that the candidate, relationship checks and scoped declared baseline comparison succeeded in this diagnostic. Coverage gaps or unavailable evidence prevent that result.

The diagnostic creates no view, changes no mapping values and does not advance recorded Architecture State. Its verification is not a deployment approval or a guarantee against concurrent data and metadata changes. The controlled publication additionally verifies the actual applied view contracts before permitting native DDL.

Native candidate inspection has been practically verified on DuckDB and SQL Server.

### 🧩 6.8 Controlled additive Serving publication

After all demanded mappings are verified, Consumer Key Provisioning on DuckDB and SQL Server offers a separate **Serving publication** review. A managed view must already exist, match its recorded declared dataset contract and agree with the canonical currently applied SELECT (including existing Consumer Keys) in native schema and observed row multiset. The complete candidate relationship coverage must pass.

On DuckDB and SQL Server, the same read-only publication review is available through the management command:

```powershell
python manage.py elevata_consumer_key serving-plan --publication-review --output ../consumer_key_publication_review.json
```

The SQL Server review revalidates mapping evidence on the bound target and compares the existing view's native result-set contract and complete row multiset. It uses signed row multiplicities rather than distinct-only set differences, including exact byte values and lengths for character and binary fields. Unsupported comparison types or unavailable evidence block the review. The SQL Server catalog must identify an ordinary managed view with readable definition evidence and compatible creation options. Indexed views, schema-bound views, views with triggers and views with special options such as a check option are not eligible.

The read-only review does not authorize view replacement. Execution requires explicit confirmation of the reviewed fingerprint.

The review distinguishes three field counts:

- **Generated fields** — all Consumer Key fields in the candidate projection.  
- **New fields** — additions that require publication.  
- **Retained fields** — previously published fields no longer demanded by the current Semantic Layer.

An unchanged applied projection is reviewed as **Published · Verified**. New Relationships using existing bindings need no view replacement. New mapping namespaces require registration and allocation before publication.

For additional demand, the candidate preserves the exact order and identities of previously applied generated fields, then appends missing fields. Previously published but currently undemanded fields in an affected view are retained and their mappings verified. Views entirely outside current demand are left untouched.

**Publish Consumer Keys to Serving** confirms the reviewed fingerprint and active target. Only views requiring additions are replaced, together in one native warehouse transaction, after repeating the physical and coverage checks on the bound target. SQL Server uses `ALTER VIEW` and verifies that the native view identity remains unchanged. Original fields, rows, SHA-256 identities, assigned key values and unchanged Calendar Relationships are preserved.

Publication review and controlled additive publication have been practically verified on DuckDB and SQL Server.

Only the affected managed view dataset contracts advance in the recorded Architecture State; unrelated applied datasets and the previously recorded semantic contract are not adopted or amended. The Architecture Execution Record lists only views actually replaced.

**Execution and recovery.** Publish during an exclusive operational window: pause other loads and metadata edits. Native DDL is transactional, but the warehouse and the external Architecture State file cannot commit in a common transaction.

A durable `consumer_key_serving_publication_pending.json` recovery marker is written before DDL and cleared only after applied state advancement. If the marker remains, ordinary load execution and publication stop; keep the evidence and reconcile the native views and recorded state before retrying. Do not delete the marker simply to bypass the guard.

New demand is not automatically published by regular loads or exports. An enabled export with eligible Consumer Key demand requires verified publication of the current global demand. Existing reports retain their published bindings. Controlled retirement is a separate operation.

### 🧩 6.9 Automatic Bizcore refresh and applied projection

On DuckDB and SQL Server, successful execution of a Bizcore dataset automatically refreshes its already initialized Consumer Key mappings in the normal load path, including controlled loads and scheduler-managed dataset execution. The refresh takes place after owner SQL has completed and before the dataset reports success. It does not require downstream Serving view re-creation.

The refresh considers only mappings owned by that dataset and needed by either current registered semantic demand or **published demand** on the active runtime target. Published demand comes from system-managed fields in the recorded applied Architecture State, not the global setting.

Removing semantic demand or disabling Consumer Keys therefore does not stop maintenance of an already published mapping. A retained registration with neither current nor published demand is not refreshed.

**Applied vs. desired projection.** On DuckDB and SQL Server, regular Serving loads use the applied projection on the selected runtime target, not current semantic demand. They verify the existing mapping evidence and physical generated-field contract; reuse checks the projected structure. Only exact required mapping relations are admitted by the SQL guard. New fields require controlled publication; removal requires controlled retirement.

Use the metadata-only diagnostic to resolve the already published fields independently of the global configuration:

```bash
python core/manage.py elevata_consumer_key serving-plan --applied
```

Projected fields record the Mapping UUID and original portable column identity. These reproduce the deterministic alias. Older applied contracts without this binding evidence can be resolved by matching the exact aliases against registered mapping identities and Serving field identities without changing recorded state.

Ambiguous, missing or detached bindings, incompatible changes to an applied source field, conflicting physical projections and unrecorded generated aliases require controlled reconciliation rather than an implicit rebind, removal or adoption.

**First initialization and failure handling.** A new absent mapping without allocation evidence is deferred as `initialization_required`. Use the controlled provisioning review or the reviewed allocation command for first initialization; a normal load is not authorization to create a mapping. A published mapping always requires existing allocation evidence and cannot be deferred as a new initialization.

A missing previously allocated mapping, an existing table without matching evidence, invalid identities or inconsistent allocation evidence stop the owner load outcome and block dependent execution. The owner SQL and mapping allocation use separate native transactions: a failed mapping refresh does not imply the owner SQL was rolled back. Review the evidence and target before retrying.

Execution summaries and snapshots record refresh status, allocated count, deferred initialization count, timing and proof fingerprint where available. The load summary also reports the number of published mappings. A repeat owner load without new identities should report `no_changes` and zero allocations.

Automatic refresh and applied projection have been practically verified on DuckDB and SQL Server through regular Bizcore and Serving loads. SQL Server has also been verified with an additional source identity arriving through the regular load. The subsequent read-only preflight confirms that the new key belongs to the existing namespace and no further allocation is required.

Maintenance of retained published mappings has also been practically verified on DuckDB while the global option is disabled.

### 🧩 6.10 Controlled Serving retirement

When the current Semantic Layer no longer demands a previously published field, it remains part of the target's applied contract until explicitly retired. Removing a Relationship or disabling Consumer Keys does not remove any physical fields.

Consumer Key Provisioning reviews all retained fields, including those in views entirely outside current semantic demand. The review remains accessible while Consumer Keys are disabled if there is applied publication evidence. Complete outstanding registration, allocation and publication first; blocked or incomplete demand never authorizes retirement.

**Retire listed Consumer Key fields** is a distinct, removal-only, explicitly confirmed global action on the selected runtime target. Only the listed fields without current demand can be retired.

Previously exported models or other consumers may still reference those fields. elevata cannot prove their external usage has ended. Confirm only after migrating or retiring all affected consumers. Pause other loads and metadata edits during the operation.

The retirement plan verifies applied dataset contracts and mapping evidence. It proves that the candidate removes only the listed generated columns, preserving all other columns and the complete row multiset. On DuckDB and SQL Server, affected managed views are replaced in one native warehouse transaction. SQL Server verifies exact remaining native result-set contracts, compares signed row multiplicities and uses `ALTER VIEW` with the same native view identity checks as additive publication. The operation never recreates a missing view.

The read-only retirement review is also available through the management command:

```powershell
python manage.py elevata_consumer_key serving-plan --retirement-review --output ../consumer_key_retirement_review.json
```

A `ready` result lists exactly the fields eligible for retirement. It does not remove any fields or authorize a later execution without renewed verification.

The same durable publication recovery marker and Architecture State writer lock protect the cross-store transition. A distinct Architecture Execution Record identifies the removed aliases. A stale review or uncertain state blocks execution.

Mapping definitions, tables and previously assigned values are never deleted or recycled by retirement. If demand later returns, the existing mapping is reused and its original generated field identity is published again through the ordinary controlled publication flow.

Controlled retirement has been practically verified on DuckDB and SQL Server, including preservation of mapping identities and assigned values. On SQL Server, republication after retirement has also been practically verified: an existing Power BI report refreshed successfully without reimporting TMDL and retained its representative analytical results.

## 🔧 7. Consumer metadata contract

The internal consumer contract service builds a versioned, JSON-compatible representation of a Semantic Model after canonical publication validation. It includes Serving bindings, Grain, Dimensions, Relationships, hierarchies, Calendar definitions, Metrics, expression nodes, evaluation and time contexts, aggregation overrides and effective presentation. Expression operands retain their declared positions; numeric literals are represented as decimal strings to preserve precision.

Semantic entities use their Logical Keys. Serving dataset and field references use the existing Promotion identity resolver, including its name-based fallbacks. Physical schema and dataset names are separate from logical identity. The contract does not contain connection credentials or execute queries. It is not a consistent-read snapshot guarantee or a consumer capability certification.

### 🧩 7.1 Read-only Consumer API

Consumers can retrieve the same canonical contract used by the TMDL adapter through versioned JSON endpoints in the authoring runtime. Model URLs use the portable Semantic Model Logical Key (UUID), not the local database ID.

| Method | Endpoint | Result |
| --- | --- | --- |
| GET | `/metadata/api/semantic/v1/models/` | Active models with Logical Key, name and description. |
| GET | `/metadata/api/semantic/v1/models/<logical_key>/` | Complete validated consumer contract, without an additional response envelope. |
| GET | `/metadata/api/semantic/v1/models/<logical_key>/validation/` | Canonical validation result with `valid` and `issues`. |

The API uses the existing Django login session and the same complete set of read permissions as the TMDL export, including Systems. Sign in to elevata and open the model list URL in the same browser to discover model keys. Authenticated clients can use an established Django session; no separate token authentication is provided by this API.

Use HTTPS for remote access and protect session credentials. Anonymous requests follow the existing login redirect. Authenticated users without the required permissions receive HTTP 403. Responses from the API are not cacheable; the promotion-target runtime does not expose these endpoints.

An active model in the list is not necessarily valid for publication. The detail endpoint returns HTTP 409 with validation messages instead of a contract when publication validation fails, including for retired models. The validation endpoint returns HTTP 200 with `valid: false` and diagnostic issues in such cases.

Issue object IDs are local diagnostic references, not portable identities. Unknown model keys return HTTP 404. HEAD is also supported; mutation methods are not accepted.

The API returns declared semantic metadata, not approved deployment evidence, warehouse data, connection bindings or credentials. A valid contract does not establish consumer compatibility, physical data readiness or access rights to warehouse data.

Avoid concurrent metadata editing while retrieving a contract; separate requests do not share a snapshot. Consumers remain responsible for platform-specific binding, authorization and native execution.

## 🔧 8. TMDL model export

The Semantic Catalog generates a model definition in Tabular Model Definition Language (TMDL), a model language defined by Microsoft, from a validated consumer contract. The artifact is intended for use in compatible analytical environments, such as a new Microsoft Power BI Desktop report. Model import, data access, analytical execution and visualization remain the responsibility of the consuming platform.

### 🧩 8.1 Export from the Semantic Catalog

Open a Semantic Model and select **Export TMDL** in Consumer Integration. The export requires read permissions for the Semantic Model, its related semantic object types, Serving metadata and Systems.

Select the Target System. The active runtime target is selected by default when available. The binding is resolved from the selected target and active profile without changing the execution target.

Use **Connection details and optional overrides** only when the connection cannot be resolved or Power BI needs a different endpoint. Enter endpoint parameters, never credentials. Select **Review export** to inspect the effective connection, adapter compatibility and datatype range limitations.

Semantic publication validity alone does not establish consumer compatibility.

Select **Download TMDL** to download the reviewed script. If the generated script, binding or range limitations change, review the new result before downloading. The export does not persist a server-side file or change metadata.

When requested Consumer Keys are eligible for the model, the export performs read-only verification of the published Serving projection and mapping coverage on the selected runtime target. Credentials remain in Power BI.

### 🧩 8.2 Target platform capabilities

The common TMDL adapter renders the semantic model and derives its Import field scope independently of the platform. Each supported target dialect provides its own native Power Query source binding.

Selective field projection applies to every supported TMDL binding, independently of Consumer Key support.

| Target platform | Power BI Import binding | Validation | Consumer Key substitution |
| --- | --- | --- | --- |
| SQL Server | SQL Server connector | Native import and refresh verified, including Consumer Keys and representative analytical results in Power BI Desktop | Supported |
| Databricks SQL | Databricks connector | Native import and refresh verified, including selective field projection | Not supported |
| Fabric Warehouse | SQL endpoint (Preview) | Automated rendering tests; native import and refresh not verified | Not supported |
| DuckDB | Explicit ODBC DSN (Preview) | Power BI Desktop import and refresh verified in development | Supported (Preview adapter) |
| Other target platforms | Not supported | — | Not supported |

Databricks requires a server hostname, HTTP path and explicit catalog. The HTTP path may be specified with or without a leading slash; the export uses the canonical slash-prefixed form.

The binding navigates the catalog, Serving schema and view using the dialect's physical schema and view names. Semantic table names and published column names remain unchanged.

Fabric Warehouse requires its SQL endpoint and warehouse name. Its binding is Preview: native import and refresh have not been verified. DirectQuery and Direct Lake are outside the Import adapter capabilities.

DuckDB uses a client-configured ODBC DSN. Configure the 64-bit DuckDB ODBC driver and DSN on the Power BI client for the exact persistent warehouse file of the selected runtime target. The runtime file path is not a DSN and is not embedded in the exported script. elevata cannot verify the client-side DSN configuration.

The binding imports only the required fields using a dialect-quoted SELECT through Power Query `Odbc.Query`. Each generated connection requests `access_mode=read_only`, allowing separate Power BI reader processes to avoid competing for a write lock.

Pause warehouse loads before refreshing. If file locking prevents a refresh, close other Power BI sessions and any read/write DuckDB connections before retrying. Power BI import and refresh with Consumer Keys have been verified in development; the ODBC adapter remains Preview, even when Consumer Keys are disabled.

Native import, refresh and representative analytical results have been verified on SQL Server and Databricks SQL using the same semantic model definition. This is not a guarantee of identical source data, universal analytical coverage or numerical equality across platforms. Validate the actual data and model in your own environment.

### 🧩 8.3 Command-line export

The equivalent local command `elevata_export_tmdl` requires a trusted local operator and a Semantic Model Logical Key. Select a modeled Target System to resolve the connection from the active profile. The command creates a new file and does not overwrite existing files.

```powershell
python core/manage.py elevata_export_tmdl --model-key <uuid> --target-system <target> --output model.tmdl
```

Optional endpoint overrides use `--server` and `--database` for SQL Server and Fabric, or `--server`, `--http-path` and `--catalog` for Databricks. DuckDB requires `--dsn <client-dsn>` and a modeled target. An explicit SQL Server binding without a modeled target remains supported for models without requested Consumer Key substitution. Client connection overrides do not change the runtime target used for Consumer Key verification.

```powershell
python core/manage.py elevata_export_tmdl --model-key <uuid> --server <server> --database <database> --output model.tmdl
```

### 🧩 8.4 Supported models

The exporter supports one Serving Fact Dataset and optional Serving Dimensions connected by single-key n:1 Relationships. Each Relationship Role receives its own native table, named after the analytical role, even when multiple roles use the same Serving view. The generated relationship filters from the Dimension to the Fact.

The exporter derives its Import field scope from the canonical Semantic Model. In Dimensions, it imports explicitly published attributes, the declared label and member key, and fields required by declared hierarchies. In the Fact, it imports only Base Metric source fields and Relationship source keys. A Fact with only constant Metrics and no Relationships uses its confirmed Grain fields as a physical row carrier.

Fact source columns and Dimension keys that serve solely as technical relationship keys are hidden in the native report model; explicitly published attributes, labels and hierarchy fields remain visible. Hidden columns are not a security boundary.

Unselected and unused Serving fields are neither imported nor checked against TMDL datatype capabilities. The canonical Consumer API still exposes the full active Serving field inventory as metadata, so other consumers can derive their own supported projections.

Label and attribute classifications are not separate native presentation properties. Composite Relationship keys and other cardinalities are rejected. Calendar roles require a qualified single daily key and a typed hierarchy. Physical key uniqueness, matching values, text comparison semantics and unmatched-member behavior must be verified in the consuming platform. Independent role tables may increase import storage.

### 🧩 8.5 Automatic Consumer Key substitution

The canonical Semantic Model and its original Relationship field identities remain unchanged. With **Use Consumer Keys** enabled, an export with eligible hash Relationships verifies the published Serving projection on the selected runtime target. Review and download both recheck that evidence. Pause concurrent loads and metadata editing during export review and download.

Unprovisioned, stale, unsupported or blocked eligible demand prevents export. A model requesting substitution requires verified publication of the current global demand, including any newly required fields. The exporter does not silently revert to hashes.

Models without eligible demand keep their ordinary export path. To export a model with eligible hash Relationships on a target without native Consumer Key support, deliberately disable the global **Use Consumer Keys** configuration. This requests the original key representation in new exports; it does not remove existing published fields on other targets.

For each eligible Relationship the adapter selects the published generated BIGINT source field on both sides. With one unambiguous mapping, the **original semantic field identity and name** are preserved in the exported model; the physical `sourceColumn` points to the generated technical field.

Attributes, labels, hierarchy levels and Count/Count Distinct Metrics referencing that identity share the same integer column. The original hash is not additionally imported. Relationship-only fields remain hidden while explicitly selected Dimension fields remain visible; a visible identity or hierarchy member displays its integer representative.

Consumer Keys are identities, not numeric amounts. Arithmetic or order-dependent base aggregations on that identity are rejected. Independent mapping namespaces use separate technical relationship fields. Non-relationship references with ambiguous mapping identity are rejected rather than silently selecting a mapping.

Calendar DATE Relationships, other unchanged keys and the canonical Consumer API contract remain unchanged. The original warehouse hash remains available in the Serving view; if it is needed as a separate consumer attribute, define it explicitly in another field without that relationship role.

Consumer Key substitution supports the native SQL Server connector and the DuckDB ODBC Preview adapter. Client connection parameters and runtime target verification are separate: an endpoint override or DSN may address the same warehouse differently from the runtime connection. The export verifies the published keys only on the selected runtime target; it never verifies the client-side connection or forwards runtime credentials to an overridden endpoint.

For SQL Server, the export warns when the client endpoint differs from, or cannot be matched to, the resolved runtime endpoint. Confirm that the endpoint configured for Power BI reaches the same warehouse before importing or refreshing the model. Credentials and client-side network resolution remain the responsibility of the consuming application.

Publication and export remain separate actions: successful publication makes generated integer fields available for automatic substitution in a subsequent verified export. Disabling the feature changes the requested representation in new exports, but does not remove published fields used by existing reports.

### 🧩 8.6 Metrics and evaluation contexts

All six Base Aggregations are supported on qualified fields. SUM, AVERAGE, MIN and MAX preserve missing values; COUNT and COUNT DISTINCT exclude blank values and return zero in an evaluated empty context.

Derived Metrics support references to other Metrics, numeric literals within the exact native numeric range, and arithmetic on numeric results. Each operand is evaluated independently in its effective context. Arithmetic propagates BLANK and division by zero returns BLANK. Numeric operations use native Tabular arithmetic and its result types, not arbitrary-precision decimal arithmetic.

Division explicitly converts the numerator to a double-precision floating-point value before native safe division. This avoids premature four-place rounding of a fixed-decimal numerator divided by an integer. The result is approximate, particularly for large values; subsequent calculations are subject to native numeric precision and range. Imported fixed-decimal fields and Base Aggregations retain their existing type mappings.

Current preserves the incoming context. Remove clears analytical filters on the selected Relationship Role table while retaining other roles. The exporter does not define or deploy security policies; enforce access restrictions in the consuming environment.

Roll Up lifts filters from finer levels of the selected hierarchy and preserves its resolved ancestor path. A context at the target level or a coarser level is retained rather than drilled down. The native grouped level takes precedence; for explicit filter-only contexts, the finest directly filtered level defines the incoming level.

Roll Up requires an explicit context on the selected single-key hierarchy. A lift must identify one nonblank ancestor at each retained level. Filters on other columns of the same Role, missing hierarchy contexts and ambiguous ancestor selections produce an evaluation error. Other Relationship Roles remain unchanged. For reports using Roll Up, provide an appropriate hierarchy context for totals or omit totals without one.

### 🧩 8.7 Native metric presentation

Integer, Decimal, Currency and Percentage are supported as native numeric display formats. Currency uses grouping and two decimal places without inferring a currency symbol or code.

Unit is optional literal suffix text, for example EUR, kg or kWh/100 km. A Unit without a Format uses a grouped numeric display with up to 15 optional decimal places; without either property the native default applies. Existing integer, decimal and percentage formats use their declared display precision. Percentage already supplies a percent sign; leave Unit empty unless an additional suffix is intended.

The exporter applies these settings to the native measure format string, not to its expression or datatype. Numeric values remain numeric; the display may be rounded or overridden by report visuals. Number separators depend on consumer locale.

Unsupported formats and units with non-printable characters, outer whitespace, double quotes or backslashes are rejected rather than silently altered. The exporter neither validates ISO currency codes nor derives a currency from row values or filter context.

### 🧩 8.8 Native aggregation overrides

The exporter supports one Aggregation Override per Base Metric. First Available and Last Available require a typed Calendar with a daily DATE key. The Base Aggregation is evaluated separately for each date in the effective context. The earliest or latest nonblank result is selected in chronological order, retaining the filters on all other roles.

Totals are evaluated independently at their own context. For example, Last Available on inventory is not the sum of each product's independently selected last observation. No missing value is replaced, and no earlier observation is carried forward to the selected date.

Average evaluates the Base Aggregation for each member identified by the selected Dimension's declared single key. It returns an unweighted mean of the nonblank member results, not an average of Fact rows or displayed hierarchy subtotals. Numeric results are converted to double precision for the mean. As with other native floating-point operations, the result is approximate.

An evaluated zero is eligible. COUNT and COUNT DISTINCT return zero in an evaluated empty member context, so those results also participate in the override. If no eligible nonblank result exists, the override returns BLANK. An unmatched or blank member in the effective axis produces an evaluation error instead of being assigned an arbitrary value or position.

Multiple overrides on one Metric and First/Last Available on Calendar Code keys are rejected at export. The consumer does not infer a different member grain or a precedence between overrides. Verify physical key integrity, hierarchy dependencies and results in the consuming platform.

### 🧩 8.9 Custom hierarchies

Custom hierarchies are exported as native Tabular hierarchies on each Relationship Role table. The declared detail-to-coarse path is reversed for native coarse-to-detail drill-down. Hierarchy and level names retain their declared meaning.

Each level must have one supported key field (string, integer, bigint or date). Its optional label must be the same field as its key. Composite level keys and distinct labels are rejected rather than replacing the analytical identity with a display value.

The exporter does not establish physical functional dependencies, member uniqueness or custom business sorting. Verify the hierarchy path and grouped results in the consuming platform.

### 🧩 8.10 Calendar hierarchies

Validated Gregorian, ISO Week and enabled Fiscal hierarchies are represented as native hierarchies on each Calendar Role table. Each level uses its declared single period key, not an inferred date hierarchy or a month name. Date or Calendar Code is supported as the daily key, with a matching Fact field type.

The generated Calendar supplies year-qualified, zero-padded month and week keys and year-qualified quarter keys. Their ascending natural order is chronological. Visual sorting remains a consumer responsibility; no custom sort or distinct label mapping is generated.

Order Date and Shipment Date can reference the same Serving Calendar independently. Each role receives its own table, hierarchy paths and active relationship. Calendar coverage, daily key uniqueness and matched Fact dates require physical verification.

The export provides hierarchy navigation without relying on native date-table certification or automatically generated date hierarchies.

### 🧩 8.11 Time Contexts

Time Contexts are evaluated against the selected Role's daily DATE key. Current Period preserves the selected dates. Gregorian and Fiscal hierarchies support Year to Date, Quarter to Date and Month to Date. Rolling supports typed Calendar levels, including ISO weeks and ISO week years.

The effective date selection must be explicit, nonempty and contiguous. Its latest date is the anchor for cumulative ranges. An unfiltered Calendar, a selection with gaps or an unmatched blank member does not establish a valid anchor. The generated measure reports an evaluation error rather than inferring a date or substituting a zero.

Previous Period requires exactly one complete period in the selected typed hierarchy, including a single date. Previous Year uses the corresponding complete Gregorian or Fiscal period in the preceding year. A single leap day without a counterpart is rejected. Shifts are resolved before cumulative or rolling ranges; arbitrary partial-period shifts and ISO Week Previous Year are not supported.

Rolling includes the ending period and enough preceding complete periods to reach the declared count. Its shifted anchor must fall on the last day of the ending period. The supported count is 1 through 100000, subject to the native date domain and physical Calendar coverage.

A required range must contain every daily date. The measure checks coverage before evaluating the referenced Metric and reports an error for an incomplete range.

Only the selected Calendar Role is replaced; other Role filters remain effective unless explicitly changed by a separate Evaluation Context. A Remove or Roll Up combined with a Time Context on the same Metric Reference and Role is rejected at export.

Calendar Code keys are supported for relationships and hierarchy navigation but not for Time Context evaluation. Date coverage and native evaluation must be verified with the actual imported Calendar. For reports using Time Contexts, provide explicit date filters for totals or omit totals without a meaningful temporal anchor.

### 🧩 8.12 Datatypes and precision

Integer, string, Boolean, date and bounded fixed-point decimal fields are supported for import. SUM and AVERAGE require numeric fields. MIN and MAX accept numeric and date fields. COUNT and COUNT DISTINCT accept numeric, date and Boolean fields. String aggregations are rejected because native text comparison and blank handling may differ from the source.

Decimal fields require scale at most four and at most fifteen integer digits. Fields with fifteen integer digits have a declared range exceeding the native fixed-decimal range (-922337203685477.5808 to 922337203685477.5807); the export reports this limitation. Actual values must fit that range.

The exporter requests native fixed-decimal conversion without a floating-point fallback or explicit rounding policy. Physical import precision, overflow behavior and aggregate range safety are not established by metadata compatibility and must be verified in the consuming platform.

### 🧩 8.13 Model import and execution boundary

In Microsoft Power BI Desktop, disable Auto date/time for the current file before applying the script in the TMDL view of a **new empty report**. Configure credentials and refresh. The script uses native Import mode and reads the declared Serving views.

The export is not a synchronization mechanism for existing reports. Use only a database identity authorized for the exported fields; the export does not implement row-level security or propagate source security into the imported copy.

Run either export while metadata is not being edited. Verify data refresh and actual analytical results in the consuming platform. Model validity does not establish physical data readiness or numerical range safety.

## 🔧 9. Related documents

- [Semantic Evaluation Contract](semantic_evaluation_contract.md)  
- [Bizcore - Business Semantics by Design](bizcore.md)  
- [Grain and Identity Contracts](grain_and_identity.md)  
- [Environment Promotion](environment_promotion.md)  
- [Architecture Control Plane](architecture_control_plane.md)

---

© 2025-2027 elevata - Technical Documentation
