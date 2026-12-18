# ⚙️ Semantic Layer & Catalog

The Semantic Catalog defines analytical meaning over published Serving datasets. It complements executable Bizcore business logic rather than replacing it. The catalog is an authoring and validation boundary: a valid metadata contract is not evidence that a consumer query has been executed or that the underlying data satisfies a declared cardinality.

## 🔧 1. Semantic Models and Domains

A Semantic Model selects one active Serving Fact Dataset. Its analytical observation level must be described by a confirmed Grain with active components belonging to the Fact Dataset. An optional Semantic Domain groups models by business meaning. A model can be edited while its contract is incomplete; activation alone is not proof of readiness.

## 🔧 2. Semantic Dimensions and Relationships

Define a Semantic Dimension once per Serving dataset. Select its key fields, optional label and exposed attributes. The initialization assistant proposes a single declared Surrogate Key where available, otherwise a declared Business Key; the modeler confirms the selection. It does not infer a business label from column names.

A Relationship connects the model's Fact Dataset to a Dimension by explicit key mappings and declared cardinality. Every Dimension key component must be mapped exactly once using active Fact and Dimension fields. Multiple uses of the same Dimension require distinct business roles, for example Order Date and Shipment Date. Relationship names must be unique within a model.

A semantic Relationship does not create or enforce a physical foreign key, execute a join, or prove uniqueness. Cardinality and key integrity remain part of the underlying data contract.

Dimension keys, hierarchy level keys (including every component of a composite key), and Dimension-side Relationship keys must be declared NOT NULL in Serving. Descriptive attributes, separate labels, Metric source values and Fact-side Relationship fields may be nullable. The semantic authoring and publication validators enforce the key prerequisite; referenced Serving keys cannot be changed to nullable in the column editor. A compatible upstream change does not become invalid merely because an unchanged nullable Serving attribute is used in the Semantic Layer.

Establish any required non-null result in the appropriate transformation layer and declare its contract explicitly. The author chooses the meaning of any replacement value. elevata does not invent missing members or prove arbitrary expressions NULL-free. A declared non-null field is not proof of actual member uniqueness or a physical constraint on a View.

## 🔧 3. Calendar Definitions and Hierarchies

A Calendar Definition owns a generated Bizcore table. Its Serving view publishes the Calendar through ordinary dataset and column lineage. The definition controls the generated date range, retention and optional fiscal configuration.

A Semantic Dimension uses the published Serving dataset. For a generated Calendar, the existing lineage identifies its Calendar Definition; no separate Calendar association is authored or stored on the Dimension.

Calendar-specific contracts require a confirmed daily Grain and a direct, unchanged Date or Calendar Code identity. Calendar hierarchies and time contexts validate this contract rather than relying on dataset names or DATE datatypes alone. An ambiguous or incomplete source does not establish a valid Calendar contract.

When creating a hierarchy on a generated Calendar Dimension, choose Gregorian, ISO Week or Fiscal (when enabled). elevata initializes the complete detail-to-coarse period path using unchanged Serving column lineage. Period keys and ordering are fixed in the Calendar hierarchy editor; Custom hierarchies remain manually configurable. Missing or ambiguous period keys prevent initialization.

Hierarchy names, descriptions and level labels can be edited without replacing logical identities. Calendar period keys and paths are protected. A Custom hierarchy referenced by a Metric evaluation context retains its complete ordered key path; remove the context reference before making structural changes. Unreferenced Custom hierarchies support level insertion, key changes, reordering and removal. Entire hierarchies can be deleted when no Metric context references them; the underlying Dimension and Serving dataset remain intact.

Custom hierarchies describe an ordered path from detailed to coarser levels, with one or more key fields and an optional label at each level. A label does not replace the level identity. A custom path is a declared analytical contract, not a proof of functional dependencies between its levels.

A newly created Calendar Definition generates the managed Bizcore table, a directly mapped Serving view and a confirmed daily Serving Grain. The normal load pipeline owns physical Calendar generation and the Serving view uses the normal SQL renderer. Fixed or rolling year ranges, optional fiscal periods and retention (Keep history or Prune to range) are explicit settings. Physical Calendar initialization and range maintenance are distinct from semantic Time Contexts.

## 🔧 4. Base and Derived Metrics

A Base Metric selects an active Fact Serving Field and a Base Aggregation: SUM, COUNT, COUNT DISTINCT, AVERAGE, MIN or MAX. Numeric and orderable type requirements are validated. A Derived Metric instead references Metrics from the same model. The editor supports a single reference or two operands combined using addition, subtraction, multiplication or division. Referencing other Derived Metrics permits composition without copying their definitions. Cyclic and retired references are invalid.

For example, Average Selling Price is Sales Amount / Quantity. At a coarser analytical level, the intended ratio is the ratio of the respective evaluated operands, not an unweighted average of previously calculated ratios. Derived Metrics do not define a separate Base Aggregation or Aggregation Overrides.

### 🧩 Aggregation Overrides

Override the Base Aggregation for individual analysis axes where a different aggregation behavior is required. For example, inventory balances may be summed across products but require the last available value over time.

Each override belongs to one Relationship Role. Add Override offers only roles without an existing override, and Edit changes the aggregation for the existing role. Remove restores the Base Aggregation for that role. First Available and Last Available require a verified Calendar relationship and at least one valid typed Calendar hierarchy; Average requires numeric Metric results. An override requires a many-to-one or one-to-one relationship.

Additivity is derived, not independently authored: valid SUM with no override is additive; SUM with only First/Last Available overrides is semi-additive; other valid Base Metric combinations are non-additive. Invalid contracts yield unknown. This classification describes metadata, not a measured property of the stored data.

### 🧩 Presentation

Format and Unit are optional presentation metadata, independent of calculation. A single Metric Reference inherits both properties dynamically; addition and subtraction inherit matching values independently. Multiplication and division do not infer presentation. Explicit values override inheritance without changing the calculation or converting units. The effective properties are resolved from the expression, not copied into the derived Metric.

Currency expresses a monetary display preference; an optional Unit such as EUR or CHF identifies the declared currency for presentation. ISO currency codes are recommended, not required. Units may also describe non-monetary quantities.

Presentation does not establish dimensional compatibility, perform conversion, or verify that an aggregated result represents a single currency. For mixed currencies, model the intended conversion or qualified aggregation explicitly before assigning a static currency unit. Dynamic context-dependent currency display is not part of this contract.

### 🧩 Evaluation Context

The Metric Expression displays operations and their ordered operands, including numerator and denominator for division. Each reference can retain the current evaluation context, remove grouping and filters for one Relationship Role, or roll up to a level of a hierarchy on that Role's Dimension. Other Roles remain unchanged. The editor offers hierarchy and level selections only for Roll Up. Selecting Current removes an existing override for that Role.

For example, Customer Sales Share references Sales Amount twice. The numerator retains the current Customer context; the denominator removes that Role's grouping and filters. A Roll Up to Year instead selects a declared hierarchy level while leaving other Roles unchanged. Roll Up chooses an analytical level; an Aggregation Override chooses how a Base Metric aggregates along a Role.

### 🧩 Time Context

A Time Context selects a Calendar Relationship Role, a typed hierarchy, a range and a shift. The editor narrows the available hierarchies and period choices to the selected Role. Rolling ranges additionally require a positive count and a level of the selected hierarchy. Cumulative ranges require the corresponding Gregorian or Fiscal period; ISO Week hierarchies support Current Period and Rolling ranges.

Range choices are Current Period, Year to Date, Quarter to Date, Month to Date and Rolling, subject to the selected hierarchy. Shift choices are No Shift, Previous Period and Previous Year. A single reference can express a cumulative range and a shift together, without duplicating the underlying Metric. Time intent is declarative; the contract does not implicitly select today's date.

## 🔧 5. Lifecycle and reference protection

Relationships can be deleted when no Metric references their Role through an Evaluation Context, Time Context or Aggregation Override, including references from retired Metrics. Deleting a Relationship removes only its owned key mappings; the shared Dimension and Serving datasets remain intact. Remove the dependent Metric contexts or overrides before deleting a protected Role.

Metrics can be deleted when no other Metric references them (including retired Metrics). Deleting a Metric removes its owned expression, contexts and rollup metadata, not its referenced Metrics. Deleting a Semantic Model removes its complete owned Metric and Relationship graph in one transaction, provided no external references block deletion. Shared Serving datasets, Dimensions, hierarchies and Calendar definitions remain intact. Delete actions require the corresponding authoring permission and explicit confirmation.

A typed Calendar hierarchy may be removed when another valid typed path satisfies an existing First Available or Last Available contract and no explicit reference blocks removal. The last valid path is protected until the dependent override is removed. No redundant hierarchy reference is stored for that purpose. A referenced Custom hierarchy protects its whole ordered key path but allows descriptive changes.

A shared Dimension cannot be removed while Relationships depend on it. A Calendar Definition owns its generated dataset and publication; deletion is guarded by references and the managed architecture contract. Removing the owning definition through the authoring workflow removes the eligible owned dataset metadata, not arbitrary external consumers. Physical warehouse changes remain subject to Architecture Control.

The catalog distinguishes actions that do not apply from actions that are temporarily protected: the former are hidden; the latter remain visible and disabled with an explanation. Protected key fields remain inspectable. Authoring permissions and runtime mode still apply.

## 🔧 6. Validation and control boundary

The catalog validates model Grain, Dimension keys and attributes, Relationships, hierarchies, Metric expressions, Evaluation Contexts, Time Contexts and Aggregation Overrides. Publication validation aggregates those contracts without executing queries. Portable semantic definitions participate in Environment Promotion and architecture change evidence. Semantic changes alone do not imply physical dataset changes.

The authoring contract defines references, aggregation choices, analytical axes, period intent and presentation. The [Semantic Evaluation Contract](semantic_evaluation_contract.md) specifies the required interpretation for supported consumer evaluations, including NULL handling, missing observations, safe division and context resolution. The catalog itself does not execute these evaluations. A valid catalog entry is not a guarantee of consumer support or evaluated results. These distinctions also apply to examples in this document.

## 🔧 7. Consumer metadata contract

The internal consumer contract service builds a versioned, JSON-compatible representation of a Semantic Model after canonical publication validation. It includes Serving bindings, Grain, Dimensions, Relationships, hierarchies, Calendar definitions, Metrics, expression nodes, evaluation and time contexts, aggregation overrides and effective presentation. Expression operands retain their declared positions; numeric literals are represented as decimal strings to preserve precision.

Semantic entities use their Logical Keys. Serving dataset and field references use the existing Promotion identity resolver, including its name-based fallbacks. Physical schema and dataset names are separate from logical identity. The contract does not contain connection credentials or execute queries. It is not a consistent-read snapshot guarantee or a consumer capability certification.

### 🧩 Read-only Consumer API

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

### 🧩 Export from the Semantic Catalog

Open a Semantic Model and select **Export TMDL** in Consumer Integration. The export requires read permissions for the Semantic Model, its related semantic object types, Serving metadata and Systems.

Select the Target System. The active runtime target is selected by default when available. The binding is resolved from the selected target and active profile without changing the execution target.

Use **Connection details and optional overrides** only when the connection cannot be resolved or Power BI needs a different endpoint. Enter endpoint parameters, never credentials. Select **Review export** to inspect the effective connection, adapter compatibility and datatype range limitations.

Semantic publication validity alone does not establish consumer compatibility.

Select **Download TMDL** to download the reviewed script. If the generated script, binding or range limitations change, review the new result before downloading. The export does not connect to the target database, persist a server-side file or change metadata. Credentials remain in Power BI.

### 🧩 Target platform capabilities

The common TMDL adapter renders the semantic model independently of the platform. Each supported target dialect provides its own native Power Query source binding.

| Target platform | Power BI Import binding | Validation |
| --- | --- | --- |
| SQL Server | SQL Server connector | Native import and refresh verified |
| Databricks SQL | Databricks connector | Native import and refresh verified |
| Fabric Warehouse | SQL endpoint (Preview) | Automated rendering tests; native import and refresh not verified |
| Other target platforms | Not supported | — |

Databricks requires a server hostname, HTTP path and explicit catalog. The HTTP path may be specified with or without a leading slash; the export uses the canonical slash-prefixed form.

The binding navigates the catalog, Serving schema and view using the dialect's physical schema and view names. Semantic table names and published column names remain unchanged.

Fabric Warehouse requires its SQL endpoint and warehouse name. Its binding is Preview: native import and refresh have not been verified. DirectQuery and Direct Lake are outside the Import adapter capabilities.

Native import, refresh and representative analytical results have been verified on SQL Server and Databricks SQL using the same semantic model definition. This is not a guarantee of identical source data, universal analytical coverage or numerical equality across platforms. Validate the actual data and model in your own environment.

### 🧩 Command-line export

The equivalent local command `elevata_export_tmdl` requires a trusted local operator and a Semantic Model Logical Key. Select a modeled Target System to resolve the connection from the active profile. The command creates a new file and does not overwrite existing files.

```powershell
python core/manage.py elevata_export_tmdl --model-key <uuid> --target-system <target> --output model.tmdl
```

Optional endpoint overrides use `--server` and `--database` for SQL Server and Fabric, or `--server`, `--http-path` and `--catalog` for Databricks. An explicit SQL Server binding without a modeled target is also supported.

```powershell
python core/manage.py elevata_export_tmdl --model-key <uuid> --server <server> --database <database> --output model.tmdl
```

### 🧩 Supported models

The exporter supports one Serving Fact Dataset and optional Serving Dimensions connected by single-key n:1 Relationships. Each Relationship Role receives its own native table, named after the analytical role, even when multiple roles use the same Serving view. The generated relationship filters from the Dimension to the Fact.

All active Serving fields are imported, including the declared dimension keys, labels and attributes. Label and attribute classifications are not separate native presentation properties. Composite Relationship keys and other cardinalities are rejected. Calendar roles require a qualified single daily key and a typed hierarchy. Physical key uniqueness, matching values, text comparison semantics and unmatched-member behavior must be verified in the consuming platform. Independent role tables may increase import storage.

### 🧩 Metrics and evaluation contexts

All six Base Aggregations are supported on qualified fields. SUM, AVERAGE, MIN and MAX preserve missing values; COUNT and COUNT DISTINCT exclude blank values and return zero in an evaluated empty context.

Derived Metrics support references to other Metrics, numeric literals within the exact native numeric range, and arithmetic on numeric results. Each operand is evaluated independently in its effective context. Arithmetic propagates BLANK and division by zero returns BLANK. Numeric operations use native Tabular arithmetic and its result types, not arbitrary-precision decimal arithmetic.

Division explicitly converts the numerator to a double-precision floating-point value before native safe division. This avoids premature four-place rounding of a fixed-decimal numerator divided by an integer. The result is approximate, particularly for large values; subsequent calculations are subject to native numeric precision and range. Imported fixed-decimal fields and Base Aggregations retain their existing type mappings.

Current preserves the incoming context. Remove clears analytical filters on the selected Relationship Role table while retaining other roles. The exporter does not define or deploy security policies; enforce access restrictions in the consuming environment.

Roll Up lifts filters from finer levels of the selected hierarchy and preserves its resolved ancestor path. A context at the target level or a coarser level is retained rather than drilled down. The native grouped level takes precedence; for explicit filter-only contexts, the finest directly filtered level defines the incoming level.

Roll Up requires an explicit context on the selected single-key hierarchy. A lift must identify one nonblank ancestor at each retained level. Filters on other columns of the same Role, missing hierarchy contexts and ambiguous ancestor selections produce an evaluation error. Other Relationship Roles remain unchanged. For reports using Roll Up, provide an appropriate hierarchy context for totals or omit totals without one.

### 🧩 Native metric presentation

Integer, Decimal, Currency and Percentage are supported as native numeric display formats. Currency uses grouping and two decimal places without inferring a currency symbol or code.

Unit is optional literal suffix text, for example EUR, kg or kWh/100 km. A Unit without a Format uses a grouped numeric display with up to 15 optional decimal places; without either property the native default applies. Existing integer, decimal and percentage formats use their declared display precision. Percentage already supplies a percent sign; leave Unit empty unless an additional suffix is intended.

The exporter applies these settings to the native measure format string, not to its expression or datatype. Numeric values remain numeric; the display may be rounded or overridden by report visuals. Number separators depend on consumer locale.

Unsupported formats and units with non-printable characters, outer whitespace, double quotes or backslashes are rejected rather than silently altered. The exporter neither validates ISO currency codes nor derives a currency from row values or filter context.

### 🧩 Native aggregation overrides

The exporter supports one Aggregation Override per Base Metric. First Available and Last Available require a typed Calendar with a daily DATE key. The Base Aggregation is evaluated separately for each date in the effective context. The earliest or latest nonblank result is selected in chronological order, retaining the filters on all other roles.

Totals are evaluated independently at their own context. For example, Last Available on inventory is not the sum of each product's independently selected last observation. No missing value is replaced, and no earlier observation is carried forward to the selected date.

Average evaluates the Base Aggregation for each member identified by the selected Dimension's declared single key. It returns an unweighted mean of the nonblank member results, not an average of Fact rows or displayed hierarchy subtotals. Numeric results are converted to double precision for the mean. As with other native floating-point operations, the result is approximate.

An evaluated zero is eligible. COUNT and COUNT DISTINCT return zero in an evaluated empty member context, so those results also participate in the override. If no eligible nonblank result exists, the override returns BLANK. An unmatched or blank member in the effective axis produces an evaluation error instead of being assigned an arbitrary value or position.

Multiple overrides on one Metric and First/Last Available on Calendar Code keys are rejected at export. The consumer does not infer a different member grain or a precedence between overrides. Verify physical key integrity, hierarchy dependencies and results in the consuming platform.

### 🧩 Custom hierarchies

Custom hierarchies are exported as native Tabular hierarchies on each Relationship Role table. The declared detail-to-coarse path is reversed for native coarse-to-detail drill-down. Hierarchy and level names retain their declared meaning.

Each level must have one supported key field (string, integer, bigint or date). Its optional label must be the same field as its key. Composite level keys and distinct labels are rejected rather than replacing the analytical identity with a display value.

The exporter does not establish physical functional dependencies, member uniqueness or custom business sorting. Verify the hierarchy path and grouped results in the consuming platform.

### 🧩 Calendar hierarchies

Validated Gregorian, ISO Week and enabled Fiscal hierarchies are represented as native hierarchies on each Calendar Role table. Each level uses its declared single period key, not an inferred date hierarchy or a month name. Date or Calendar Code is supported as the daily key, with a matching Fact field type.

The generated Calendar supplies year-qualified, zero-padded month and week keys and year-qualified quarter keys. Their ascending natural order is chronological. Visual sorting remains a consumer responsibility; no custom sort or distinct label mapping is generated.

Order Date and Shipment Date can reference the same Serving Calendar independently. Each role receives its own table, hierarchy paths and active relationship. Calendar coverage, daily key uniqueness and matched Fact dates require physical verification.

The export provides hierarchy navigation without relying on native date-table certification or automatically generated date hierarchies.

### 🧩 Time Contexts

Time Contexts are evaluated against the selected Role's daily DATE key. Current Period preserves the selected dates. Gregorian and Fiscal hierarchies support Year to Date, Quarter to Date and Month to Date. Rolling supports typed Calendar levels, including ISO weeks and ISO week years.

The effective date selection must be explicit, nonempty and contiguous. Its latest date is the anchor for cumulative ranges. An unfiltered Calendar, a selection with gaps or an unmatched blank member does not establish a valid anchor. The generated measure reports an evaluation error rather than inferring a date or substituting a zero.

Previous Period requires exactly one complete period in the selected typed hierarchy, including a single date. Previous Year uses the corresponding complete Gregorian or Fiscal period in the preceding year. A single leap day without a counterpart is rejected. Shifts are resolved before cumulative or rolling ranges; arbitrary partial-period shifts and ISO Week Previous Year are not supported.

Rolling includes the ending period and enough preceding complete periods to reach the declared count. Its shifted anchor must fall on the last day of the ending period. The supported count is 1 through 100000, subject to the native date domain and physical Calendar coverage.

A required range must contain every daily date. The measure checks coverage before evaluating the referenced Metric and reports an error for an incomplete range. Only the selected Calendar Role is replaced; other Role filters remain effective unless explicitly changed by a separate Evaluation Context. A Remove or Roll Up combined with a Time Context on the same Metric Reference and Role is rejected at export.

Calendar Code keys are supported for relationships and hierarchy navigation but not for Time Context evaluation. Date coverage and native evaluation must be verified with the actual imported Calendar. For reports using Time Contexts, provide explicit date filters for totals or omit totals without a meaningful temporal anchor.

### 🧩 Datatypes and precision

Integer, string, Boolean, date and bounded fixed-point decimal fields are supported for import. SUM and AVERAGE require numeric fields. MIN and MAX accept numeric and date fields. COUNT and COUNT DISTINCT accept numeric, date and Boolean fields. String aggregations are rejected because native text comparison and blank handling may differ from the source.

Decimal fields require scale at most four and at most fifteen integer digits. Fields with fifteen integer digits have a declared range exceeding the native fixed-decimal range (-922337203685477.5808 to 922337203685477.5807); the export reports this limitation. Actual values must fit that range.

The exporter requests native fixed-decimal conversion without a floating-point fallback or explicit rounding policy. Physical import precision, overflow behavior and aggregate range safety are not established by metadata compatibility and must be verified in the consuming platform.

### 🧩 Model import and execution boundary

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

© 2025-2026 elevata - Technical Documentation
