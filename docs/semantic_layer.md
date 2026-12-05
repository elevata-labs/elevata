# ⚙️ Semantic Layer & Catalog

The Semantic Catalog defines analytical meaning over published Serving datasets. It complements executable Bizcore business logic rather than replacing it. The catalog is an authoring and validation boundary: a valid metadata contract is not evidence that a consumer query has been executed or that the underlying data satisfies a declared cardinality.

## 🔧 1. Semantic Models and Domains

A Semantic Model selects one active Serving Fact Dataset. Its analytical observation level must be described by a confirmed Grain with active components belonging to the Fact Dataset. An optional Semantic Domain groups models by business meaning. A model can be edited while its contract is incomplete; activation alone is not proof of readiness.

## 🔧 2. Semantic Dimensions and Relationships

Define a Semantic Dimension once per Serving dataset. Select its key fields, optional label and exposed attributes. The initialization assistant proposes a single declared Surrogate Key where available, otherwise a declared Business Key; the modeler confirms the selection. It does not infer a business label from column names.

A Relationship connects the model's Fact Dataset to a Dimension by explicit key mappings and declared cardinality. Every Dimension key component must be mapped exactly once using active Fact and Dimension fields. Multiple uses of the same Dimension require distinct business roles, for example Order Date and Shipment Date. Relationship names must be unique within a model.

A semantic Relationship does not create or enforce a physical foreign key, execute a join, or prove uniqueness. Cardinality and key integrity remain part of the underlying data contract.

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

### 🧩 Evaluation Context

The Metric Expression displays operations and their ordered operands, including numerator and denominator for division. Each reference can retain the current evaluation context, remove grouping and filters for one Relationship Role, or roll up to a level of a hierarchy on that Role's Dimension. Other Roles remain unchanged. The editor offers hierarchy and level selections only for Roll Up. Selecting Current removes an existing override for that Role.

For example, Customer Sales Share references Sales Amount twice. The numerator retains the current Customer context; the denominator removes that Role's grouping and filters. A Roll Up to Year instead selects a declared hierarchy level while leaving other Roles unchanged. Roll Up chooses an analytical level; an Aggregation Override chooses how a Base Metric aggregates along a Role.

### 🧩 Time Context

A Time Context selects a Calendar Relationship Role, a typed hierarchy, a range and a shift. The editor narrows the available hierarchies and period choices to the selected Role. Rolling ranges additionally require a positive count and a level of the selected hierarchy. Cumulative ranges require the corresponding Gregorian or Fiscal period; ISO Week hierarchies currently support Current Period and Rolling ranges.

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

## 🔧 7. Related documents

- [Semantic Evaluation Contract](semantic_evaluation_contract.md)  
- [Bizcore - Business Semantics by Design](bizcore.md)  
- [Grain and Identity Contracts](grain_and_identity.md)  
- [Environment Promotion](environment_promotion.md)  
- [Architecture Control Plane](architecture_control_plane.md)

---

© 2025-2026 elevata - Technical Documentation
