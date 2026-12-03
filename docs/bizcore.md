# ⚙️ Bizcore - Business Semantics by Design

Bizcore is elevata’s dedicated layer for modeling **business meaning, rules, and calculations** as first-class metadata.

It enables teams to define business logic *inside the data platform* - without introducing a BI semantic layer, metric store, or query-time abstraction.

---

## 🔧 Why Bizcore exists

Most data platforms blur responsibilities:

- dbt mixes technical transformations and business logic  
- semantic layers resolve meaning at query time  
- metric stores decouple KPIs from execution logic  

Bizcore takes a different approach.

`RAW / STAGE / CORE` → technical truth  
`BIZCORE` → business meaning & rules  
`SERVING` (optional) → consumer-specific shaping

**Bizcore** exists to make **business semantics explicit, deterministic, and executable** - not inferred later.

**Serving** - Presentation Logic & Consumer Hand-off  
Serving is the **presentation-facing** layer. Serving datasets typically expose Bizcore datasets 1:1 (often as views), while allowing **consumer-specific shaping** such as naming, ordering, and lightweight joins where required.

Serving is intended as the **hand-off layer to BI tools / semantic layers / frontend use cases** - without moving business logic out of Bizcore.

---

## 🔧 What Bizcore is

Bizcore datasets are:

- first-class datasets  
- defined entirely via metadata  
- executed through the same deterministic pipeline as all other layers  
- fully lineage-aware and explainable  

Bizcore fields can represent:

- business identifiers  
- domain-specific attributes  
- classifications and flags  
- KPIs and business calculations  
- normalized business rules  

Calculated values can be expressed through **Portable Expressions**, so arithmetic, CASE logic, comparisons, boolean conditions, controlled casts, scalar functions, concatenation, coalescing, and hashing remain platform-neutral metadata.

For transformations that require an explicit relational shape, Bizcore can use the **Query Builder** with FILTER, AGGREGATE, UNION, and WINDOW nodes.

The Query Builder defines row and query structure; Portable Expressions define calculated values and predicates.

All Bizcore definitions are:

- metadata-driven  
- compiled into logical plans  
- rendered into real SQL  
- executed in the warehouse  

There is no semantic shortcut.

### 🧩 Generated Calendars

A Calendar Definition owns a generated Bizcore table. Its Serving view publishes the Calendar through ordinary dataset and column lineage. The definition controls the generated date range, retention and optional fiscal configuration.

A Semantic Dimension uses the published Serving dataset. For a generated Calendar, the existing lineage identifies its Calendar Definition; no separate Calendar association is authored or stored on the Dimension.

Calendar-specific contracts require a confirmed daily Grain and a direct, unchanged Date or Calendar Code identity. Calendar hierarchies and time contexts validate this contract rather than relying on dataset names or DATE datatypes alone. An ambiguous or incomplete source does not establish a valid Calendar contract.

---

## 🔧 Bizcore joins & multi-source modeling

Bizcore **explicitly supports joins** - including **multi-source joins**.

This is a deliberate design choice.

Bizcore datasets may:

- join multiple Core datasets  
- enrich technical entities with business context  
- combine facts and dimensions  
- express domain relationships explicitly  

Join semantics are:

- modeled as metadata  
- validated at planning time  
- rendered into deterministic SQL  
- fully visible in SQL previews  

This allows modeling business concepts like:

- Customer (from multiple operational systems)  
- Account + Person + Address relationships  
- Business entities spanning domains or sources  

without introducing a separate semantic modeling layer.

### 🧩 JOIN structure and guided authoring

A join chain must connect every active upstream target input:

- Each join introduces a new right-side input.  
- The left-side input must already belong to the chain.  
- A non-CROSS join requires at least one predicate.  
- A CROSS join must not have predicates.  

The metadata health check and SQL builder enforce the same structural requirements.

While a new input or join is being configured, the dataset may temporarily have missing edges or predicates. SQL generation is blocked until the chain is complete. Existing join definitions cannot be silently ignored when an input is deactivated.

### 🧩 Predicate authoring and validation

New JOIN predicates suggest the next ordinal position within their JOIN (starting at 1). The position remains editable. SQL previews align successive JOIN conditions with the connecting AND at the end of the preceding line.

Direct unquoted column references in join predicates are resolved against active upstream columns, not against the target output aliases:

- If a column occurs on both endpoints, the predicate side determines the preferred input.  
- An explicit input alias must refer to an input already visible at that join.  
- Unknown direct references, unsupported operators, and missing required predicate operands are rejected when a predicate is edited.  

Existing invalid predicates prevent SQL generation and appear in metadata health. Resolved direct columns are rendered by the SQL dialect.

Complex SQL and DSL expressions remain available; the direct-reference check does not certify their internal references or dialect-specific syntax.

### 🧩 Compatible JOIN extension

For datasets with existing consumers, compatible JOIN extension preserves the published output and its input lineage within a metadata transaction.

New upstream inputs and missing JOIN predicates can be authored incrementally. Incomplete structures cannot generate SQL, and column reconciliation is deferred until the JOIN structure is complete.

A new LEFT or INNER join must declare a left-grain-preserving relationship (n:1 or 1:1). Alternative matching columns are supported.

### 🧩 Supported query structures

Compatible JOIN authoring supports:

- Dataset definitions without a query tree.  
- Local, active SELECT/FILTER/WINDOW chains rooted in the dataset-defined Base SELECT.  

Shared query graphs and other operators are excluded.

Existing FILTER predicates and WINDOW arguments, partitioning and ordering may use non-projected upstream columns. Their connected input origins must remain unambiguous and unchanged.

### 🧩 Compatible JOIN modification

Existing JOIN endpoints, order and input aliases are protected. A declared grain-preserving relationship may change between n:1 and 1:1.

For terminal LEFT or INNER joins with grain-preserving cardinality, matching predicates and join type can be edited, provided that:

- At least one predicate remains.  
- Existing identity, input origins and output contracts are preserved.  

Changes to LEFT semantics are rejected when affected right-side output columns are non-nullable or hidden FILTER/WINDOW inputs depend on the right input.

Matching changes affecting right-side identity columns or query-derived identity columns are protected. The modeler remains responsible for changes to business results and row membership.

### 🧩 Compatible JOIN removal

A terminal LEFT JOIN with declared n:1 or 1:1 cardinality can be removed when its right input supplies no existing output columns and projection dependencies can be established.

Portable calculated base projections are supported when their explicit input lineage remains connected and their expressions resolve successfully. Unresolved or unsupported expression dependencies remain protected.

The remaining unconnected input can then be removed or joined again. SQL generation stays blocked while the chain is incomplete.

INNER JOIN removal is not covered by this compatibility rule. Unconnected inputs can be removed if the existing definition is preserved.

### 🧩 Compatible column evolution

For complete JOIN definitions in the supported local query scope, non-key attributes can be added through the ordinary Columns editor by selecting their upstream columns. Unused attributes can be removed.

The shared output evolution guard protects referenced columns and key identities. Existing input bindings and FILTER/WINDOW input origins must remain unchanged, including hidden inputs. Separate Column Input edits use the same guard.

Remove dependent attributes and their consumer references before detaching a JOIN.

### 🧩 Contract protection and performance

Changes that cannot preserve the existing contract are rejected. The change-specific JOIN and column evolution checks run during authoring, not during ordinary metadata reads.

The declared cardinality is the modeler's responsibility. Neither primary-key coverage nor physical uniqueness is inferred by the compatible extension authoring check.

Structural checks do not verify physical data uniqueness or establish that a declared relationship preserves the dataset grain.

---

## 🔧 What Bizcore is *not*

By design, Bizcore is **not**:

- a BI semantic layer  
- a metric store  
- a query-time calculation engine  
- a macro or templating system  

There is no late binding.  
There is no runtime resolution.  
There is no hidden logic.

What you define is what executes.

---

## 🔧 Execution & lineage

Bizcore uses:

- the same Logical Plan and dialect system  
- the same dependency graph  
- the same Architecture Control and execution contracts  
- the same retry and failure semantics  

Joins remain explicit TargetDataset relationships so execution dependencies and lineage are visible.

Query Builder branches can reuse semantic query definitions inline without turning those reusable definitions into unnecessary physical execution dependencies.

Every Bizcore field is traceable to:

- its Core inputs  
- its joins  
- its transformations  
- its assumptions  

This enables:

- impact analysis  
- auditability  
- explainable business logic  
- governance without guesswork  

---

## 🔧 Mini tutorial: A Bizcore dataset in practice

**Goal:**
Model a business-level `Customer` entity derived from multiple Core datasets.

### 🧩 Inputs

- `core.customer`  
- `core.person`  
- `core.address`  

### 🧩 Bizcore definition

- Join customer → person  
- Left join address  
- Define business identifiers  
- Define business attributes  
- Define derived fields through Portable Expressions  
- Add FILTER / AGGREGATE / UNION / WINDOW steps where the business rule requires explicit relational shaping  

### 🧩 Result

- A single Bizcore dataset  
- Expressing business meaning explicitly  
- With full SQL preview  
- With full lineage back to Core  
- Executable like any other dataset  

Bizcore logic becomes **part of the platform**, not part of a BI tool.

---

## 🔧 Design intent

Bizcore makes elevata **business-capable by design**.

Business logic becomes:

- explicit  
- inspectable  
- deterministic  
- executable  
- governable  

without coupling meaning to tools, queries, or runtime semantics.

Bizcore is not an add-on.

It is a foundational layer.

---

© 2025-2026 elevata - Technical Documentation
