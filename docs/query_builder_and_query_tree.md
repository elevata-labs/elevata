# ⚙️ Query Builder & Query Tree

The Query Builder models advanced transformation structure as explicit metadata. It keeps relational query shape separate from platform SQL while preserving query contracts, lineage, determinism, and dialect portability.

The central separation is:

```text
Expression   -> What value does this expression produce?
Query Tree   -> Which rows and relational shape does this dataset produce?
```

Expressions are stored as structured platform-neutral contracts and describe calculated values and predicates. Query nodes describe relational operations such as filtering, aggregation, union composition, and windowing.

---

## 🔧 1. Standard generation and explicit query logic

A TargetDataset without a Query Tree is generated from its dataset definition:

- dataset inputs and joins  
- TargetColumns and column-level lineage  
- portable expressions  
- dialect rendering  

For `bizcore` and `serving`, explicit query logic can be enabled. Enabling it creates a **Base select** QueryNode that uses the existing TargetDataset definition. Additional typed nodes build on that base contract.

Query Trees are not available for `raw`, `stage`, or `rawcore`. These layers remain governed by their integration and generation contracts.

For datasets with active downstream inputs, enabling the Base select and adding or editing FILTER predicates are permitted when the existing output interface is preserved. The logical output columns, persisted column identities, types, key roles and column mappings are checked before and after reconciliation in one metadata transaction. Incompatible changes are rejected without committing the graph or column changes. System-managed query logic remains protected.

Moving or removing FILTER steps and resetting a SELECT/FILTER graph are also permitted when the existing output interface is preserved.

In the scoped inline Columns editor of a published SELECT/FILTER query, authored attributes can be added or changed within a metadata transaction. Existing key contracts and referenced column interfaces are protected. Unreferenced attributes may be removed when direct consumer projections establish that they are unused; complex consumer queries are treated conservatively.

For SELECT/FILTER/WINDOW graphs, WINDOW insertion and removal and scoped inline editing of window columns, arguments, ordering and partitioning definitions use the same transactional compatibility guard.

New WINDOW outputs are active by default. An incomplete active output displays function-specific configuration guidance and is not added to the published output during authoring. Referenced outputs and identity columns remain protected. An incomplete active output prevents executable SQL generation. The Full SQL design preview can display the remaining valid projection with an explicit incomplete-query notice; MERGE previews remain strict. Inactive outputs remain an explicit modeling choice.

An empty WINDOW node preserves its input projection and reports an advisory warning. Deleting its last authored window column removes the empty WINDOW step, reconnects its input and successor (or rewinds the query head), and returns the editor to the Query Builder. The removal remains subject to transactional compatibility checks. Inactive columns are retained until explicitly deleted.

When a referenced column's output contract would change, the editor reports the protected column, the known dependency or protection reason, and the detected differences between its existing and proposed interface. An output that would disappear is identified explicitly. Invalid query graphs are reported before output reconciliation; equivalent filter predicate errors from inference and graph validation are shown once.

Other graph mutations continue to require that there are no active downstream inputs. The filter may change which rows are returned; it does not imply eligibility for merge delete detection, which is checked separately.

---

## 🔧 2. Query root and query head

A TargetDataset with explicit query logic stores two pointers:

- **query_root** - the stable anchor of the Query Tree, normally the Base select  
- **query_head** - the node that defines the effective dataset output  

SQL preview, query contract inference, governance checks, and physical materialization use the effective head. If `query_head` is absent while `query_root` exists, the root is used as the effective head.

The head changes as typed operators are added or selected. The root remains the stable entry point into the dataset definition.

The Base select requires its SELECT operator details. These details cannot be deleted independently in the scoped editor. Use the Query Builder to reset query logic, subject to graph and consumer protection.

---

## 🔧 3. Query Structure and graph mutations

The Query Builder presents the effective query graph as a visual **Query Structure** canvas. The canvas follows actual input relationships rather than database ID order.

The Base select is the stable **Starting point**. FILTER, AGGREGATE, and WINDOW are unary steps that can be inserted, moved, or removed where their input contracts remain valid. UNION exposes explicit branches and a merged result.

Position-aware authoring follows these rules:

- **Add step** inserts a new operator at the selected edge rather than appending blindly  
- **Move** exposes only valid destination positions for the selected step  
- **Remove** reconnects the surrounding graph when the resulting contract remains valid  
- inserting or moving before a UNION requires explicit branch context  
- inserting or moving after a UNION operates on the merged result  
- ambiguous graph rewrites fail closed rather than guessing a consumer or branch  
- every mutation is atomic; invalid downstream contracts roll the graph back unchanged  

This keeps authoring reversible without introducing a separate ordinal-position model for QueryNodes.

---

## 🔧 4. Query node semantics

The Query Tree supports these relational operators:

### 🧩 SELECT

The Base select compiles the owning TargetDataset definition, including its inputs, joins, authored TargetColumns, and portable expressions.

JOINs are part of the dataset definition, not independent Query Tree nodes. Dataset Inputs identify upstream datasets, ordered Join definitions connect them, and Join Predicates define matching conditions. The Base select uses these definitions whether or not later Query Tree operators are configured.

Grain analysis evaluates join semantics relative to the left input. LEFT and INNER joins with declared n:1 or 1:1 cardinality permit grain preservation; INNER joins can also remove unmatched observations. CROSS, RIGHT and FULL joins, joins with potentially multiplying cardinality, and joins with unknown cardinality require grain review.

Declared cardinality describes the intended relationship. It is not proof of physical key uniqueness, complete key coverage in the predicate, or actual row multiplicity.

### 🧩 FILTER

FILTER consumes one input QueryNode and retains rows for which its portable predicate evaluates to true.

FILTER is a logical operator rather than a literal SQL `WHERE` fragment. The builder may introduce a subquery boundary when required to preserve node semantics. This is what allows filters before aggregation, after aggregation, or after windowing to remain explicit and predictable.

The visible output contract is inherited from the input node. Columns used only by the predicate may be pushed into inner projections without leaking into the final output.

### 🧩 AGGREGATE

AGGREGATE replaces its input schema with an explicit output contract consisting of:

```text
Group Keys + Measures
```

Group keys inherit their upstream datatype contract. Measures define aggregate function, input, output name, and function-specific options. Supported aggregate behavior includes:

- `COUNT(*)` and `COUNT(column)`  
- aggregate `DISTINCT` where supported by the function contract  
- `SUM`, `AVG`, `MIN`, `MAX`  
- ordered `STRING_AGG` with delimiter and reusable ORDER BY definition  

Numeric SUM/AVG semantics use canonical result types and are rendered consistently across dialects.

For datasets with active downstream consumers, adding, moving or removing an AGGREGATE step and changing its grouping definition are blocked because they may redefine the published grain.

In a SELECT/FILTER query with one active AGGREGATE step, measures can be added, edited or removed using the scoped inline Measures editor if the resulting query is valid and the referenced output columns and identity contract remain compatible.

Measure changes and output reconciliation are applied in the same metadata transaction. A measure that participates in a key contract is protected. At least one measure must remain under the existing aggregate validation rules.

### 🧩 UNION

UNION combines independent QueryNode branch outputs under one explicit output schema. Branch mappings align each UNION output column with one input-column name exposed by that branch; transformation logic belongs in the branch itself rather than in the mapping layer.

The Output Columns editor displays an explicitly configured datatype, or **Inferred** when no datatype has been specified. Branch mappings identify output columns consistently by ordinal position and name. The resolved type is determined by the query contract and reconciliation, not by the mapping label.

New UNION output columns default to the highest existing ordinal position plus one (or one for an empty schema). The proposed position remains editable.

When opening Base select settings from a UNION branch owned by another dataset, the editor identifies the owning dataset and retains the originating Query Builder as the return destination. The owner still determines the scope of metadata changes.

A branch may reference a QueryNode owned by another TargetDataset. The branch plan is compiled inline, so the UNION consumes the referenced query definition rather than requiring that TargetDataset itself to be materialized first. Physical upstream dependencies remain governed by the underlying dataset inputs and joins.

Branch input visibility is contract-driven. A branch owned by the same TargetDataset may keep the extended input columns available to that dataset definition. A branch owned by another TargetDataset is restricted to that branch's published query output contract.

The **UNION Reconciliation** review compares every output column with every branch mapping and distinguishes:

- mappings that remain valid  
- safe same-name matches that can be added  
- stale mappings whose source column is no longer available  
- known datatype mismatches  
- ambiguous or missing candidates  

Safe matching creates only missing, unique, type-compatible same-name mappings. Existing explicit mappings are never overwritten automatically.

Both `UNION` and `UNION ALL` are supported. UNION validation checks output uniqueness, branch inputs, complete mappings, mapped input columns, and known datatype compatibility.

For a SELECT/FILTER query with active downstream consumers, a UNION ALL can be inserted after the current query output. The initial branch inherits the existing projection, datatype descriptors and same-name mappings. The existing dataset interface and column identities must remain unchanged; insertion and reconciliation commit together or roll back.

With active downstream consumers, UNION edits are subject to the published output and identity contracts. The Query Builder may insert or remove a pass-through step only if its existing interface is preserved.

A single-branch UNION ALL can be removed through the Query Builder if its input belongs to the same dataset and its mappings forward the complete input projection without renaming or reordering. External query references and downstream column contracts remain protected.

For a published UNION at the query head, compatible branch additions, branch removals, mode changes and output or mapping edits are available through the scoped inline editors. New branches receive safe same-name mappings wherever the logical types are known and compatible.

A new branch may temporarily have missing non-key mappings. Use the Query Builder to extend its projection with FILTER or WINDOW steps, then review the remaining mappings in UNION Reconciliation. Configured, compatible same-name window outputs can be mapped automatically. Explicit mappings remain available through the mapping editor.

Existing valid mappings and key mappings are protected. New branches must preserve proven key source lineage from the moment they are added; branch-local steps must preserve that lineage. Removing a branch must retain the stable query root and at least one fully reconciled branch.

Deleting a branch through the UNION branches editor also removes its unused, locally owned unary query steps. Shared query inputs, dataset roots and heads, and query nodes owned by other datasets are retained. For a published UNION, removal and validation of the surviving graph and interface commit together or roll back.

While mappings are incomplete, the published output schema and column identities remain unchanged. The Full SQL preview explicitly excludes unreconciled branches and may omit incomplete window outputs. Productive execution is blocked until reconciliation and active window configuration are complete. New UNION output columns must still reconcile completely in the same transaction.

The existing column interface and identity checks apply to every committed change. Structural compatibility does not establish physical key uniqueness across branches. A UNION mode change may change row multiplicity; validate the data and intended grain before loading.

### 🧩 WINDOW

WINDOW extends its input schema with query-derived output columns. Supported functions include:

- `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`  
- `LAG`, `LEAD`  
- `FIRST_VALUE`, `LAST_VALUE`  
- `SUM`, `AVG`, `MIN`, `MAX`, `COUNT`  

Window columns can reference reusable PARTITION BY and ORDER BY definitions. Explicit `ROWS` and `RANGE` frames are modeled with start/end boundaries and optional offsets. `COUNT(*) OVER (...)` is supported.

Function signatures and argument types are validated fail-closed. Ordered window aggregates and FIRST_VALUE/LAST_VALUE require an explicit frame so semantics remain portable. Numeric PRECEDING/FOLLOWING offsets with RANGE frames are rejected because their meaning is not portable across supported backends.

---

## 🔧 5. Portable predicates and expressions

Query FILTER predicates and calculated TargetColumn expressions are represented as structured, platform-neutral contracts. They are converted into the same Expression AST used by Logical Plan rendering.

Portable expressions can represent:

- column and literal values  
- arithmetic and unary arithmetic  
- comparisons and boolean logic  
- `NOT`, `IS NULL`, `BETWEEN`, and `IN`  
- `CASE`  
- controlled logical casts  
- controlled scalar functions  
- `CONCAT`, `CONCAT_WS`, `COALESCE`, and hashing  

Column references are resolved against the relevant input contract. Unknown or ambiguous references fail closed rather than being guessed.

See [Expression DSL & AST](expression_dsl_and_ast.md).

---

## 🔧 6. Query contracts and TargetColumns

The Query Tree defines the effective output contract of the dataset. Query-derived outputs are synchronized into TargetColumn metadata with `lineage_origin="query_derived"`.

The synchronization rules preserve authored metadata:

- authored TargetColumns are not deleted by Query Tree contract changes  
- query-derived columns are managed by Query Tree output semantics  
- aggregate output replacement and window output extension remain distinct  
- inactive authored inputs may remain available inside an inner plan when a downstream node requires them  
- physical CREATE/INSERT materialization uses the effective Query Tree output contract rather than every persisted TargetColumn  

This separation keeps authoring metadata reversible while ensuring the physical target matches the effective query output.

---

## 🔧 7. Join-aware input contracts

Joins remain part of the TargetDataset relationship model because they carry lineage and execution dependency semantics.

Query Builder column candidates are derived from the effective dataset/query contract. For joined datasets, candidate discovery includes:

1. authored TargetDataset columns  
2. left-side input columns  
3. right-side input columns in join order  

Duplicate names are de-duplicated deterministically with left-side precedence. This applies to filters, aggregate group keys, aggregate measures, and downstream query-node requirements.

---

The guarded compatible JOIN and output-evolution workflows protect existing downstream contracts. See [Bizcore](bizcore.md) for the supported change scope and declared-cardinality limitations. A dataset Query Tree defines executable relational transformations; a Semantic Metric expression is a separate analytical contract described in [Semantic Layer & Catalog](semantic_layer.md).

---

## 🔧 8. Determinism and validation

Query logic is validated as architecture, not as arbitrary SQL text.

Blocking conditions include:

- missing or invalid query-node inputs  
- unknown or ambiguous portable expression references  
- invalid function signatures  
- missing required ORDER BY or window frames  
- invalid UNION output mappings  
- output-name collisions  
- Query Tree cycles  
- same-layer TargetDataset dependency cycles  

The Query Builder exposes deterministic/ordering status, query contract, visual Query Structure, SQL preview, UNION reconciliation, and operator-specific validation.

See [Determinism & Execution Semantics](determinism_and_execution_semantics.md).

---

## 🔧 9. UI workflow

A typical workflow is:

1. Define the TargetDataset, inputs, joins, and TargetColumns.  
2. Use Expressions for calculated column values where required.  
3. Enable explicit query logic for a Bizcore or Serving dataset.  
4. Build the transformation from the visual Query Structure using position-aware Add actions.  
5. Move or remove FILTER, AGGREGATE, and WINDOW steps when the resulting query contract remains valid.  
6. Configure operator-specific contracts such as predicates, group keys, measures, mappings, arguments, ordering, partitioning, and frames.  
7. Review UNION reconciliation where branch mappings need attention or safe matches are available.  
8. Review Query Contract, lineage, validation state, and dialect-specific SQL Preview.  
9. Execute through the normal Architecture Runtime and execution-scope contracts.  

Disabling/resetting explicit query logic returns the dataset to standard generation from its dataset definition.

---

© 2025-2026 elevata - Technical Documentation

