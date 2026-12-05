# ⚙️ Semantic Evaluation Contract

The Semantic Catalog defines analytical meaning independently of the technology that consumes it. This document specifies the required interpretation of supported metric evaluations. It is a contract for consumers, not a description of a query engine implemented by the catalog.

**Functional Portability. Native Execution. Maximum Achievable Safety.**

## 🔧 1. Evaluation boundary

A valid authoring contract is necessary but not sufficient for successful evaluation. Distinguish three conditions:

- Contract Valid: the metadata satisfies its authoring and validation rules.  
- Consumer Supported: the consumer supports every semantic operation required by the requested evaluation.  
- Execution Successful: the evaluation has actually completed successfully.

These are conceptual conditions, not additional catalog status fields. A consumer may support less. It must not silently mean something else. Unsupported or ambiguous evaluations must be explicitly rejected rather than approximated. Physical execution plans and native functions may differ as long as the supported semantic result is preserved.

## 🔧 2. Base Metrics and missing values

A Base Metric aggregates its selected field over the effective analysis context. NULL, a missing observation and an observed zero are distinct. No implicit replacement, creation of missing observations or carry-forward is allowed. A replacement rule that is part of the business meaning belongs in the earliest appropriate dataset layer; consumer-specific preparation may belong in Serving.

| Base Aggregation | Result |
| --- | --- |
| SUM | Sum of non-NULL field values |
| AVERAGE | Arithmetic mean of non-NULL field values |
| MIN / MAX | Minimum / maximum non-NULL field value |
| COUNT | Number of non-NULL field values |
| COUNT DISTINCT | Number of distinct non-NULL field values |

For an evaluated context without non-NULL values, SUM, AVERAGE, MIN and MAX return NULL; COUNT and COUNT DISTINCT return zero. This does not require the consumer to generate result rows for absent dimension combinations. Row generation and the value of an evaluated result are separate concerns. An observed zero remains a valid value. No implicit unit conversion or rounding for presentation may alter intermediate calculations.

## 🔧 3. Derived Metrics

Evaluate each referenced Metric in its own effective context before applying the expression. Nested references are evaluated recursively. Addition, subtraction, multiplication and division propagate NULL. Division by zero returns NULL, including zero divided by zero. A zero numerator with a nonzero denominator returns zero.

For Average Selling Price, evaluate Sales Amount and Quantity at the requested grain and divide the results. Do not aggregate previously calculated ratios as a substitute for re-evaluation. Format and Unit describe the result independently of calculation.

## 🔧 4. Aggregation Overrides

An override changes aggregation along one Relationship Role. It does not redefine the observation grain of the underlying Fact Dataset.

For a single First Available or Last Available override, first evaluate the Base Aggregation per Calendar Date within the effective context, retaining the requested grouping on other roles. Then select the earliest or latest date with a non-NULL metric result within each requested time group. Chronological Calendar Date order determines selection, not physical row order. An observed zero is available. If no eligible non-NULL metric result exists, return NULL.

For example, consider SUM of inventory balances with Last Available on the date role:

| Date | Product A | Product B | Observed total |
| --- | ---: | ---: | ---: |
| January 29 | 80 | 40 | 120 |
| January 30 | 100 | 50 | 150 |
| January 31 | 60 | missing | 60 |

The monthly total across both products is 60, not 110. Selecting each product's last observation before summing would implicitly carry the earlier observation for Product B forward. A report grouped by product can legitimately return 60 and 50 respectively; the total is independently evaluated, not computed by adding these displayed values.

For a single Average override, evaluate the Base Metric at the relevant axis member grain, preserving other effective grouping and filters, then take the unweighted arithmetic mean of the non-NULL results. If there are no eligible results, return NULL. The axis member grain must be unambiguous in the requested evaluation; do not infer a weighting or silently average at a different grain.

Multiple overrides can be authored, but their composition does not imply a defined precedence. If their combined evaluation is not uniquely defined by the contract, reject it. Creation order, identifiers and alphabetical role order are not semantic precedence rules.

## 🔧 5. Evaluation Contexts

Each Metric Reference can retain or alter the context for an individual Relationship Role:

- Current: preserve the incoming context.  
- Remove: remove analytical grouping and filters on that role, preserving other roles.  
- Roll Up: broaden the context to the specified hierarchy level; if already coarser on that hierarchy, retain the coarser level.

Roll Up requires an unambiguous current hierarchy context and member mapping. It must not drill down or arbitrarily select an ancestor. Remove and Roll Up must never bypass authorization, row-level security or other mandatory access restrictions. Other roles remain unchanged.

For Customer Sales Share, the numerator retains Customer grouping and filters; the denominator removes that role's analytical restrictions. Both retain other roles and security constraints. Divide the independently evaluated results.

## 🔧 6. Time Contexts

A Time Context expresses a range and shift on a verified Calendar Relationship Role and typed hierarchy. It requires an explicit, unambiguous temporal anchor from the effective context or supplied evaluation date. Never implicitly use the system date.

Apply the shift to the temporal reference first and resolve the range relative to the shifted reference. Use the selected Gregorian, Fiscal or ISO Week hierarchy for supported periods, not a substitute calendar. For example, Gregorian Year to Date with Previous Year for a complete June 2026 context evaluates January through June 2025.

The following cases require an explicit supported interpretation before evaluation:

- Leap-day comparisons and ISO Week 53 without a corresponding comparison period.  
- Partial periods and rolling ranges where the included period boundaries are ambiguous.  
- Noncontiguous date selections without an unambiguous anchor.  
- Combined Evaluation and Time Contexts changing the same role without a defined composition.

A required calendar range that is not fully covered must not be silently shortened. A Time Context must not implicitly restore a role removed by an Evaluation Context. Undefined combinations must be rejected, not assigned consumer-specific defaults.

## 🔧 7. Logical evaluation model

The following describes logical dependencies, not a prescribed SQL execution plan:

1. Establish the incoming analysis context, including mandatory security constraints.  
2. Resolve the Evaluation Context for the Metric Reference.  
3. Resolve its Time Context where the composition is defined.  
4. Evaluate Base Metrics and supported Aggregation Overrides in their effective contexts.  
5. Evaluate Derived Metric expressions recursively from their operands.  
6. Resolve effective Format and Unit for presentation.

A consumer must preserve these semantics even if its native execution strategy combines or rearranges physical operations. A structurally valid catalog contract does not establish physical key integrity, data completeness, consumer capability or successful execution.

## 🔧 8. Related documents

- [Semantic Layer & Catalog](semantic_layer.md)  
- [Grain and Identity Contracts](grain_and_identity.md)  
- [Bizcore - Business Semantics by Design](bizcore.md)  
- [Determinism & Execution Semantics](determinism_and_execution_semantics.md)

---

© 2025-2026 elevata - Technical Documentation
