# ⚙️ elevata Platform Strategy
## From Source to Insight — Metadata as the Operational Architecture

> **Document type:** Strategy

**Functional Portability. Native Execution. Maximum Achievable Safety.**

---

## 🔧 1. Motivation

Modern data platforms can execute workloads efficiently while their architectural intent remains distributed across SQL, orchestration, catalogs, documentation and analytical models. This makes changes difficult to assess, business definitions difficult to reuse and platform decisions unnecessarily restrictive.

elevata treats metadata as the primary control plane for data architecture. Structure, lineage, identity, transformation, business meaning, analytical semantics, execution contracts and evidence become explicit parts of one architecture system.

The goal is not to replace every specialized tool. It is to give the architecture an authoritative, operational definition independent of its implementation artifacts.

The same principle applies to AI-assisted architecture design and evolution. Explicit, machine-readable metadata can provide the structural, business and analytical context for AI-assisted analysis and change proposals without requiring established architecture to be reconstructed for each task. The Architecture Runtime remains responsible for deriving deterministic plans and controlling execution from declared contracts, regardless of how those contracts were developed. AI-assisted proposals do not replace architectural validation, review or approval where required.

## 🔧 2. Architecture Runtime

An Architecture Runtime turns declared architecture into deterministic plans, reviewable decisions, controlled execution and auditable outcomes. SQL remains an inspectable artifact, owned by the active dialect rather than authored as the architectural source of truth.

Architecture Catalog makes the declared architecture, readiness, dependencies, quality and evidence discoverable. Architecture Control governs the transition from declared to applied architecture; discovery and control remain separate responsibilities.

The three approval boundaries protect distinct operations:

- Generation Approval authorizes reviewed source-to-target metadata mutation.  
- Environment Promotion Approval authorizes an exact portable metadata deployment across environments.  
- Architecture Approval authorizes reviewed physical architecture change in a runtime scope.

Immutable plans, runtime-bound applied states and structured execution evidence connect intent to outcome. A successful metadata deployment is not proof of physical deployment or data correctness.

## 🔧 3. Separation of architectural responsibilities

| Layer | Responsibility |
| --- | --- |
| RAW | Source-aligned landing and integration contracts |
| STAGE | Technical alignment and preparation |
| RAWCORE | Integrated technical identity, references and historization |
| BIZCORE | Executable business rules, classifications, calculations and curated identity |
| SERVING | Published, consumption-oriented data contracts |
| Semantic Catalog | Logical analytical meaning over Serving datasets, not an additional physical data layer |

Grain defines the observation level; Business Keys and Surrogate Keys define identity. These contracts reinforce one another but are not interchangeable. The runtime can provide evidence for suggestions, while confirmation of business meaning remains an explicit human decision.

Bizcore expresses business meaning as executable, reusable data structures. The Semantic Catalog adds the distinct analytical contract: Facts, Dimensions, Relationship Roles, hierarchies, Metrics, evaluation contexts and time intelligence. A metric is not merely a calculated dataset field; its meaning includes how it is evaluated in a context.

## 🔧 4. Functional portability

**Define once. Deploy across platforms. Consume natively.**

Portability means preserving the declared functional contract across supported implementations. It does not mean identical SQL, identical physical layouts, identical data or unlimited capability parity. Dialects own SQL rendering and backend-specific execution capabilities. Deployment, security, physical data, numerical behavior and operational requirements remain subject to target-specific verification.

The same principle applies to analytical consumption. A canonical Semantic Model describes meaning without embedding a particular BI language or connector. Qualified consumer adapters translate that contract into native model artifacts; unsupported semantics must remain visible rather than being silently approximated or omitted.

## 🔧 5. Native execution and consumption

Physical transformations execute in the configured warehouse or lakehouse. The runtime does not introduce a separate data-processing engine to achieve portability.

The same ownership principle applies to native RAW acquisition. elevata coordinates extraction and bounded transport into the target; dialect-owned, capability-qualified writers can use native bulk interfaces without changing the modeled extraction scope or downstream transformation contract. Where native transport selection is supported, it takes place before inserting landing data; execution failures do not authorize replay through a different transport. Physical optimization does not imply a common transaction boundary across independently committed writes or platforms.

Analytical execution likewise belongs to the consuming platform. The Semantic Catalog validates the declared model; a read-only, session-authenticated API exposes its canonical metadata, and qualified TMDL export translates supported models into native artifacts. The API does not expose warehouse data or execute analytical queries.

The analytical representation does not have to mirror the physical warehouse representation. Qualified native exports import the fields required by the declared model rather than the entire Serving inventory. On supported targets, persistent Consumer Keys provide an optional integer representation for eligible Relationships without replacing the canonical SHA-256 identity. Their mapping lifecycle is governed and verified by the runtime, not by the consuming application.

Power BI Import is the first reference consumer, not an architectural boundary. SQL Server and Databricks SQL native import and refresh have been verified. DuckDB's ODBC/DSN Preview binding has also been verified with Power BI Desktop import and refresh. Fabric Warehouse remains Preview, with automated binding tests but without native import and refresh verification. Native Consumer Key support is available on DuckDB and SQL Server.

Further bindings and platform capabilities are strategic opportunities, not implied current capabilities. See [Semantic Layer & Catalog](../semantic_layer.md) for precise support and validation limits.

Canonical validation, consumer compatibility, physical data readiness and actual analytical results are separate guarantees to establish. Native security, data access, numerical constraints and consumer operation are not automatically certified by model export.

## 🔧 6. Maximum achievable safety

Architecture evolution is a normal operating condition, not an exceptional failure. A safe runtime must distinguish a compatible change from a change that invalidates a contract, and recorded evidence from assumptions about physical state.

Safety is therefore explicit and scope-aware: guard downstream contracts and identities, separate approval boundaries, verify physical prerequisites, preserve unrelated applied contracts, commit successful outcomes atomically where supported, and fail closed when required evidence is missing.

Reconciliation is an administrative attestation of established contracts, not an alternative to deployment or an authorization to discard data. Physical catalog evidence alone cannot establish historical identities, data correctness or full transformation meaning.

Maximum achievable safety is an architectural commitment, not an unconditional guarantee. Native platform capabilities, external operations, operator evidence and verified backups determine the protection that can actually be established.

## 🔧 7. A coherent architecture from source to insight

```text
Declared source and target metadata
  ↓
Controlled generation and portable environment promotion
  ↓
Dialect-owned plans and controlled native execution
  ↓
Published Serving contracts
  ↓
Canonical analytical semantics
  ↓
Consumer metadata contract / qualified native model artifacts
  ↓
Native analytical consumption
```

Control, discovery and evidence span this architecture rather than forming additional data-processing layers. External orchestrators can trigger controlled execution; consumers can use governed data and semantic contracts. Neither needs to become the authoritative location of the architecture itself.

## 🔧 8. Strategic direction

The strategic focus is to deepen this coherent architecture without introducing unnecessary control layers or replacing native platform capabilities. Priorities include wider verified consumer coverage, stable consumer-oriented key mappings that preserve canonical identity, stronger reference and identity management, and continuous improvement of physical execution safety and operational evidence.

These are directions for evolution, not promises of particular versions or release dates. The [product documentation](../index.md) describes available capabilities and their boundaries.

**From Source to Insight. Driven by Metadata.**
