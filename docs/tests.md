# ⚙️ Test Setup & Guidelines

Automated testing ensures the long-term reliability and maintainability of the metadata generation platform. This chapter describes the structure, conventions, and execution of all test suites - from database-integrated lineage validation to pure logic modules such as naming, hashing, and validators.

The goal is to keep the test environment pragmatic yet powerful:

- **Realistic database tests** verify dataset and lineage creation using Django’s ORM.  
- **Pure logic tests** ensure correctness of naming, hashing, and SQL generation - without any database dependency.  
- **SQL preview tests** verify rendering, presentation formatting, contract guards and error surfacing.  
- **Architecture and semantic tests** verify controlled changes, reconciliation, consumer contracts and model behavior.

Together, these tests form the foundation for confident releases and safe refactoring across the platform.

## 🔧 1. Overview

This project uses **pytest** with **pytest-django** for both database-integrated and pure-logic testing. All tests are located in `core/tests/` and organized by logical area.

| Layer | Scope | Example file |
|--------|--------|---------------|
| **Database / Metadata** | Validates `TargetDataset`, `TargetDatasetInput`, and lineage integrity. | `test_target_lineage.py` |
| **Generation (Logic)** | Tests for hashing, naming, and validators. | `test_generation_hashing_and_naming.py`, `test_generation_validators.py` |
| **SQL Preview** | Validates SQL rendering, formatting, contract failures and UI error handling. | `test_sql_preview.py`, `test_sql_preview_error_handling.py` |
| **Architecture & Semantics** | Validates reconciliation and semantic consumer contracts. | `test_architecture_reconciliation.py`, `test_semantic_consumer_contract.py` |
| **Dialect Smoke Tests** | Exercises registered dialects. | `test_dialect_matrix_smoke.py` |

---

## 🔧 2. Running Tests

From the project root:

```bash
# Run all tests
python runtests.py
```
## 🔧 3. Database Tests

The test runner requires pytest-django and defaults to `elevata_site.settings_test`. SQLite uses an in-memory test database; PostgreSQL uses a separate Django test database. Use the test settings and isolated test connections, not a production database or production target.

Fixtures that use the database are defined in `core/tests/conftest.py`:

- `source_system_sap`  
- `source_dataset_sap_customer`  
- `target_schemas`  
- `raw_stage_rawcore_datasets`

These fixtures provide a realistic `Raw → Stage → Rawcore` dataset chain for lineage validation.

---

## 🔧 4. Logic-Only Tests

Logic-based modules (e.g. `hashing`, `naming`, `validators`, `logical_plan`) are tested purely in memory - no Django setup or migrations required.

They are **fast**, **deterministic**, and ideal for CI pipelines.

Examples:

- `test_generation_hashing_and_naming.py`  
- `test_generation_validators.py`  
- `test_logical_union.py`

---

## 🔧 5. SQL Preview Tests

`test_sql_preview.py` covers the preview renderer, history-dataset guard, RAW filters, technical placeholders, invalid query contracts and presentation-only formatting. `test_sql_preview_error_handling.py` verifies that rendering failures appear as actionable UI messages.

Run the SQL Preview tests by keyword:

```bash
python runtests.py -k "sql_preview or beautify_sql"
```
## 🔧 6. Local and CI Execution

### 🧩 Local execution

Run all tests using:

```bash
python runtests.py
```
Run tests selected by keyword (verbose mode):
```bash
python runtests.py -k "validator" -v
```
Run only tests matching a keyword:
```bash
python runtests.py -k "hashing"
```

## 🔧 7. CI Integration

If you use GitHub Actions or GitLab CI, your step can simply call the same command:

```yaml
- name: Run tests
  run: |
    pip install -r requirements/base.txt
    python runtests.py --maxfail=1
```
Optional flags:

- `--reuse-db` speeds up local test runs  
- `--cov` enables coverage reports (requires `pytest-cov`)

---

## 🔧 8. Conventions

- **Indentation:** 2 spaces (consistent with project code style)  
- **Comments:** English, concise, and descriptive  
- **Naming pattern:**  
    - Test files: `test_*.py`  
    - Test functions: `test_*`  
- **Database fixtures:** defined in `core/tests/conftest.py`  
- **Logic-only tests:** may use lightweight dummy classes (no mocks)

---

## 🔧 9. Optional Coverage Reporting

Install `pytest-cov` to measure coverage:

```bash
pip install pytest-cov
python runtests.py --cov=metadata
```

---

© 2025-2026 elevata - Technical Documentation
