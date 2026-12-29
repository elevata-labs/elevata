# Third-Party Notices

elevata's original source code is licensed under the GNU Affero General Public License v3.0 only (AGPL-3.0-only); see [LICENSE](LICENSE). Third-party software, assets and services retain their respective licenses and terms.

This notice identifies the main third-party components declared in the repository's requirements, used directly by the application, loaded by the web interface, or required by the optional orchestration example. The packages are normally obtained separately through package managers, content delivery networks or vendor installations. The notice is not an exhaustive inventory of transitive dependencies or a license compliance assessment of a specific resolved environment or container image.

## Application and ingestion dependencies

| Component | License | Purpose / source |
| --- | --- | --- |
| Django (`django`) | BSD-3-Clause | Web application, ORM and management commands. [Upstream license](https://github.com/django/django/blob/main/LICENSE) |
| Django-CRUM (`django-crum`) | BSD-3-Clause | Current request and user context. Copyright (c) 2020 Nine More Minutes, Inc. [Upstream license](https://github.com/ninemoreminutes/django-crum/blob/master/LICENSE) |
| SQLAlchemy (`sqlalchemy`) | MIT | Database connectivity, abstraction and source metadata inspection. [Upstream license](https://github.com/sqlalchemy/sqlalchemy/blob/main/LICENSE) |
| python-dotenv | MIT | Environment configuration. [Upstream license](https://github.com/theskumar/python-dotenv/blob/main/LICENSE) |
| dj-database-url | BSD-3-Clause | Django database configuration from connection URLs. [Upstream license](https://github.com/jazzband/dj-database-url/blob/master/LICENSE) |
| PyYAML (`pyyaml`) | MIT | YAML configuration parsing. [Upstream license](https://github.com/yaml/pyyaml/blob/main/LICENSE) |
| Apache Arrow (`pyarrow`) | Apache-2.0 | Typed Arrow batches and Parquet ingestion. [Upstream license and notices](https://github.com/apache/arrow) |
| pyodbc | MIT (as reported for 5.3.0); MIT-0 (as reported for 5.5.0) | ODBC connectivity to SQL Server and Fabric Warehouse. [Package metadata](https://pypi.org/project/pyodbc/) and [upstream license](https://github.com/mkleehammer/pyodbc/blob/master/LICENSE.txt). Consult the installed release's license. |
| openpyxl | MIT | Excel source discovery and ingestion. [Package metadata and source](https://pypi.org/project/openpyxl/) |
| python-dateutil | BSD-3-Clause; some contributions additionally available under Apache-2.0 | Date and time calculations. [Upstream license](https://github.com/dateutil/dateutil/blob/master/LICENSE) |
| Azure SDK for Python (`azure-identity`, `azure-keyvault-secrets`) | MIT | Authentication and secret resolution through Azure Key Vault. Copyright Microsoft Corporation. [Upstream license](https://github.com/Azure/azure-sdk-for-python/blob/main/LICENSE) |

## Optional database backend dependencies

The selected source and target systems determine which additional requirements are installed. SQLAlchemy dialects used for discovery or extraction are distinguished from the native connectors used for execution.

| Component | License | Purpose / source |
| --- | --- | --- |
| DuckDB (`duckdb`) | MIT | Embedded database and native execution. [Upstream license](https://github.com/duckdb/duckdb/blob/main/LICENSE) |
| duckdb-engine | MIT | SQLAlchemy dialect for DuckDB. [Package metadata and source](https://pypi.org/project/duckdb-engine/) |
| Psycopg 2 (`psycopg2`) | LGPL-3.0-or-later with OpenSSL linking exception; certain files have an alternative BSD-like license | PostgreSQL execution and COPY ingestion, SQLAlchemy connectivity. [Upstream license](https://github.com/psycopg/psycopg2/blob/master/LICENSE) |
| Google Cloud BigQuery (`google-cloud-bigquery`) | Apache-2.0 | Native BigQuery execution and load jobs. [Package metadata and source](https://pypi.org/project/google-cloud-bigquery/) |
| Google API Core (`google-api-core`) | Apache-2.0 | BigQuery API exception handling; installed as a dependency of the Google Cloud client. [Upstream license](https://github.com/googleapis/python-api-core/blob/main/LICENSE) |
| BigQuery SQLAlchemy (`sqlalchemy-bigquery`) | MIT | Maintained SQLAlchemy dialect for BigQuery source metadata inspection and extraction. [Package metadata and source](https://pypi.org/project/sqlalchemy-bigquery/) |
| Databricks SQL Connector for Python (`databricks-sql-connector`) | Apache-2.0 | Native Databricks SQL execution and managed volume ingestion. [Upstream project](https://github.com/databricks/databricks-sql-python) |
| Databricks SQLAlchemy (`databricks-sqlalchemy`) | Apache-2.0 | Official SQLAlchemy dialect for Databricks metadata inspection and source extraction. [Upstream project](https://github.com/databricks/databricks-sqlalchemy) |
| Snowflake Connector for Python (`snowflake-connector-python`) | Apache-2.0 | Native Snowflake execution. [Upstream project](https://github.com/snowflakedb/snowflake-connector-python) |
| Snowflake SQLAlchemy (`snowflake-sqlalchemy`) | Apache-2.0 | SQLAlchemy dialect for Snowflake. [Upstream project](https://github.com/snowflakedb/snowflake-sqlalchemy) |

Some connectors install further data processing libraries, such as pandas (BSD-3-Clause; [upstream license](https://github.com/pandas-dev/pandas/blob/main/LICENSE)). These may be present even though they are not separately declared as application requirements.

## Web interface

The following components are referenced by the application HTML and loaded from external content delivery networks, not vendored as JavaScript or CSS libraries in the repository.

| Component | License | Purpose / source |
| --- | --- | --- |
| Bootstrap (5.3.3) | MIT | UI layout and components. [Upstream license](https://github.com/twbs/bootstrap/blob/main/LICENSE) |
| Bootstrap Icons (1.11.3) | MIT | UI icons. [Upstream license](https://github.com/twbs/icons/blob/main/LICENSE) |
| htmx (2.0.3) | 0BSD | HTML-driven interactions. [Upstream license](https://github.com/bigskysoftware/htmx/blob/master/LICENSE) |
| Lucide | ISC; Feather-derived icons under MIT | UI icons. Lucide contributors and Cole Bemis (Feather). [Upstream license and attributions](https://github.com/lucide-icons/lucide/blob/main/LICENSE) |

The application stylesheet prefers the Inter font when available on the client (SIL Open Font License 1.1; [upstream license](https://github.com/rsms/inter/blob/master/LICENSE.txt)). The application does not bundle the font.

## Testing and documentation

| Component | License | Purpose / source |
| --- | --- | --- |
| pytest | MIT | Regression testing. [Upstream license](https://github.com/pytest-dev/pytest/blob/main/LICENSE) |
| pytest-django | BSD-3-Clause | Django integration for pytest. [Upstream license](https://github.com/pytest-dev/pytest-django/blob/main/LICENSE) |
| MkDocs (`mkdocs`) | BSD-2-Clause | Documentation site generation. [Upstream license](https://github.com/mkdocs/mkdocs/blob/master/LICENSE) |
| Material for MkDocs (`mkdocs-material`) | MIT | Documentation theme. [Upstream project](https://github.com/squidfunk/mkdocs-material) |
| mkdocs-include-markdown-plugin | Apache-2.0 | Markdown content inclusion in the documentation build. [Upstream project](https://github.com/mondeja/mkdocs-include-markdown-plugin) |

## External software and optional integrations

- PostgreSQL is an optional database backend, separately distributed under the [PostgreSQL License](https://www.postgresql.org/about/licence/).  
- The Microsoft ODBC Driver for SQL Server is a separately installed vendor component, subject to Microsoft's license terms. The optional Airflow image can install this driver from Microsoft's package repository. See the [installation documentation](https://learn.microsoft.com/en-us/sql/connect/odbc/linux/installing-the-microsoft-odbc-driver-for-sql-server-on-linux).  
- The DuckDB ODBC driver is an optional, separately installed consumer-side component for the Preview Power BI Import binding. It is not bundled with elevata. See [Semantic Layer & Catalog](docs/semantic_layer.md) for DSN configuration and runtime boundaries.  
- Apache Airflow is used by the optional orchestration example and distributed under Apache-2.0. See [Third-Party Notices for the Airflow example](examples/airflow/THIRD_PARTY_NOTICES.md).

## Distribution and license scope

The license of elevata's original code does not change the license of independently licensed components. Retain the copyright notices, license texts, NOTICE files and other materials required by the applicable upstream licenses when redistributing third-party components, resolved environments, generated assets or container images. Consult the license materials supplied with the particular versions and artifacts being distributed. External database products and cloud services are also subject to their own terms.

This document does not grant additional rights in third-party software or certify the compatibility or security of every possible dependency combination.
