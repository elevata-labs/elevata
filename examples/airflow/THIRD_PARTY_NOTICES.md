# Third-Party Notices (examples/airflow)

This directory contains an optional orchestration example using official Apache Airflow Docker images. Airflow is not vendored in the elevata source repository.

| Component | License | Source / purpose |
| --- | --- | --- |
| Apache Airflow | Apache-2.0 | [Upstream project and notices](https://github.com/apache/airflow); orchestration runtime |
| pip | MIT | [Upstream project](https://github.com/pypa/pip); Python dependency installation |
| certifi | MPL-2.0 | [Package metadata and source](https://pypi.org/project/certifi/); CA certificate bundle |
| Microsoft ODBC Driver for SQL Server (`msodbcsql18`) | Microsoft license terms | Optional vendor driver installed from Microsoft's repository; [installation documentation](https://learn.microsoft.com/en-us/sql/connect/odbc/linux/installing-the-microsoft-odbc-driver-for-sql-server-on-linux) |

The example also installs elevata's Python requirements and operating system packages. See the [root third-party notices](../../NOTICE.md). The resulting image contains the components of its selected base image and their dependencies in addition to the packages installed by the example. This notice is not an exhaustive inventory of a built image. Preserve the applicable license and notice files and review the terms of the actual resolved image before redistribution.
