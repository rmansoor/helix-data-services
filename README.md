# helix-data-services

Helix Data Services lets people query the output of a pipeline with SQL, as if it were a database table. A pipeline
author marks one step in Studio Pipelines as a data service and publishes it; BI tools, Helix reports and datasets,
scripts and other pipelines can then list it and query it.

- Jira epic: CWDI-487. Design: Confluence page "Design: Helix Data Services (CWDI-487)".
- Spike result (CWDI-489): Confluence page "Spike result: CWDI-489 Helix Data Services" (go for Calcite + DuckDB +
  Arrow Flight SQL).

## Guides

- [User guide](docs/user-guide.md): publishing a service, and querying it from DBeaver, Python, Excel, Power BI and
  `curl`.
- [Administrator guide](docs/admin-guide.md): install, permissions, limits, cache, history, audit and troubleshooting.
- [Reference](docs/reference.md): SQL, types, JDBC options, REST endpoints, Flight SQL and limits.

## How it works (target)

- The pipeline runs once per query on a Tray worker and streams its rows back as Apache Arrow batches.
- Apache Calcite parses, validates and plans the SQL; an embedded DuckDB runs it with a memory limit and spill to disk.
- Filters, columns, limits and parameters are pushed into the pipeline's sources where it is safe; the engine always
  re-applies the full query.
- Clients connect with Arrow Flight SQL (JDBC through a thin `jdbc:helix:` driver, ODBC and ADBC through the standard
  Apache Arrow drivers) or a small REST API.

## Build

Java 21 and Maven:

```
mvn -B verify
```

The plugin modules (`server`, `kettle`, `connector`, `hpk`) build with `-Phelix`. They compile against the Helix
server, Kettle and helix-plugin-core from the rmansoor GitHub Packages registry, which needs a token that can read
packages (CI uses its own).

Arrow needs `--add-opens=java.base/java.nio=ALL-UNNAMED` in every JVM that runs the server or loads the JDBC driver.

## Versions

Semantic versioning. `VERSION` at the root is the single source of truth; `main` always carries `X.Y.Z-SNAPSHOT`.

```
scripts/version.sh check          # fails when a pom disagrees with VERSION
scripts/version.sh set 0.2.0-SNAPSHOT
scripts/version.sh next minor
```

Releases need the owner's yes, as for the other Helix plugins. Cutting one is described in
[RELEASING.md](RELEASING.md).

## Licence

Apache License 2.0: see [LICENSE](LICENSE) and [NOTICE](NOTICE).

Every third-party dependency must be Apache-2.0, MIT or BSD compatible (see the licence table on the spike result page).

## Modules

| Module | Story | What it holds |
|---|---|---|
| `catalog` | CWDI-490 | Published service definitions (`.hds` files), the pipeline-to-SQL type mapping, publish and unpublish, the admin-managed project list, and the in-memory catalog that answers metadata calls without loading pipelines. |
| `pushdown` | CWDI-493 | Scan requests, the publish-time lineage analysis (which columns pass unchanged from which source), and the worker-side rewrite: Table input SQL wrapped with bound filters and a dialect-aware limit, typed pipeline parameter values. Push-down sources: Table input, Connector input (CWDI-511) and MongoDB input with a find query (CWDI-525: wider filters with type guards and a projection, no limit). No planner or executor inside, so Tray workers can use it. |
| `engine` | CWDI-491 | The query engine: Calcite parses, validates and plans; push-down asks each service scan for only the columns, filters and limit it needs; a warm, locked-down DuckDB instance per admission slot runs the whole query over the Arrow scans with memory, thread and spill limits. Cancel, timeouts, plan cache, EXPLAIN. |
| `flight` | CWDI-494 | The Arrow Flight SQL endpoint: its own TLS listener; sign-in with user/password (a short-lived session token comes back) or a Helix API token, behind a lockout after repeated failures; statements and prepared statements with typed Arrow parameters; metadata from the catalog filtered by the caller's rights; cancel, deadlines and Helix error codes; actions `helix.explain`, `helix.service.annotations`, `helix.ping`, `helix.sign-out`. |
| `tray` | CWDI-492 | `TrayServiceSources`: runs each scan on a Tray worker through Tray's rows transport (`POST /api/v1/rows`, `format: arrow`). It sends the pinned version, the declared columns, the worker's push-down plan and the querying user (for fair sharing), and reads the Arrow stream back. A scan counts only if it ends with Tray's end line, with no error and the right row count; anything else fails the query with `HDS-SCAN-FAILED`. Cancel closes the call. Tray needs the scan support from kettle-tray #69, and the worker needs the Tray plugin from pentaho-kettle #57. |
| `server` | CWDI-502 | The Helix server plugin (profile `helix`): the catalog over the repository's `.hds` files (polled), sign-in with the server's users and API tokens, the "Query data services" permission and file rights per user, the endpoint and Tray scans from `data-services.properties`, and the driver download and connect page. See [docs/server-plugin.md](docs/server-plugin.md). |
| `kettle` | CWDI-502 | The **Helix Data Services** connection type for pipelines (a Kettle database plugin; the driver is in its own `lib/`). |
| `connector` | CWDI-502 | The datasets connector (helix-plugin-core SPI): browse, describe and read services with column, filter and limit push-down. |
| `hpk` | CWDI-502 | Lays out `helix-data-services-<version>.hpk` (kind `both`) and its SBOM; CI builds the package. |

## Build

```
mvn -B verify
```

Java 21. Tests that use Arrow need `--add-opens=java.base/java.nio=ALL-UNNAMED`; the parent pom sets it for Surefire.
The 50 M-row engine test runs only on request: `mvn -pl engine -am test -Dtest=BigQueryTest -Dhds.big=true -Dsurefire.failIfNoSpecifiedTests=false`.
The ADBC (Python) client test also runs only on request, with a Python that has `adbc-driver-flightsql`:
`mvn -pl flight -am test -Dtest=AdbcPythonTest -Dhds.python=/path/to/python -Dsurefire.failIfNoSpecifiedTests=false`.
The Flight tests make their TLS certificate with the JDK's `keytool` at test time and listen on ports 7740-7799.

<!-- CWDI-608 probe: docs-only change, do not merge -->
