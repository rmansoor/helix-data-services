# helix-data-services

Helix Data Services lets people query the output of a pipeline with SQL, as if it were a database table. A pipeline
author marks one step in Studio Pipelines as a data service and publishes it; BI tools, Helix reports and datasets,
scripts and other pipelines can then list it and query it.

- Jira epic: CWDI-487. Design: Confluence page "Design: Helix Data Services (CWDI-487)".
- Spike result (CWDI-489): Confluence page "Spike result: CWDI-489 Helix Data Services" (go for Calcite + DuckDB +
  Arrow Flight SQL).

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

Arrow needs `--add-opens=java.base/java.nio=ALL-UNNAMED` in every JVM that runs the server or loads the JDBC driver.

## Versions

Semantic versioning. `VERSION` at the root is the single source of truth; `main` always carries `X.Y.Z-SNAPSHOT`.

```
scripts/version.sh check          # fails when a pom disagrees with VERSION
scripts/version.sh set 0.2.0-SNAPSHOT
scripts/version.sh next minor
```

Releases need the owner's yes, as for the other Helix plugins.

## Licence

TODO: the licence is not chosen yet; the repository owner decides. Until then, no licence is granted.

Every third-party dependency must be Apache-2.0, MIT or BSD compatible (see the licence table on the spike result page).
