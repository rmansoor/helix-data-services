# The Helix Data Services plugin (CWDI-502)

One plugin package, `helix-data-services-<version>.hpk` (kind `both`), installed with the Plugin Manager. Nothing is
copied by hand: no driver in `WEB-INF/lib`, none in the designer's or a worker's `lib/`.

## What the package holds

| Part | Folder on the server | What |
|---|---|---|
| `server/` | `pentaho-solutions/system/helix-data-services/` | The server plugin (`plugin.xml`, `lib/`, its own class loader, child first), `data-services.properties` |
| `server/drivers/` | same, `drivers/` | `helix-jdbc-<version>.jar`, offered for download |
| `server/connectors/helix-data-services/` | same, `connectors/…` | The datasets connector: `connector.json` and `lib/` (connector jar + `helix-jdbc`), loaded in its own connector class loader |
| `pdi/` | `system/kettle/plugins/helix-data-services/`; on workers by Tray plugin sync | The **Helix Data Services** connection type (a database plugin) with `lib/helix-jdbc-<version>.jar` |

The package also carries `SHA256SUMS`, `sbom.json` (CycloneDX) and, for releases, `SHA256SUMS.sig`. CI checks that
every library in the SBOM is Apache-2.0, MIT or BSD compatible (`scripts/check-licenses.py`).

## Settings

`system/helix-data-services/data-services.properties`, kept on upgrade. Unknown keys and bad values stop the plugin
from starting the endpoint, with the reason in the server log. The endpoint is **off** until an administrator turns it
on, and it only listens with TLS:

```properties
flight.enabled=true
flight.port=32010
tls.certificate=tls/server.pem      # relative to the plugin folder, or absolute
tls.privateKey=tls/server-key.pem
# Pipeline scans go through Tray:
tray.url=https://tray.example.com:8670
tray.token=ENC:...                  # the server's encrypted form is accepted
```

### Where scans run

With `scan.source=auto` (the default), a server whose Studio Pipelines offers data service scans as runs of the
server (CWDI-513; helix-plugin-core `ServerRunScans`) runs each scan that way. The scan is a short run on the workers
that take this server's runs (the bundled Tray worker on a default server). It is made as the querying user, with the
same rules as their runs on workers, at the pipeline version the service pins. It is listed while it runs
(`GET /plugin/studio-pipelines/api/v1/runs/scans`) and audited, and needs no `tray.url` or `tray.token`. On a server
without that service, scans go to `tray.url`. `scan.source=tray` always uses `tray.url`.

Engine limits (`engine.slots`, `engine.memory`, `engine.temp`, `engine.threads`, `engine.timeoutSeconds`), admission limits (`engine.maxPerUser`, `engine.maxPerService`, `engine.queueSeconds`: a query that can't start waits in one first-come, first-served queue, then fails with `HDS-BUSY` naming the limit), the idle stream timeout (`flight.idleStreamSeconds`: a query whose client reads none of its rows for that long is stopped with `HDS-TIMEOUT`), scan limits
(`scan.maxRows`, `scan.maxBytes`, `scan.maxSeconds`, `scan.startTimeoutSeconds`) and `catalog.refreshSeconds` have
safe defaults; see the comments in the file.

## Permissions

| Permission | Default roles | Gives |
|---|---|---|
| Query data services (`dataservices.query`) | Administrator, Power User | Signing in to the SQL endpoint; the driver download and connect page |
| Manage data services (`dataservices.admin`) | Administrator | Changing definition files, and reading the query history |

Both are declared in the plugin's manifest (`helix-plugin.json`), with their labels in five languages, their default
roles and what each guards (CWBA-1112). The server registers them from there, lists them on the Roles screen under
Helix Data Services, and enforces the guards itself:

- `.hds` files: seeing them needs Query data services; changing them also needs Manage data services.
- `/plugin/helix-data-services/api`: Query data services; `…/api/v1/history`: Manage data services.

The plugin's own checks ask for the same ids, through helix-plugin-core's `PermissionService` when the server offers
it, else the server's authorization policy. Default roles are given on the first install only.

Two checks per query: Query data services, and READ on the service's definition file in the repository. A definition
file is written next to its pipeline and inherits that folder's sharing, so whoever can read the pipeline's folder can
query the service until an owner or administrator narrows the file's sharing. A token limited to other uses (scoped
API token) can't sign in.

Only published services are tables: a query can't name a pipeline, a file or a path. No connection option, SQL
function or REST field reads or writes server files: unknown connection options are refused (`HDS-OPTION`), the
planner knows no file functions, and the executor runs with external access, extensions and settings locked, spilling
only into the plugin's work folder. An author's test of an unpublished draft comes with Studio Pipelines (CWDI-500) and
is not reachable from Flight SQL, JDBC or REST.

## Audit

Each line goes to the server's audit trail (the Audit page) and to the `data-services` logger:

| Type | When | Target | Detail |
|---|---|---|---|
| `data-service-query` | every query, once it ends, including refused and failed ones and those that never got a plan | the services with their pinned pipeline versions | outcome, rows, bytes, time, queue wait, `cache=` per scan (`hit`, `shared`, `miss`, `off`; `none` without scans), spill, a push-down summary per service and `sql=sha256:…` |
| `data-service-access` | a sign-in to the SQL endpoint refused for want of Query data services | `data services` | the client address |
| `data-service-publish` | a service appears or its definition changes, by any route | the service and version | the pipeline, step and definition file |
| `data-service-unpublish` | a service goes away (unpublished, its file deleted, or its pipeline or step gone) | the service and version | the definition file |
| `data-service-cancel` | a query cancelled over REST or from the Administration page | the query's services | who cancelled whose query |
| `data-service-cache-clear` | an administrator or a service's publisher clears the result cache | the service, or `all services` | entries and bytes dropped |

A query line never holds values or the SQL text: the hash finds the same query again. `ok` is a query that ran,
`refused` one the server said no to (busy, resources, row limit, access), `failed` one that broke. Who changed a
definition file or its sharing is in the repository's own audit lines.

## Result cache

Design 5.5 (CWDI-497). `ResultCache` sits in front of the scan sources and keeps scans as Arrow IPC stream files in
the plugin's work folder (`cache/`, emptied at start). It caches scans, not query results: the engine still runs the
whole query over what the scan returns.

- **Per user:** a scan runs as the querying user (a server run made as them, or a Tray scan on their behalf), so its
  rows can depend on who asks. Entries are never shared between users: the user is in the key, and a wider entry
  answers only the same user.
- **Key:** the user, the service, its definition file's stamp and publish time, the scan request after push-down (columns,
  filters with their values' types, limit) and the parameter values. Values never show anywhere: the key is a hash.
- **Lookup:** the same key, complete or still filling; else a complete entry of the same service, publish and
  parameters with every column asked, no filter the query lacks, and no limit (a limited entry answers only the same
  filters with no bigger limit).
- **Sharing a fill:** a miss starts one scan, written to the file as it comes. Queries for the same key read the
  growing file, so ten identical queries at once run the pipeline once.
- **Never short:** a failed or cancelled scan fails its readers and leaves no file. When the last reader of a filling
  entry goes, the scan is cancelled at its source.
- **Bounds:** `cache.budget` (default 2GB) with least recently used entries going first; `cache.maxEntry` (default a
  quarter of the budget): a bigger scan is still served in full, then dropped and not offered again.
- **Expiry:** the service's TTL (default `cache.ttlSeconds`, 600), at most `cache.maxTtlSeconds` (86400). A service
  published with its cache off, and every draft test, reads the pipeline each time.
- **Invalidation:** publishing again, changing or unpublishing a service drops its entries; so does Clear cache.
- **Off:** `cache.enabled=false` turns it off for the whole server.

## Signing in

The SQL endpoint checks the user name and password with the server's own sign-in rules (lockouts, LDAP or whatever
the server uses), or a Helix API token (`hlx_...`) as the password or `token` property. Passwords are never logged.

## REST query API

`/pentaho/plugin/helix-data-services/api/v1`, contract in [`api/openapi.yaml`](../api/openapi.yaml) (OpenAPI 3.1).
The same engine, rules and audit as Flight SQL: Query data services on every call; the query runs as the signed-in
user over the services they may read and each scan runs as them; one `data-service-query` line and one history entry
per query, with the SQL only as a hash; no row is logged.

| Call | Does |
|---|---|
| `POST /query` | `{"sql", "parameters": [{"type": "DATE", "value": "2026-01-01"}], "maxRows", "project"}`; positional `?`; the result by `Accept` |
| `POST /explain` | the plan, same body; a POST so the SQL stays out of URLs and access logs |
| `POST /query/{id}/cancel` | your own query (Manage data services: anyone's); audited as `data-service-cancel` |
| `GET /services`, `GET /services/{project}/{name}` | the services you may query, with columns, parameters and annotations |

Formats: `application/x-ndjson` (default; first line the columns, one array per row, last line
`{"end": true, …}` or `{"error": {"code", "message"}, …}`), `text/csv` (outcome in the `Helix-Query-Status` trailer
and the history) and `application/vnd.apache.arrow.stream` (the same trailer; on a failure the stream ends with an
incomplete message, so readers report an error: an Arrow stream that just stops reads as complete to pyarrow). The query
id is in the `Helix-Query-Id` header. Errors before the result starts are `application/problem+json` with the Helix
code (`HDS-SQL-*` 400, `HDS-PERMISSION` 403, `HDS-BUSY` 503 with `Retry-After`, `HDS-TIMEOUT` 504, …). Unknown
request fields are refused.

```
curl -u ann -H 'Accept: text/csv' -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT region, SUM(amount) FROM sales WHERE order_date >= ? GROUP BY region","parameters":[{"type":"DATE","value":"2026-01-01"}]}' \
  https://helix.example.com/pentaho/plugin/helix-data-services/api/v1/query
```

## The driver download

`/pentaho/plugin/helix-data-services/api/v1/connect` is a page with the JDBC URL and a download button;
`…/v1/driver` is the jar itself and `…/v1/connection` the same details as JSON. All three need "Query data
services".

## Datasets

The connector **Helix Data Services** lets a dataset read a service: browse projects (namespaces) and services
(tables), describe their columns, and read with the columns, filters and limit pushed down. Settings: server, port,
optional project, user and password or API token, and a CA certificate when the server's certificate isn't trusted by
Java.

## Pipelines

The connection type **Helix Data Services** reads a service from a Table input step: host, port, and the project as
the database name. See [jdbc.md](jdbc.md).

A scan that reaches `scan.maxRows`, `scan.maxBytes` or `scan.maxSeconds` (or Tray's `tray.scans.*` limits) fails the
query with `HDS-ROW-LIMIT`: the result would be cut, and Helix never returns part of a result as if it were all of it.
JDBC `setMaxRows` is different: it returns exactly that many rows, as JDBC defines.

A service published with **"Return the rows up to the limit, with a warning"** (`onRowLimit: cut` in its `.hds`,
CWDI-517) answers differently when its scan reaches `scan.maxRows` (rows only; the byte and time limits still fail):

- the query gets the rows read up to the limit and completes;
- the Helix JDBC driver reports an `SQLWarning` (SQLSTATE `01000`, message `WARN-ROW-LIMIT: the result is cut: the
  scan of PROJECT.NAME stopped at its row limit …`) on the statement and the result set, once the last batch is read;
- REST results end with a `warning` in the NDJSON end line and `end; warning=WARN-ROW-LIMIT` in the
  `Helix-Query-Status` trailer;
- the query history records the outcome `WARN-ROW-LIMIT` (the audit line counts it as answered).

This works only for scans that run as runs of the server (Studio Pipelines), not for scans sent to Tray directly.
Clients that read only rows (the Arrow Flight SQL JDBC/ODBC drivers, and Excel or Power BI through ODBC) don't see the
warning. Leave the option off for services those clients use when a cut result would mislead.

## Administration page

Administration > Data services (CWDI-501) is the plugin's own page, added by an overlay in `plugin.xml`; without the
plugin there is no entry. It needs "Manage data services": the manifest guards the tab and
`/plugin/helix-data-services/api/v1/admin`, and every call checks again.

| Tab | What it does |
|---|---|
| Services | every published service with owner, pipeline version, step and status; Sharing opens the definition's folder in Files (the service takes that folder's sharing); Unpublish deletes the definition file, never the pipeline; Clear cache drops one service's cached scans (off when it has none); under the table, the cache's size, budget and counters, and Clear cache for all services |
| Running queries | id, user, start, services, phase, rows read and the SQL with every literal as `?`; Cancel stops any user's query |
| History | the query history filtered by user, service, outcome (OK, errors, or one code) and hours, with the plan and push-down decisions |
| Settings | the settings in effect, read from `data-services.properties` (the Tray token only as "set"); changed in the file, then a restart; the JDBC driver download |

An administrator's cancel is audited as `data-service-cancel` (actor the administrator, target the services, detail
the query id and its user); an unpublish from the page as `data-service-unpublish` with the administrator as actor;
a cache clear as `data-service-cache-clear`.
Unsafe calls send the CSRF token when the Helix Security Web plugin asks for one.

API, all under `/plugin/helix-data-services/api/v1/admin`: `GET overview`, `POST services/unpublish?project=&name=`,
`POST queries/{id}/cancel`, `GET history?user=&service=&outcome=&hours=&limit=`, `POST cache/clear[?project=&name=]`
(all services without a name; 409 when the cache is off). The overview's `cache` section has `available`, entries,
bytes, budget, largest entry, hits, shared, misses, bypassed, oversize, evictions, the TTLs and entries and bytes per
service.

## Studio Pipelines' data service panel

Studio Pipelines (CWDI-500) marks a step as a data service and calls `/plugin/helix-data-services/api/v1/authoring`.
The pipeline is always read as the signed-in user at its latest saved version, and a publish pins that version. The
author sends the step's fields (names and the pipeline's types) and the fields of the pipeline's source steps; the
push-down analysis reads the saved pipeline file itself (`KtrGraph`, plain XML with no DOCTYPE, then
`LineageAnalyzer`).

| Call | Needs | What it does |
|---|---|---|
| `GET status` | Query data services | what the panel may offer: test, publish, projects |
| `GET services?pipeline=` | read access to the pipeline | the services published from it, for the step badges, each with its `cache` setting (`enabled`, `ttlSeconds`) |
| `POST check` | write access to the pipeline | columns with SQL types, lineage, the push-down plan and warnings, the draft's `parameters` and `columnParameters`, and the saved pipeline's own `pipelineParameters`; writes nothing |
| `POST test` (`sql`, `maxRows` up to 100) | Query data services, Execute, write access | runs the SQL on the draft, which only this query sees; rows, EXPLAIN, plan/queue/run times, rows read and returned; audited as `data-service-test` with a hash of the SQL |
| `POST publish` (`confirm`) | Manage data services, write access | without `confirm`: the warnings only; with it: writes the definition, audited as `data-service-publish` |
| `POST unpublish?project=&name=` | Manage data services, write access to its pipeline | deletes the definition file |
| `GET usage?project=&name=&days=` | Manage data services, or the service's publisher | queries per day, p50/p95, top callers, errors, and the cache hit rate: scans served from the cache (`hit`, `shared`) over scans it could serve (null when none) |
| `POST cache/clear?project=&name=` | Manage data services, or the service's publisher | drops the service's cached scans; audited as `data-service-cache-clear` |

Pipeline parameters (CWDI-622): a draft may carry `parameters` (`[{"name","type","pipelineParameter","default"}]`:
a fixed, typed value for a pipeline parameter) and `columnParameters` (`[{"column","pipelineParameter"}]`: a query's
`=` or `IN` value on the column sets the pipeline parameter). The pipeline parameter must be declared in the saved
pipeline (`<info><parameters>`), the column must be a column of the service, one column per pipeline parameter, the
type must be one a parameter can take (VARCHAR, INTEGER, BIGINT, SMALLINT, DECIMAL, DOUBLE, DATE, BOOLEAN) and the
default must fit it; anything else is refused with `HDS-PARAMETERS`. `GET services` returns both lists for each
service.

A draft is never in the catalog, never in the plan cache and never visible to Flight SQL, JDBC or the REST queries:
only this path passes it to the engine, for one query (`QueryContext.withDraft`).

## Query history

Each query run over Flight SQL is recorded once it ends, including queries refused at admission or that fail. The record keeps the plan as EXPLAIN shows it, what each scan pushed down and what it didn't, the queue wait and total time, rows sent and read, spill, and the outcome (`OK` or the error code and message). It never keeps rows or values of the query: literals in the plan and the executor SQL, pushed filter values, pipeline parameter values and bound parameters all show as `?` (so `WHERE ssn = '123-45-6789'` is kept as `WHERE ssn = '?'`), and quoted values in error messages show as `'?'`. The query's own state is dropped when it ends. Records are kept for `history.days` (default 30) in daily files under the plugin's work folder. Users with "Manage data services" read them newest first:

    GET /pentaho/plugin/helix-data-services/api/v1/history?hours=24&user=ann&limit=200
