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
| Query data services (`dataservices.query`) | Administrator, Power User, Business Analyst | Signing in to the SQL endpoint; the driver download and connect page |
| Manage data services (`dataservices.admin`) | Administrator | Publishing and removing services (CWDI-499) |

Default roles are given on the first install only. A user sees a service only when they may also read its definition
file (`.hds`) in the repository; a token limited to other uses (scoped API token) can't sign in.

## Signing in

The SQL endpoint checks the user name and password with the server's own sign-in rules (lockouts, LDAP or whatever
the server uses), or a Helix API token (`hlx_...`) as the password or `token` property. Passwords are never logged.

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

## Query history

Each query run over Flight SQL is recorded once it ends, including queries refused at admission or that fail. The record keeps the plan as EXPLAIN shows it, what each scan pushed down and what it didn't, the queue wait and total time, rows sent and read, spill, and the outcome (`OK` or the error code and message). It never keeps rows or values of the query: literals in the plan and the executor SQL, pushed filter values, pipeline parameter values and bound parameters all show as `?` (so `WHERE ssn = '123-45-6789'` is kept as `WHERE ssn = '?'`), and quoted values in error messages show as `'?'`. The query's own state is dropped when it ends. Records are kept for `history.days` (default 30) in daily files under the plugin's work folder. Administrators ("Administer data services") read them newest first:

    GET /pentaho/plugin/helix-data-services/api/v1/history?hours=24&user=ann&limit=200
