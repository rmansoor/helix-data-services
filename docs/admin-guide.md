# Helix Data Services: administrator guide

This guide is for people who install and run Helix Data Services on a Helix server.
For publishing and querying, see the [user guide](user-guide.md). For every setting and endpoint, see
[server-plugin.md](server-plugin.md) and the [reference](reference.md).

The steps and messages below were run or seen on a private test server on 2026-12-30: a Helix server build of
2026-12-29, the plugin from `main` at `a600e51`, Studio Pipelines and the bundled Tray with one worker.

## What you need

- A Helix server with Studio Pipelines and the bundled Tray (helix-tray) installed. Queries read pipelines through
  Tray workers.
- Java 21 on the server.
- A TLS certificate and key for the SQL endpoint. The plugin ships a self-signed one for tests.
- A free port for the SQL endpoint (Arrow Flight SQL). The default is 32010.

## Install

Install the plugin package with the Plugin Manager tool, then apply:

```
./helix-plugins.sh --server pentaho-solutions/system install helix-data-services-<version>.hpk --yes
./helix-plugins.sh --server pentaho-solutions/system apply
```

Then restart the server. The plugin starts with the server. The SQL endpoint is off until you turn it on.

## Turn on the SQL endpoint

Edit `pentaho-solutions/system/helix-data-services/data-services.properties`. Your changes are kept on upgrade.

```properties
flight.enabled=true
flight.port=32010
tls.certificate=tls/server.pem
tls.privateKey=tls/server-key.pem
```

Restart the server. A wrong key or value stops the endpoint, and the server log says why.

Clients must trust the certificate. With a self-signed certificate, give clients the `server.pem` file. On the test
server, a client that did not trust it was refused, and so was a plain-text connection.

## Permissions

| Permission | Default roles | Lets a user |
|---|---|---|
| Query data services | Administrator, Power User | Sign in to the SQL endpoint, use the REST API, download the driver |
| Manage data services | Administrator | Publish and unpublish, open Administration > Data services, read the query history |

You set them on the Roles screen, under Helix Data Services.

Give "Query data services" and **Execute** together: a query runs the pipeline as the user, so a role with Query but
without Execute can sign in but every query is refused. Business Analyst doesn't get "Query data services" by default
for that reason (CWDI-498): it has no Execute by default. To let business analysts query, give that role both.

Defaults apply when the plugin is first installed on a server. A server that installed an earlier build, which gave
Business Analyst "Query data services", keeps that grant: remove it on the Roles screen, or give the role Execute too.

Three more things decide what a user sees and can do:

- **Folder access.** A service is listed and readable only for users who may read its definition file. The file sits
  next to the pipeline and takes that folder's sharing. On the test server, a Power User did not see a service whose
  folder only administrators may read.
- **Execute.** Each query runs the pipeline as the user, so the user also needs Execute. A user with "Query data
  services" but no Execute gets `HDS-PERMISSION` (REST 403, JDBC SQLSTATE 42501) "... was refused as a run of the
  server: You don't have permission to run pipelines. Ask an administrator for Execute."
- **Publishing** needs write access to the pipeline as well as "Manage data services". A Power User who tried got
  `HDS-PERMISSION: you may not change the pipeline /public/hds/sales.ktr`.

## Administration > Data services

The page needs "Manage data services". It has four tabs.

- **Services**: every published service, its owner, pipeline version and step. **Sharing** opens its folder in
  Files. **Unpublish** removes the service, never the pipeline. **Clear cache** drops one service's cached results.
  The cache's size and counters are under the table.
- **Running queries**: who runs what, the phase and rows read. Values in the SQL show as `?`. **Cancel** stops a
  query.
- **History**: past queries, filtered by user, service, outcome and hours, with the plan and push-down.
- **Settings**: the settings in effect and the JDBC driver download. Change settings in the file, then restart.

Known issue: the Services tab and the Services column show `[object Object]` instead of "Services" (CWDI-619).

## Limits

All limits are in `data-services.properties`. Defaults:

| Setting | Default | What it limits |
|---|---|---|
| `engine.slots` | 4 | Queries running at once on the server |
| `engine.maxPerUser` | 4 | Queries one user runs at once |
| `engine.maxPerService` | 8 | Queries on one service at once |
| `engine.queueSeconds` | 30 | How long a query waits for a free slot |
| `engine.timeoutSeconds` | 300 | How long a query may run |
| `scan.maxRows` | 1000000 | Rows one scan of a pipeline may read |
| `scan.maxBytes` | 1073741824 | Bytes one scan may read |
| `scan.maxSeconds` | 600 | Seconds one scan may run |

What users see at a limit (from the test server):

- Too many queries: after the queue wait, `HDS-BUSY` (REST 503 with `Retry-After`). With `engine.maxPerUser=1` and
  `engine.queueSeconds=5`: "HDS-BUSY: you already run 1 queries at once, the most one user may (per-user limit); the
  query waited 5 s to start. Try again later".
- Too slow: `HDS-TIMEOUT`. A JDBC query with a 3-second timeout stopped after about 3 seconds.
- Too many rows: `HDS-ROW-LIMIT`, unless the service was published to return the rows with a warning.

Tray has its own scan limits (`tray.scans.*`) and worker slots (`worker.slots` in `tray/bundled.properties`). When no
worker slot is free, users get `HDS-BUSY ... found no free worker slot` (REST 503 with `Retry-After`), after Studio
Pipelines' wait for a slot; they can try again.

## Result cache

The cache keeps scan results for a short time, per user, so repeated queries are fast.

- `cache.enabled` (default `true`), `cache.budget` (default `2GB`), `cache.ttlSeconds` (default 600).
- Publishing a service again drops its cached results. So does **Clear cache**.

On the test server, the same query took 2953 ms, then 54 ms from the cache. After the service was published again,
the cache had 0 entries and the next query read the pipeline (641 ms).

## History and audit

**History.** Each query is recorded when it ends: the plan, push-down, times, rows and outcome. It never keeps
values: literals and parameters show as `?`. Records are kept for `history.days` (default 30). On the test server,
no filter value, date or amount from the queries appeared in the history.

**Audit.** Each event writes one line to the server's audit trail, logger `helix.audit`. A real line:

```
INFO  [helix.audit] data-service-query ok actor=<user> target=main.orders@1.2 detail=query=50 outcome=OK rows=1
bytes=9 ms=9 queueMs=0 cache=hit pushDown=[main.orders: 1 filters, 3333 rows read] sql=sha256:4805bd06...
```

Line types: `data-service-query`, `data-service-access`, `data-service-publish`, `data-service-unpublish`,
`data-service-cancel`, `data-service-cache-clear`. The SQL is kept only as a hash. The test run wrote 152 such
lines.

## Tray requirements

With `scan.source=auto` (the default), each scan is a short run of the server on the Tray workers. You need:

- the bundled Tray and at least one worker running;
- enough worker slots for your users' queries (`worker.slots`);
- worker memory for your pipelines (`worker.heap`);
- every plugin the published pipelines use, installed on the workers. For example, a MongoDB input needs the MongoDB
  plugin on the workers: the server and its bundled worker don't ship it. Put the plugin folder (`mongodb-plugins`, with
  its `lib/`) in `pentaho-solutions/system/kettle/plugins/` and restart the server. With it, a MongoDB input's find
  query takes the scan's filters as wider conditions and a projection (CWDI-525); the worker log line of each scan
  says what was pushed.
- a worker whose Tray plugin includes CWDI-617, if a published pipeline's Table input uses a pipeline parameter
  (`${MIN_QTY}`). An older worker fails every scan of it with "The scan couldn't start on the worker" and the log line
  `Unknown JDBC escape sequence`.

With `scan.source=tray`, scans go to `tray.url` instead, and the worker reads the pipeline from its own repository
connection (`tray.repository`, the Carte's `<repository>`). It loads the pipeline revision the service pins, not the
latest saved one (CWDI-510), so queries keep answering from the published revision with its push-down. If the
repository no longer has that revision, the query fails with `HDS-SCAN-FAILED ... The worker couldn't start the
transformation; its log says why`, and the worker log says `the service pins revision 1.1 of /public/.../sales.ktr,
which the repository no longer has; publish the service again`. Publish the service again. The worker needs the PUR
repository plugin and a JAX-WS runtime on its class path; the worker bundled with the server has neither, because
it takes the server's runs only.

While a scan runs, it is listed by Studio Pipelines (`/plugin/studio-pipelines/api/v1/runs/scans`) and in Tray's audit
log, with the user as owner.

## Troubleshooting

These messages were seen on the test server.

| Message | Cause | What to do |
|---|---|---|
| `HDS-SIGNIN: wrong user name or password` | Wrong sign-in, or the user lacks "Query data services" | Check the password and the user's roles |
| `You need the Query data services permission` (REST 403) | The user lacks the permission | Give it on the Roles screen |
| `You need the Manage data services permission` (REST 403) | A non-administrator used the admin API | Expected |
| `HDS-PERMISSION: ... was refused as a run of the server: You don't have permission to run pipelines. Ask an administrator for Execute.` (403) | The user lacks Execute | Give Execute |
| `HDS-PERMISSION: ... was refused as a run of the server: Tray refused the pipeline's folder.` (403) | Tray's allowed folders (`tray.sources.allowed.*`) don't include the pipeline's folder | Allow the folder on Tray |
| `HDS-BUSY: ... found no free worker slot ... (Tray: 503 no_worker)` (503) | All worker slots are busy | Try again; add slots or workers |
| `HDS-SCAN-FAILED: ... The scan failed on the worker: the worker's answer broke off` | The worker or server stopped during the scan | Check that Tray and the worker run; see `tray.log` and the worker log |
| `HDS-SCAN-FAILED: ... The scan couldn't start on the worker` with `Unknown JDBC escape sequence` in the worker log | The pipeline's Table input SQL uses a `${parameter}` (CWDI-617) | Fixed in the worker; until then, avoid parameters in services |
| `HDS-SCAN-FAILED: ... The worker couldn't start the transformation; its log says why` with `the service pins revision ... which the repository no longer has` in the worker log | `scan.source=tray`: the pinned pipeline revision is gone from the repository's history | Publish the service again |
| `HDS-SCAN-FAILED: ...` with `The connector connection X needs a Helix server` in the worker log | `scan.source=tray` and a Connector input: a standalone worker has no run grant for connector connections | Use `scan.source=auto` (scans as server runs) for services over connector connections |
| `HDS-ROW-LIMIT: the scan of main.big reached a limit` | The scan hit `scan.maxRows` | Ask users to filter, or raise the limit |
| `HDS-BUSY: ... (per-user limit)` | Admission limits | Raise `engine.maxPerUser` or `engine.slots` |

Server log: `tomcat/logs/pentaho.log`. Tray and worker logs: `tray/logs/tray.log` and `tray/logs/worker.log`. The settings in effect are on the Settings tab.
