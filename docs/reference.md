# Helix Data Services: reference

This page is for developers. It lists what the SQL supports, how types map, the JDBC options, the REST endpoints,
the Flight SQL details and the limits. For background, see the [user guide](user-guide.md) and the
[administrator guide](admin-guide.md). The REST contract is in [`api/openapi.yaml`](../api/openapi.yaml).

Examples marked "run" were run on a private test server on 2026-12-30, with the plugin built from `main` at
`a600e51`. Outputs are copied from those runs.

## SQL

Helix plans SQL with Apache Calcite and runs it with DuckDB. Services are views in catalog `helix`, one schema per
project.

Supported (run on the test server unless marked):

- `SELECT` with `WHERE`, `GROUP BY`, `ORDER BY` and `LIMIT`.
- Operators `=`, `<`, `>`, `>=`, `IN`, `BETWEEN`, `IS NULL`, `LIKE`, `AND`, `OR`.
- `COUNT`, `SUM`; `CAST` to `DATE` and `DECIMAL`; `UPPER`.
- Positional parameters `?` over REST, JDBC and Flight SQL.
- `information_schema.tables` and `information_schema.columns`.
- Not run on the test server, but covered by the unit tests: joins, subqueries, `WITH`, `UNION`,
  `OFFSET`, `CASE`. `HAVING` is plain SQL that Calcite plans; no test names it.

Refused (run):

| SQL | Answer |
|---|---|
| `SELEC 1` | `HDS-SQL-PARSE: Non-query expression encountered in illegal context` |
| `DELETE FROM main.orders` | `HDS-SQL-VALIDATE: only queries are allowed (SELECT, WITH, VALUES, set operations)` |
| `SELECT * FROM main.nope` | `HDS-SQL-VALIDATE: ... Object 'nope' not found within 'helix.main'` |
| `SELECT * FROM "/public/hds/orders.ktr"` | `HDS-SQL-VALIDATE: ... Object '/public/hds/orders.ktr' not found` |
| `SELECT * FROM read_csv('/etc/passwd')` | `HDS-SQL-VALIDATE: ... No match found for function signature read_csv(<CHARACTER>)` |

Only published services are tables. There are no file functions.

## Push-down

| Pushed to the source step | Not pushed (Helix applies it) |
|---|---|
| Comparisons of a column with a value or `?` | Functions on the column, such as `UPPER(REGION) = 'WEST'` |
| `IN`, `BETWEEN`, `IS NULL`, `LIKE 'prefix%'`, `OR` of those | Filters on a column the pipeline computes |
| The columns the query uses | `ORDER BY ... LIMIT` (top N) |
| `LIMIT` with no `ORDER BY`, and JDBC `setMaxRows` | A bound `?` on a `TIME` or `TIMESTAMP` column (after CWDI-616) |

Source steps that take push-down: Table input, Connector input and MongoDB input. `POST /explain` shows the
decisions. Checked on a test server with Table input and, on 2026-12-31, with a Connector input over a native connector
connection (MongoDB connector 0.1.1): the columns and the plain comparisons joined with `AND` went into the connector's
read. A connector read has no prefix match and no `OR`: the worker leaves those to the engine, and its log line for the
scan says so (`push-down handed to the step, left out name LIKE_PREFIX (a connector read has no such filter)`). The
answer is the same either way.

`POST /explain` output:

```
   columns: [ORDER_ID, REGION, QTY]
   pushed filters: [REGION = 'East', QTY >= 3, QTY <= 4]
   pushed limit: 5
   not pushed: -
```

and for a computed column:

```
   pushed filters: -
   not pushed: n > 10 (column is computed by the pipeline)
```

## Type mapping

How a pipeline field becomes a SQL column, unless the publisher declares another type:

| Pipeline type | SQL type | Arrow type (run) |
|---|---|---|
| String | `VARCHAR(length)`, or `VARCHAR` | `utf8` |
| Integer | `BIGINT` (declare `INTEGER` or `SMALLINT` to narrow) | `int64` |
| Number | `DOUBLE` | `float64` |
| BigNumber | `DECIMAL(length, precision)`, else `DECIMAL(38, precision)` with a warning; with no precision (scale), `DOUBLE` with a warning (CWDI-658) | `decimal128`; `float64` for `DOUBLE` |
| Date | `TIMESTAMP` (declare `DATE` or `TIME` to narrow) | `timestamp[us]` |
| Timestamp | `TIMESTAMP(9)` (declare `TIMESTAMP WITH TIME ZONE` to widen) | not run |
| Boolean | `BOOLEAN` | `bool` |
| Binary | `VARBINARY` | not run |
| Internet address | `VARCHAR` | `utf8` |

A BigNumber whose precision (the number of decimal places) the pipeline doesn't know, such as a sum from a Group by
step, is published as `DOUBLE`: any value fits, approximately. Before CWDI-658 it became `DECIMAL(38,0)`, and every
value with decimals failed the query with `HDS-SCAN-FAILED`. A service published that way keeps its stored type
until it is published again.

REST parameter types: `VARCHAR` (`CHAR`, `STRING`, `TEXT`), `BIGINT`, `INTEGER` (`INT`), `SMALLINT`, `DOUBLE`
(`FLOAT`, `REAL`), `DECIMAL` (`NUMERIC`), `BOOLEAN`, `DATE` (`2026-06-01`), `TIME` (`10:15:00`) and `TIMESTAMP`
(`2026-06-01T10:15:00`).

A `DATE` or `TIMESTAMP` parameter compared with a `TIMESTAMP` column (a Kettle Date field published "As in the
pipeline") is kept with the engine, like a literal, so the query answers (CWDI-616, checked 2026-12-31 over REST and
JDBC). `EXPLAIN` shows it under `not pushed`.

## JDBC

```
jdbc:helix://server[:port][?option=value&...]
```

Driver class `com.crosswalkdata.helix.jdbc.HelixDriver`. Java 21; the JVM needs
`--add-opens=java.base/java.nio=ALL-UNNAMED`. Default port 32010.

| Option | Meaning |
|---|---|
| `user`, `password` | Helix user name and password |
| `token` | A Helix API token instead (not run on the test server) |
| `project` | Project for unqualified names |
| `tls` | `true` (default) |
| `trustStore`, `trustStorePassword` | Trust store with the server's CA |
| `tlsRootCerts` | PEM file with the server's CA |
| `maxRows` | Most rows any query returns |
| `queryTimeout` | Seconds a query may take |

An unknown option is refused (run):

```
08001 unknown connection option 'foo' in the URL; the options are maxRows, trustStore, user, token, project,
trustStorePassword, queryTimeout, tls, password, tlsRootCerts
```

SQLSTATEs seen on the test server: `28000` (sign-in), `42000` (SQL), `HYT00` (timeout), `08004` (busy), `HY000`
(row limit), `01000` (warning: cut result). More in [jdbc.md](jdbc.md).

## REST

Base: `/pentaho/plugin/helix-data-services/api/v1`. Basic auth or a session. Every call needs "Query data
services".

| Call | Body or query | Answer |
|---|---|---|
| `POST /query` | `{"sql", "parameters": [{"type","value"}], "maxRows", "project"}` | NDJSON (default), CSV or Arrow, by `Accept` |
| `POST /explain` | same as `/query` | `{"plan": "..."}` |
| `POST /query/{id}/cancel` | none | 200; your own query only |
| `GET /services` | none | `{"services": [...]}` |
| `GET /services/{project}/{name}` | none | one service with columns |
| `GET /connection` | none | the JDBC URL and driver details |
| `GET /driver` | none | the JDBC driver jar |

An unknown body field is refused (run):

```
400 {"code":"HDS-REQUEST","detail":"unknown field path; a query takes sql, parameters, maxRows and project"}
```

`GET /services/main/orders` (run, shortened):

```json
{"catalog":"helix","project":"main","name":"orders","version":"t:1798660259715:2324","publishedBy":"admin",
 "columns":[{"name":"ORDER_ID","type":"BIGINT","nullable":true,"pushDown":true},
            {"name":"REGION","type":"VARCHAR(20)","nullable":true,"pushDown":true}, ...],
 "parameters":[],"cache":{"enabled":true,"ttlSeconds":600},"onRowLimit":"fail"}
```

`maxRows` (run):

```
$ curl -u USER -H "Content-Type: application/json" -d '{"sql":"SELECT ORDER_ID FROM main.orders","maxRows":2}' $BASE/query
{"queryId":11,"columns":[{"name":"ORDER_ID","type":"BIGINT","nullable":false}]}
[1]
[2]
{"end":true,"queryId":11,"rows":2,"millis":1401}
```

The query id is in the `Helix-Query-Id` response header. It comes with the first data, so a query that returns
nothing until it ends cannot be cancelled by id over REST before then. Query ids start again at 1 after a restart.

Errors before the result starts are `application/problem+json` with the code, for example
`{"type":"urn:helix:data-services:HDS-SQL-VALIDATE","status":400,"code":"HDS-SQL-VALIDATE","detail":"..."}`.
A failure after rows were sent shows at the end (run):

- NDJSON: a last line with `error` instead of `end`.
- CSV and Arrow: the `Helix-Query-Status` trailer, for example `error; code=HDS-ROW-LIMIT; rows=655360; queryId=92`.
  An Arrow stream that fails is cut so readers report an error.

Status codes: 400 (`HDS-SQL-*`, `HDS-REQUEST`), 403 (`HDS-PERMISSION`, including a scan refused because the user
may not run pipelines), 409 (`HDS-CANCELLED`), 422 (`HDS-ROW-LIMIT`), 503 (`HDS-BUSY`, with `Retry-After`: the
query limits, or no free worker slot for a scan), 504 (`HDS-TIMEOUT`), 500 (`HDS-SCAN-FAILED`, `HDS-EXECUTE`).

## Arrow Flight SQL

- `grpc+tls://server:32010`. TLS only; a plain-text client is refused.
- Sign-in: basic user name and password, or a token. A user without "Query data services" gets
  `HDS-SIGNIN: wrong user name or password`.
- `GetSqlInfo` (run): vendor "Helix Data Services", version 1.1. Table type: `VIEW`.
- Prepared statements: parameter types come from the server. 50 executions of one prepared query ran on the test
  server.
- Column metadata carries `ARROW:FLIGHT:SQL:*` keys: catalog, schema, table, type name, precision, scale, read-only.
- Errors keep the Helix code at the start: `INVALID_ARGUMENT: [FlightSQL] HDS-SQL-PARSE: ...`.

## Limits

| Limit | Setting | Default |
|---|---|---|
| Queries at once | `engine.slots` | 4 |
| Per user | `engine.maxPerUser` | 4 |
| Per service | `engine.maxPerService` | 8 |
| Queue wait | `engine.queueSeconds` | 30 |
| Query time | `engine.timeoutSeconds` | 300 |
| Idle stream | `flight.idleStreamSeconds` | 300 |
| Scan rows | `scan.maxRows` | 1000000 |
| Scan bytes | `scan.maxBytes` | 1073741824 |
| Scan time | `scan.maxSeconds` | 600 |
| Cache | `cache.budget`, `cache.ttlSeconds` | 2GB, 600 |
| History | `history.days` | 30 |
| Draft tests in Studio Pipelines | `maxRows` | 100 |
