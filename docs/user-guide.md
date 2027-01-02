# Helix Data Services: user guide

This guide is for people who publish data services and people who query them.
For the server side, see the [administrator guide](admin-guide.md).
For exact SQL, types and endpoints, see the [reference](reference.md).
For worked examples on the sample data (DBeaver, Python, curl, Power BI and Excel, push-down), see the
[use cases](use-cases.md).

Every example below was run on a private test server on 2026-12-30, with the plugin built from `main` at `a600e51`.
The outputs are copied from those runs. Examples that could not be run there say so.

## What a data service is

A data service is a pipeline step that you can query with SQL, like a database table.

- You build a pipeline in Studio Pipelines, as usual.
- You mark one step as a data service and publish it.
- People then query that step with SQL from DBeaver, Python, Excel, Power BI, a report, or `curl`.
- Each query runs the pipeline up to that step, as the person who asked. Nothing after the step runs.

A service has a project and a name, for example `main.orders`. `main` is the default project.

The service pins the pipeline version you published. If you change the pipeline later, queries keep using the
published version until you publish again.

## Publish a service from Studio Pipelines

You need the "Manage data services" permission and write access to the pipeline.

1. Open the pipeline in Studio Pipelines and save it.
2. Open the step that gives the rows you want to share. Choose **Data service**.
3. Under **Columns**, check the column names and SQL types. A Kettle Date field becomes `TIMESTAMP` unless you pick
   `DATE`.
4. Choose **Check**. The panel shows which source steps can take filters. For example:
   "Filters can reach: Orders (TABLE_INPUT)".
5. Choose **Test** and run a query, for example `SELECT REGION, COUNT(*) FROM main.orders GROUP BY REGION`.
   The test runs on your saved draft. Nobody else sees it.
6. Choose **Publish**. Read the warnings in the dialog and confirm.
   The panel says "Published main.orders." and the step gets a SQL tag.
7. The **Usage** tab shows queries per day, slow queries, errors and the cache hit rate.

Options when you publish:

- **Result cache**: on or off, and how long results are kept.
- **When the scan reaches the row limit**: fail the query (the default), or return the rows up to the limit with a
  warning. See [Row limits](#row-limits).
- **Pipeline parameters** (shown only when the pipeline has parameters; CWDI-622):
  - Under **Columns**, **Sets pipeline parameter** maps a column to one of the pipeline's parameters. A query with
    `=` or `IN` on that column passes its value to the parameter (`IN` values are joined with commas). Without such a
    filter the parameter keeps its default. Each parameter can be set by one column.
  - Under **Pipeline parameters**, **Value for this service** gives a parameter a fixed value, with its SQL type, for
    every query of this service. Leave it empty to keep the pipeline's default.

  Check and Publish refuse a parameter the saved pipeline does not declare, a column the service does not have, and a
  value that does not fit its type (`HDS-PARAMETERS`). After **Check**, the panel lists the mappings, for example
  "Filters that set pipeline parameters: REGION → ${REGION}". `POST /explain` shows them as `pipeline parameters:`.

## Who can query

- You need the "Query data services" permission. By default, Administrator and Power User have it. For other roles,
  an administrator gives "Query data services" and Execute together.
- You see only the services whose folder you may read.
- A query runs the pipeline as you, so you also need **Execute**. Without it, queries are refused with
  `HDS-PERMISSION`.

## DBeaver and other Java tools (JDBC)

The server offers its JDBC driver for download. In the console, open the account menu and choose **Connect with SQL
tools**, or download it with `curl` (run on the test server):

```
$ curl -u USER -o helix-jdbc.jar https://helix.example.com/pentaho/plugin/helix-data-services/api/v1/driver
200 33345421 bytes application/java-archive
```

Then set up DBeaver as [jdbc.md](jdbc.md) says. The URL looks like this:

```
jdbc:helix://helix.example.com:32010
```

A query run through the driver on the test server:

```
SELECT REGION, COUNT(*) AS N, SUM(AMOUNT) AS T FROM main.orders
WHERE REGION IN ('North','East') GROUP BY REGION ORDER BY REGION
-> 2 rows: East,1000,499750.0; North,1000,497750.0
```

Not run on the test server: the DBeaver window itself. The driver calls that DBeaver makes (sign-in, table list,
columns, queries, prepared statements, timeouts) were run with a small Java program.

## Python (Arrow Flight SQL with ADBC)

Install `adbc-driver-flightsql` and `pyarrow` with pip. Then:

```python
import adbc_driver_flightsql.dbapi as fs

conn = fs.connect("grpc+tls://helix.example.com:32010", db_kwargs={
    "username": "USER", "password": "PASSWORD",
    # only when the server's certificate is not trusted by your system:
    "adbc.flight.sql.client_option.tls_root_certs": open("server.pem").read()})
cur = conn.cursor()
cur.execute("SELECT REGION, COUNT(*) AS N, SUM(AMOUNT) AS T FROM main.orders WHERE REGION = ? GROUP BY REGION",
            ("North",))
print(cur.fetch_arrow_table().to_pylist())
conn.close()
```

Output on the test server:

```
[{'REGION': 'North', 'N': 1000, 'T': 497750.0}]
```

`conn.adbc_get_objects()` lists catalog `helix`, one schema per project and one table per service.

## REST with curl

Base URL: `https://helix.example.com/pentaho/plugin/helix-data-services/api/v1`. `curl -u USER` asks for the
password. Plain `curl -u` calls need no CSRF token.

List the services you may query:

```
$ curl -u USER -H "Accept: application/json" $BASE/services
```

The answer is JSON with a `services` list. On the test server it named `main.big`, `main.bigcut`, `main.filtered`,
`main.orders`, `main.orders_param`, `main.sales`, `main.slow` and `main.via_jdbc`.

Run a query. The default answer is NDJSON: the columns first, one array per row, then an end line.

```
$ curl -u USER -H "Content-Type: application/json" \
    -d '{"sql":"SELECT REGION, COUNT(*) AS N FROM main.orders WHERE REGION IN (?, ?) GROUP BY REGION ORDER BY REGION","parameters":[{"type":"VARCHAR","value":"East"},{"type":"VARCHAR","value":"West"}]}' \
    $BASE/query
{"queryId":8,"columns":[{"name":"REGION","type":"VARCHAR","nullable":true},{"name":"N","type":"BIGINT","nullable":false}]}
["East",1000]
["West",1000]
{"end":true,"queryId":8,"rows":2,"millis":1166}
```

Ask for CSV with `-H "Accept: text/csv"`. The outcome comes in a trailer at the end (`--raw -D -` shows it):

```
$ curl -u USER -H "Accept: text/csv" -H "Content-Type: application/json" --raw -D - \
    -d '{"sql":"SELECT REGION, SUM(QTY) AS Q FROM main.orders GROUP BY REGION ORDER BY REGION"}' $BASE/query
REGION,Q
Central,5000
East,4998
...
Helix-Query-Status: end; rows=5; queryId=9
```

Ask for Arrow with `-H "Accept: application/vnd.apache.arrow.stream" -o result.arrows`, then read the file with
pyarrow.

## Excel (ODBC)

Excel connects through the Apache Arrow Flight SQL ODBC driver. The steps are in [odbc.md](odbc.md).

Not run on the test server: there is no Windows, Excel or ODBC driver there. What was checked is the server side that
the ODBC driver uses: TLS sign-in, the table list (`information_schema.tables`, `information_schema.columns`), the
server info ("Helix Data Services 1.1") and the column types.

## Power BI

Power BI connects through ADBC with the Arrow Flight SQL connector. The steps are in [power-bi.md](power-bi.md).

Not run on the test server: there is no Windows or Power BI there. The server side that Power BI uses was checked, as
for Excel.

## What push-down means

A query does not always read the whole pipeline. When it can, Helix passes parts of your query to the source step
(for example, a Table input), so the source reads less. This is push-down.

- **Filters**: `WHERE REGION = 'West'` read 1000 of 5000 rows on the test server.
- **Columns**: only the columns you ask for are read.
- **LIMIT**: `LIMIT 7` read 7 rows.

Some things stay with Helix and are not pushed. Examples: `UPPER(REGION) = 'WEST'`, a filter on a column the pipeline
computes, and "top N" (`ORDER BY ... LIMIT`). The answer is the same; the query just reads more.

To see what is pushed, ask for the plan with `$BASE/explain` (same body as `/query`):

```
-- scan main.orders as hds_s0_orders
   columns: [ORDER_ID, REGION]
   pushed filters: [REGION = 'East']
   pushed limit: 5
   pipeline parameters: -
   not pushed: -
```

## Row limits

A scan reads at most `scan.maxRows` rows (1,000,000 by default). What happens at the limit depends on the service:

- **Fail** (default): the query fails, so you never get part of a result as if it were all of it.

  ```
  HDS-ROW-LIMIT: the scan of main.big reached a limit: The scan reached its limit (maxRows).. The result would be
  cut, so the query fails. Add a filter or a LIMIT, ...
  ```

- **Return the rows with a warning**: you get the rows up to the limit and a warning. In JDBC this is an
  `SQLWarning` with SQLSTATE `01000`:

  ```
  WARN-ROW-LIMIT: the result is cut: the scan of main.bigcut stopped at its row limit, so only the rows read up to
  there are in it
  ```

  Excel and Power BI do not show this warning.

## Common errors

These messages were seen on the test server.

| You see | What it means |
|---|---|
| `HDS-SIGNIN: wrong user name or password` | Wrong sign-in, or you lack "Query data services" |
| `You need the Query data services permission` (REST, 403) | You lack "Query data services" |
| `HDS-SQL-VALIDATE: ... Object 'nope' not found within 'helix.main'` | No such service, or you may not read it |
| `HDS-SQL-PARSE: Non-query expression encountered in illegal context` | The SQL is not a query |
| `HDS-SQL-VALIDATE: only queries are allowed (SELECT, WITH, VALUES, set operations)` | Helix is read-only |
| `HDS-BUSY: you already run 1 queries at once, the most one user may (per-user limit)` | Too many queries at once; try again |
| `HDS-TIMEOUT` | The query took longer than allowed |
| `HDS-PERMISSION: ... You don't have permission to run pipelines. Ask an administrator for Execute.` | You need Execute |
| `HDS-BUSY: ... found no free worker slot` | All workers are busy; try again shortly |
