# Helix Data Services: use cases

A data service turns the last step of a pipeline into a table that people query with SQL. Nobody copies the data
anywhere first: each query runs the pipeline (or reads the cache) and returns only the rows asked for.

This guide shows five real cases on the sample data that comes with Helix:

- **Meridian Health** (hospitals: encounters, lab results, facilities), project `meridian`;
- **Flowboard SaaS** (a software company: accounts, plans, usage, monthly recurring revenue), project `flowboard`.

| # | Who | Tool | Service |
|---|---|---|---|
| [1](#1-analysts-query-readmissions-from-dbeaver-jdbc) | Analyst | DBeaver or any JDBC tool | `meridian.readmissions` |
| [2](#2-a-python-notebook-reads-mrr-into-pandas-arrow-flight-sql) | Data scientist | Python, pandas | `flowboard.mrr_movements` |
| [3](#3-a-script-reads-accounts-at-risk-over-rest-curl) | App or script | `curl`, any HTTP client | `flowboard.accounts_at_risk` |
| [4](#4-live-bi-in-power-bi-or-excel) | Business user | Power BI, Excel | `meridian.encounters_by_month` |
| [5](#5-parameters-and-push-down-lab-results) | Analyst | Any of the above | `meridian.lab_results` |

Then: [When to use a data service, and when not](#when-to-use-a-data-service-and-when-not).

Every screenshot and every output below comes from a run on a test server with the sample packages installed
(1 January 2027). Each result was checked against the sample database with plain SQL. The server name in the
commands is `helix.example.com`; use your own.

## Before you start

**Who can do what** (the defaults; an administrator changes them on the Roles screen):

| Permission | Default roles | Lets a user |
|---|---|---|
| Query data services | Administrator, Power User | Query services from tools, REST and the driver download |
| Manage data services | Administrator | Publish and unpublish services |

- A query runs the pipeline **as the user**, so querying also needs **Execute**. Business Analyst has neither by
  default. To let business analysts query, an administrator gives that role **Query data services and Execute
  together**.
- Users see only the services whose pipeline folder they may read.
- To publish, a pipeline author needs "Manage data services" and write access to the pipeline. On the test server
  the author had a role "Data Service Author" with both, on the folder `/public/Data Services`.

**Where the SQL endpoint is:** open `/pentaho/plugin/helix-data-services/api/v1/connect` in the browser. It shows the
JDBC URL, the Flight SQL address (port 32010 by default), your projects and the driver download.

![The connect page](images/use-cases/1-connect.png)

**The same steps every time (the pipeline author):**

1. Open the pipeline in **Studio Pipelines**.
2. Double-click the last step, then **Data service**. The panel opens on the right.
3. Set the **Service name** and **Project**. Check the **Columns** and their SQL types.
4. **Check**: it lists what can be pushed down to the source, type warnings and who will see the service.
5. **Test**: run SQL on the saved pipeline. Only you see it; at most 100 rows.
6. **Publish**, and confirm. The service is live at once.

Scenario 1 shows each of these screens. The other scenarios show only what is new.

---

## 1. Analysts query readmissions from DBeaver (JDBC)

**The problem.** Quality analysts need 30-day readmission rates per hospital. The raw data is in the hospital
database, spread over encounters and facilities. Each analyst wrote their own joins and got slightly different
numbers.

**The pipeline.** The sample *Readmissions by Facility*: read inpatient encounters, total them per facility, compute
the rate, sort. The business rule (what counts as a readmission, which encounters count) lives in one place.

![Readmissions by Facility pipeline](images/use-cases/1-pipeline.png)

**Mark the step as a data service.** Double-click *Readmissions by Facility* > **Data service**. Name `readmissions`,
project `meridian`. The Columns list shows each column's pipeline type and the SQL type people will see. Keep
**Keep results in a cache** on (600 seconds).

![The data service panel](images/use-cases/1-panel.png)

**Check.** The check warns about three BigNumber columns: their scale (decimal places) is unknown, so they become
`DOUBLE`. Here they are counts, so that is fine. For an exact `DECIMAL`, give the field its decimal places in the
pipeline (for example in the step that makes it). It also says nothing is pushed down, because the *Totals* step
groups the rows: every query reads the whole (small) result of the pipeline. Last line: who will see the service.

![Check result](images/use-cases/1-check.png)

**Test.** On the **Test** tab, run the query people will run. 14 rows read from the pipeline, 4 returned.

![Test tab](images/use-cases/1-test.png)

**Publish.** **Publish**, then confirm. The dialog repeats the check's warnings.

![Publish confirmation](images/use-cases/1-confirm.png)

**Query from the tool.** In DBeaver: add the Helix JDBC driver (download it from the connect page; class
`com.crosswalkdata.helix.jdbc.HelixDriver`, URL `jdbc:helix://helix.example.com:32010`), connect with your Helix user,
and the navigator shows catalog `helix`, schema `meridian`, view `readmissions`. The full steps are in
[jdbc.md](jdbc.md).

```sql
SELECT FACILITY_NAME, REGION,
       CAST(DISCHARGES AS INTEGER) AS DISCHARGES,
       CAST(IS_READMITTED_30D AS INTEGER) AS READMISSIONS,
       ROUND(100 * READMISSION_RATE, 1) AS READMIT_PCT
FROM meridian.readmissions
ORDER BY READMIT_PCT DESC
LIMIT 5
```

**The result** (run through the JDBC driver as a Power User):

```
FACILITY_NAME                  | REGION  | DISCHARGES | READMISSIONS | READMIT_PCT
Meridian Lakeshore Hospital    | Midwest | 139        | 27           | 19.4
Meridian Cumberland Hospital   | South   | 53         | 10           | 18.9
Meridian Bayou Medical Center  | South   | 82         | 14           | 17.1
Meridian Hill Country Hospital | South   | 48         | 8            | 16.7
Meridian Cuyahoga Hospital     | Midwest | 94         | 15           | 16.0
```

The same numbers as a direct SQL count on the hospital database. The counts are `DOUBLE` in the service (see the
check), so the query casts them to whole numbers.

**Why a data service.** Analysts keep their own tool and plain SQL, but everyone gets the same definition of
"readmission". They need no database account and never see patient-level rows: only what the pipeline outputs. When
the rule changes, the author changes the pipeline and publishes again; every query uses it from then on.

---

## 2. A Python notebook reads MRR into pandas (Arrow Flight SQL)

**The problem.** The finance data scientist models revenue. Monthly recurring revenue (MRR) movements (new,
expansion, contraction, churn) come from a pipeline that the finance team already trusts. Exporting CSV files each
month is slow and goes stale.

**The pipeline.** The sample *MRR Movements by Month* (Flowboard SaaS): read MRR per month and plan, total per month,
compute growth, lost and net new MRR.

![MRR Movements by Month pipeline](images/use-cases/2-pipeline.png)

**Data service.** Name `mrr_movements`, project `flowboard`. The money columns are sums with no fixed number of
decimal places, so they are published as `DOUBLE` (the check says so). Test with the last six months:

![Test tab](images/use-cases/2-test.png)

**Query from the tool.** Install the ADBC Flight SQL driver and pandas:

```bash
pip install adbc-driver-flightsql pyarrow pandas
```

The notebook takes the user and password from the environment, never from the notebook. The server's certificate
(`server.pem`) is only needed when your system doesn't trust it already.

![The notebook](images/use-cases/2-notebook.png)

**The result.** 12 months in a typed pandas DataFrame (`float64` money columns, no CSV parsing). The values match a
direct SQL total on the SaaS database, for example 2025-12: growth 148,888, lost −57,108, net new 91,962.

**Why a data service.** Arrow Flight SQL sends the rows in Arrow, the same column format pandas uses, so there is no
text conversion. The notebook always reads the current numbers from the trusted pipeline. Parameters (`?`) keep the
SQL safe. The data scientist needs no database access, only "Query data services".

---

## 3. A script reads accounts at risk over REST (curl)

**The problem.** Customer success wants a nightly list of accounts that pay for seats they don't use (seat use under
40%), to call them before renewal. A small script should pull the list and post it to their CRM.

**The pipeline.** *Accounts at Risk*: read active accounts with their plan and last month's usage, keep accounts
whose seat use is under 0.4.

![Accounts at Risk pipeline](images/use-cases/3-pipeline.png)

**Data service.** Name `accounts_at_risk`, project `flowboard`. The check says filters can reach the source step,
*Read accounts and usage*.

![Check result](images/use-cases/3-check.png)

![Test tab](images/use-cases/3-test.png)

**Query from the tool.** `curl -u USER` asks for the password. Plain `curl -u` calls need no other token.

```bash
BASE=https://helix.example.com/pentaho/plugin/helix-data-services/api/v1

# one service with its columns
curl -u USER -H "Accept: application/json" $BASE/services/flowboard/accounts_at_risk

# totals per segment, as CSV
curl -u USER -H "Accept: text/csv" -H "Content-Type: application/json" \
  -d '{"sql":"SELECT SEGMENT, COUNT(*) AS ACCOUNTS, ROUND(SUM(CURRENT_MRR), 2) AS MRR_AT_RISK FROM flowboard.accounts_at_risk GROUP BY SEGMENT ORDER BY MRR_AT_RISK DESC"}' \
  $BASE/query
```

```
SEGMENT,ACCOUNTS,MRR_AT_RISK
Enterprise,32,298795.61
Mid-Market,98,181865.76
SMB,76,11670.05
```

The five biggest Enterprise accounts, with a parameter, as NDJSON (the default: a header line, one line per row, an
end line):

```bash
curl -u USER -H "Content-Type: application/json" \
  -d '{"sql":"SELECT ACCOUNT_NAME, SEGMENT, PLAN_NAME, CURRENT_MRR, SEAT_UTILIZATION FROM flowboard.accounts_at_risk WHERE SEGMENT = ? ORDER BY CURRENT_MRR DESC LIMIT 5",
       "parameters":[{"type":"VARCHAR","value":"Enterprise"}]}' \
  $BASE/query
```

```
{"queryId":24,"columns":[{"name":"ACCOUNT_NAME","type":"VARCHAR","nullable":true}, ...]}
["Arc Health Inc.","Enterprise","Enterprise",29601.0,0.381]
["Vertex Networks LLC","Enterprise","Enterprise",26364.0,0.321]
["Pioneer Cloud S.A.","Enterprise","Enterprise",19222.8,0.03]
["Apex Group LLC","Enterprise","Enterprise",17538.0,0.307]
["Orbit Apparel Co.","Enterprise","Enterprise",16230.6,0.279]
{"end":true,"queryId":24,"rows":5,"millis":1581}
```

**The result.** 206 accounts at risk, 492,331 of MRR, matching a direct count on the SaaS database. For a script
that runs unattended, give it its own Helix user with only the rights it needs, and keep the password in a secret
store, never in the script. (Signing in to REST with an API token was not tried for this guide.)

**Why a data service.** The script needs no JDBC driver and no database account: one HTTPS call. The "at risk" rule
stays in the pipeline, where customer success can see it. The end line tells the script the result is complete
(`"end":true` and the row count); a failure comes back as an error code, not as a short list.

---

## 4. Live BI in Power BI or Excel

**The problem.** Operations managers want a monthly report of patient encounters by type and region, refreshed from
the source, without a nightly copy into a warehouse.

**The pipeline.** *Encounters by Month*: read encounters with their month, region, facility and type, and count
encounters, bed days and readmissions.

![Encounters by Month pipeline](images/use-cases/4-pipeline.png)

**Data service.** Name `encounters_by_month`, project `meridian`. Test: encounters per type in 2026.

![Test tab](images/use-cases/4-test.png)

**Query from the tool: Power BI Desktop** (Windows; details in [power-bi.md](power-bi.md)):

1. Copy `Helix.mez` to `Documents\Power BI Desktop\Custom Connectors` and allow custom connectors (see power-bi.md).
2. **Get data > Helix Data Services (Beta)**. Server `helix.example.com`, project `meridian`.
3. Choose **DirectQuery** to keep the data live, or **Import** for a copy that you refresh.
4. Sign in with your Helix user, or an API token.
5. In the Navigator, pick `meridian` > `encounters_by_month` and **Load**.
6. Build a bar chart: axis `ENCOUNTER_TYPE`, value `ENCOUNTERS`, filter `YEAR_MONTH` to 2026. The filter and the
   grouping fold into SQL; **View Native Query** shows it.

**Query from the tool: Excel** (Windows; details in [odbc.md](odbc.md)):

1. Install the Apache Arrow Flight SQL ODBC driver and create a DSN for the Helix server.
2. **Data > Get Data > From Other Sources > From ODBC**, choose the DSN, sign in with your Helix user (**Database**).
3. Pick `meridian` > `encounters_by_month`, then **Transform Data** to filter, or **Load**.
4. **Data > Refresh All** gets the current numbers.

> Screenshots: **to capture on Windows** (see `windows/checklist-CWDI-504.md` for Power BI and
> `windows/checklist-CWDI-505.md` for Excel).

**The result.** On the test server, the same query as the chart (encounters per type, 2026) returned: Outpatient
5,014, Emergency 528, Telehealth 428, Inpatient 284, Day Surgery 66, Observation 3.

**Why a data service.** No warehouse table, no nightly load, no copy that drifts out of date. Power BI and Excel push
filters and grouping into SQL, so only the summary travels. With DirectQuery every visual sends a query, so turn on
the service's cache (as here), or use Import for pipelines that take minutes.

---

## 5. Parameters and push-down: lab results

**The problem.** Lab managers look at results for one region and one test category at a time. The lab results table
has 67,782 rows; reading all of them for each question is slow and wasteful.

**The pipeline.** *Lab Results*: one Table input that joins results, tests and facilities, then the service step.

![Lab Results pipeline](images/use-cases/5-pipeline.png)

**Data service.** Name `lab_results`, project `meridian`. The check says filters can reach *Read lab results
(TABLE_INPUT)*: a filter in a query becomes part of the database query.

![Check result](images/use-cases/5-check.png)

**Test.** West and Chemistry: 1,977 rows read from the pipeline, not 67,782.

![Test tab](images/use-cases/5-test.png)

**Query from the tool.** Use `?` parameters for the values (JDBC `PreparedStatement`, ADBC parameters or REST
`parameters`). Ask `POST /explain` what happens, with the same body as `/query`:

```bash
curl -u USER -H "Content-Type: application/json" \
  -d '{"sql":"SELECT FACILITY_NAME, COUNT(*) AS RESULTS, SUM(IS_CRITICAL) AS CRITICAL FROM meridian.lab_results WHERE REGION = ? AND LAB_CATEGORY = ? GROUP BY FACILITY_NAME ORDER BY FACILITY_NAME",
       "parameters":[{"type":"VARCHAR","value":"West"},{"type":"VARCHAR","value":"Chemistry"}]}' \
  $BASE/explain
```

The part that matters (the `plan` text, shortened):

```
-- scan meridian.lab_results as hds_s0_lab_results
   columns: [REGION, FACILITY_NAME, LAB_CATEGORY, IS_CRITICAL]
   pushed filters: [REGION = ?1, LAB_CATEGORY = ?2]
   pushed limit: -
   pipeline parameters: -
   not pushed: -
```

Both filters and only the four columns used go to the Table input. Compare a filter on a function of a column:

```
   columns: [REGION, FACILITY_NAME]
   pushed filters: -
   not pushed: =(UPPER($0), ?0) (not supported at the source)
```

Then every row is read and Helix filters them. The answer is the same, only slower. Write `REGION = 'West'`, not
`UPPER(REGION) = 'WEST'`.

**The result** (the query above, run):

| FACILITY_NAME | RESULTS | CRITICAL |
|---|---|---|
| Meridian Front Range Hospital | 326 | 9 |
| Meridian Mission Bay Surgery Center | 206 | 1 |
| Meridian Pacific Medical Center | 466 | 5 |
| Meridian Puget Sound Hospital | 493 | 13 |
| Meridian Sonoran Clinic | 250 | 0 |
| Meridian Willamette Clinic | 236 | 0 |

The same as a direct SQL count on the hospital database.

**Why a data service.** The filter runs in the database, so the pipeline reads 3% of the rows. Parameters keep the
values out of the SQL text (no quoting mistakes, no SQL injection). Push-down works when a filter reaches a Table
input, Connector input or MongoDB input with no grouping step in between; scenario 1's *Totals* step is why nothing
is pushed there.

**When the pipeline has a parameter.** Say the Table input's SQL reads a pipeline parameter, `WHERE r.region =
'${LAB_REGION}'`, and the pipeline declares `LAB_REGION` (Pipeline properties, Parameters; default `West`). Without
more, every query runs the pipeline for West, and a query for East finds nothing. Map the column to the parameter, so
a query's value goes to the pipeline (CWDI-622):

1. Save the pipeline, open the service step, choose **Data service**.
2. Under **Columns**, in the row `REGION`, set **Sets pipeline parameter** to `LAB_REGION`.
3. Optional: under **Pipeline parameters**, give another parameter a **Value for this service** and its SQL type, for
   example `FROM_DATE`, `2026-01-01`, `DATE`. Every query of this service then runs with that value. Leave it empty
   to keep the pipeline's default.
4. Choose **Check**. The panel says "Filters that set pipeline parameters: REGION → ${LAB_REGION}".
5. Choose **Publish** and confirm.

A query with `REGION = 'West'` (or `REGION IN ('West', 'East')`, passed as `West,East`) now runs the pipeline with
`LAB_REGION` set to that value. `POST /explain` shows it:

```
   pushed filters: [REGION = 'West']
   pipeline parameters: {LAB_REGION=[West]}
```

A query with no `=` or `IN` on `REGION` runs with the parameter's default, so it sees West only. Helix also applies
the query's own filter to the rows the pipeline returns. Check and Publish refuse a parameter the saved pipeline does
not declare, a column the service does not have, two columns for one parameter, and a value that does not fit its
type (`HDS-PARAMETERS`).

---

## When to use a data service, and when not

| You want | Use | Why |
|---|---|---|
| People query the current output of a pipeline from their own tool (SQL, BI, Python, scripts) | **Data service** | No copy, one definition, access through Helix permissions |
| A reusable table for Helix's own reports, dashboards and analysis, with profiling and certification | **Dataset** | Datasets live inside Helix and are built for its designers. A dataset can also read a data service through the Helix Data Services connector |
| A file or table delivered on a schedule (a CSV to a partner, a table refreshed each night) | **Scheduled output** | Runs once at a set time; readers don't need Helix at all |
| A formatted, paged document (PDF, Excel layout) for people who read, not query | **Report** | Layout, prompts and bursting; not for SQL access |

**Use a data service when:**

- the logic already lives in a pipeline and should stay there;
- readers want SQL or a BI tool, and fresh numbers;
- the result is modest, or the filters reach the source (push-down), so each query reads little.

**Don't use one when:**

- the pipeline takes minutes and many people query it at once: a scheduled output or a dataset is cheaper;
- the reader needs millions of rows each time: a scan stops at 1,000,000 rows by default;
- the pipeline writes somewhere (a data service should only read);
- the readers have no Helix account: use a scheduled output.

**Limits** (the defaults; an administrator changes them, see the [reference](reference.md#limits)): 4 queries at once on
the server, 4 per user, a 30-second queue, 300 seconds per query, 1,000,000 rows and 1 GB per scan. A query that can't
get a place answers "busy" (`HDS-BUSY`, try again in a few seconds).

**The cache.** With **Keep results in a cache** on, a scan's result is kept (600 seconds by default), per user. On the
test server a count on `encounters_by_month` took 691 ms, then 13 ms from the cache. Publishing again, or **Clear
cache** in Administration > Data services, drops it. The cache means a user may see numbers up to 10 minutes old:
turn it off when that matters.

**Permissions.** To query, a user needs "Query data services", **Execute**, and read access to the pipeline's folder.
Without Execute, queries are refused with `HDS-PERMISSION`. The pipeline runs as the user, so that user's own
rights apply.

**What data leaves the server.** Only the rows and columns of the query's answer, sent to the user who asked, over
TLS (Flight SQL and JDBC) or HTTPS (REST). The source data, the pipeline and its connections' passwords stay on the
server. The query history keeps who ran a query, when and how many rows, but the SQL only as a hash. Once the rows are
in Excel, Power BI or a notebook, they are that tool's copy: Helix permissions no longer protect them.
