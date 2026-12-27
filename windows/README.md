# Testing BI clients on Windows

Scripts for checking Helix Data Services with Windows-only clients (CWDI-505 ODBC and Excel, CWDI-504 Power BI)
on a Windows machine **without** a Helix server. They build and start the **sandbox**: a stand-alone Helix Data
Services endpoint (module `sandbox`) with sample services, listening on `localhost:32010` with TLS.

Nothing on the test machine connects to any other Helix machine. Certificates, passwords and the API token are made
on the test machine by `java -jar helix-data-services-sandbox.jar init C:\HelixSandbox\conf`; none are in this
repository.

## Sample services (project `main`)

| Service | Rows | Columns |
|---|---|---|
| `orders` | 1,000,000 | order_id BIGINT, customer_id BIGINT, region VARCHAR(20) (1 in 97 is NULL), status VARCHAR(10), quantity INTEGER, unit_price DOUBLE, amount DECIMAL(12,2), order_date DATE, ordered_at TIMESTAMP(9), shipped BOOLEAN |
| `customers` | 10,000 | customer_id BIGINT, name VARCHAR(40), segment VARCHAR(20), country VARCHAR(2) |
| `type_samples` | 4 | one column of each type; row 2 has non-ASCII text and small extremes, row 3 the largest values, row 4 is NULL everywhere but `id` |
| `orders_slow` | as orders | the orders, sent in about 10 seconds: for cancel and timeouts |

Useful numbers: `orders` has 98,951 rows with `region = 'North' AND order_date >= DATE '2024-01-01'` and 10,309 with
a NULL region.

Users: `analyst` sees every service; `viewer` sees only `customers`. `analyst` also has an API token.

## CWDI-505: ODBC and Excel

In **Windows PowerShell, as Administrator**:

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force
Invoke-WebRequest https://raw.githubusercontent.com/rmansoor/helix-data-services/<commit>/windows/setup-odbc-test.ps1 -OutFile setup-odbc-test.ps1
.\setup-odbc-test.ps1 -Ref <commit>
```

`<commit>` is the full commit id to test, normally the `main` commit the reviewer names (for CWDI-505:
`cf276dad4b1d81600c58e6e706f0aa603ec0df61`). Without `-Ref` the script builds `main`.

It downloads and checks (pinned SHA-256/SHA-512) Temurin JDK 21, Maven and the Apache Arrow Flight SQL ODBC driver
27.0.0; builds the sandbox from the source at `<commit>`; starts it; installs the driver; makes the system DSN
**Helix Sandbox**; and runs the ODBC checks (`OdbcCheck.cs`). The report is `C:\HelixSandbox\logs\odbc-check.txt`,
with passwords and the token masked. Then follow the Excel checklist on Confluence (child page of the CWDI-505 test
plan).

| Command | What it does |
|---|---|
| `.\setup-odbc-test.ps1 -SkipBuild` | Run the checks again without building |
| `C:\HelixSandbox\stop-sandbox.ps1` / `start-sandbox.ps1` | Stop / start the sandbox |
| `Remove-Item -Recurse C:\HelixSandbox` | Remove everything (stop the sandbox first; uninstall the driver in Apps) |

The sign-ins are in `C:\HelixSandbox\conf\sandbox.properties`, readable only by you, SYSTEM and Administrators.

## CWDI-504: Power BI

In **Windows PowerShell, as Administrator**:

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force
Invoke-WebRequest https://raw.githubusercontent.com/rmansoor/helix-data-services/<commit>/windows/setup-powerbi-test.ps1 -OutFile setup-powerbi-test.ps1
.\setup-powerbi-test.ps1 -Ref <commit>
```

It runs `setup-odbc-test.ps1 -SkipOdbc -SkipChecks` (the sandbox), trusts the sandbox certificate in
`Cert:\LocalMachine\Root`, builds `Helix.mez` into `Documents\Power BI Desktop\Custom Connectors`, and checks the
connector with PQTest from `Microsoft.PowerQuery.SdkTools` 2.160.2 (nuget.org, pinned SHA-512). The report is
`C:\HelixSandbox\logs\powerbi-check.txt`. `-Probes` adds folding probes; `-RemoveCertificate` undoes the trust and
stops the sandbox. The sandbox prints every SQL statement it receives to `C:\HelixSandbox\logs\sandbox.out.log`.
Power BI Desktop is installed by hand; then follow `checklist-CWDI-504.md`.
