# Power BI

Power BI connects to Helix Data Services with the **Helix Data Services** custom connector (`Helix.mez`). It works in
Power BI Desktop and, through the on-premises data gateway, in the Power BI service. It supports Import and
DirectQuery.

The connector talks Arrow Flight SQL through the **Apache Arrow ADBC Flight SQL driver** that Microsoft ships inside
Power BI Desktop and the gateway (`libadbc_driver_flightsql.dll`, Apache-2.0). Nothing else needs to be installed:
no ODBC driver, no Java.

## Install

1. Copy `Helix.mez` to `Documents\Power BI Desktop\Custom Connectors` (create the folder if it is missing).
2. In Power BI Desktop go to **File > Options and settings > Options > Security > Data Extensions**.
   Choose **(Not Recommended) Allow any extension to load without validation or warning**.
3. Restart Power BI Desktop.

The connector is not signed yet, which is why step 2 is needed. A signed `.pqx` (see "Signing" below) lets
organisations keep the recommended setting.

Build `Helix.mez` from the source with `powerbi/build-mez.ps1` (Windows) or `powerbi/build-mez.sh`. It is a zip of
the files in `powerbi/Helix`.

## Connect

**Get data > Helix Data Services (Beta)**.

| Field | Value |
|---|---|
| Server | The Helix Data Services host, with `:port` when it isn't 32010, for example `helix.example.com` |
| Project | Optional. Shows only this project's services, and makes it the default for native SQL |
| Data connectivity mode | Import or DirectQuery |

Then sign in with one of:

- **Helix user name and password**;
- **Helix API token**. Helix sends it as `Authorization: Bearer`.

The connection is always TLS. The server's certificate must be trusted by Windows: a public CA, or your organisation's
CA in the machine's **Trusted Root Certification Authorities**. The ADBC driver uses the Windows certificate store and
has no "trust this certificate" switch.

Power BI keeps the credentials per server, not per project.

## Navigation

The Navigator shows **projects** (folders), then the **services** in them (views). They are the projects and
services you may query. It reads them from Helix's `information_schema`, so no pipeline runs while you browse.
Previews run the service's pipeline, as any query does.

## Query folding

These steps fold into SQL:

- filters, column choices, sorts, Top N, distinct rows and joins between services;
- grouping with sum, average, minimum, maximum and count;
- row counts;
- standard functions: date parts (year, month, day, quarter, week, day of year), `Text.Length`, `Text.Lower`,
  `Text.Upper`, `Text.Replace`, `Number.Abs`, `Number.Mod`, `Number.Power` and `Number.Sqrt`.

Helix then pushes what it can into the pipeline. Right-click a step and choose **View Native Query** to see the SQL.
`SUM` and `AVG` stay exact on decimal columns.

Steps that don't fold are applied by Power BI after the rows arrive (Import), or refused (DirectQuery). In this first
version these don't fold:

- `Text.Contains`, `Text.StartsWith`, `Text.EndsWith`, `Text.Start` and `Text.End`;
- `Number.Round`: Power Query rounds half to even, SQL rounds half away from zero;
- `Date.DayOfWeek`: the weeks start on different days.

Use them on small results, or put them in the pipeline.

**Native SQL:** `Value.NativeQuery(Helix.Contents("server"){[Name = "main"]}[Data], "SELECT ...")`. Steps after
it still fold.

## DirectQuery

Every visual sends SQL to Helix, and every query runs the service's pipeline. That suits services that read from a
database with push-down, or that have a result cache (`cache` in the service settings). Pipelines that take minutes
should use Import.

## Errors you may see

| Message | Meaning |
|---|---|
| `HDS-SIGNIN: wrong user name or password` | Power BI asks for credentials again |
| `HDS-SIGNIN-LOCKED` | Too many wrong sign-ins from this address; wait or ask an administrator |
| `HDS-SQL-VALIDATE: ... not found` | The service is gone, or you may no longer see it |
| `certificate signed by unknown authority` | Windows does not trust the server's certificate (see Connect) |
| `HDS-BUSY` | The server is at its query limit; the refresh can be retried |

## Power BI service (gateway)

Install the **on-premises data gateway** (standard mode). Copy `Helix.mez` to the gateway's custom connectors folder,
which is set in the gateway app under **Connectors**, and restart the gateway. Then add a data source of type Helix
Data Services in the Power BI service, with the same server and credentials. The gateway machine must trust the
server certificate too. This has not been tested yet (see the CWDI-504 test plan).

## Signing and certification

- **Signing**: a `.pqx` signed with a code-signing certificate, made with `MakePQX` from the Power Query SDK tools,
  and its thumbprint added to the `TrustedCertificateThumbprints` registry value. Then the recommended security
  setting can stay on. This needs a CrossWalk Data code-signing certificate.
- **Certification**: Microsoft's connector certification ships the connector with Power BI. It needs a signed
  connector, documentation, tests and a support contact. It can come later.

## Tested

CWDI-504 test plan (Confluence): PQTest checks on a GitHub Windows runner, and Power BI Desktop on the Windows test
machine.
