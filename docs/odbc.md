# Connecting Excel and other ODBC tools to Helix Data Services

Excel, Microsoft Query, Power BI's generic ODBC connector and other ODBC tools connect to Helix Data Services
through the **Apache Arrow Flight SQL ODBC driver**. Helix does not ship an ODBC driver of its own.

| | |
|---|---|
| Driver | Apache Arrow Flight SQL ODBC Driver, version 25.0.1 or later. Tested with **27.0.0** (CWDI-505). |
| Licence | Apache License 2.0. The older Dremio-branded builds (version 0.9.x, "Arrow Flight SQL ODBC Driver") are under the LGPL: do not use them with Helix. |
| Download | The 64-bit MSI from the Apache Arrow GitHub release, for example `Apache-Arrow-Flight-SQL-ODBC-27.0.0-win64.msi` from https://github.com/apache/arrow/releases/tag/apache-arrow-27.0.0. Its SHA-256 is `aa2b423cd5b0af5c08f82d53424059d6b89876556af902a8bafd8f505b06e078`. |
| Platforms | Windows, 64-bit. Use the 64-bit editions of Excel and Power BI. |

## 1. Install the driver

1. Download the MSI and compare its SHA-256 with the value above (`Get-FileHash <file>` in PowerShell).
2. Run it as an administrator. It adds the driver **Apache Arrow Flight SQL ODBC Driver** to the 64-bit ODBC
   administrator.

Silent install: `msiexec /i Apache-Arrow-Flight-SQL-ODBC-27.0.0-win64.msi /qn /norestart`.

## 2. Create a data source (DSN)

Open **ODBC Data Sources (64-bit)**, then **System DSN** (for every user of the machine) or **User DSN**, and
**Add**. Choose **Apache Arrow Flight SQL ODBC Driver**.

| Setting | Value for Helix |
|---|---|
| Data source name | Any name, for example `Helix` |
| Host | The Helix server's host name, as written in its TLS certificate |
| Port | The Helix Data Services Flight SQL port. Ask your administrator; it is a separate port from the web console. |
| Use encryption (TLS) | **On.** Helix accepts plain-text connections only from the server machine itself. |
| Use system trust store | On when the server's certificate comes from a certificate authority Windows trusts. Off for a private or self-signed certificate: then set **Trusted certificates** to the `.pem` file your administrator gives you. |
| Disable certificate verification | Off. Do not turn it on: anyone on the network could then read your password and your data. |
| User and password | Your Helix user name and password. You can leave them out of the DSN and type them in Excel. |
| Token | Instead of a user and password: a Helix API token. |

The same settings as a connection string:

```
Driver={Apache Arrow Flight SQL ODBC Driver};host=helix.example.com;port=32010;useEncryption=true;
useSystemTrustStore=false;trustedCerts=C:\Helix\helix-server.pem;uid=alex;pwd=...
```

### Helix options

The driver passes any connection-string key it does not know itself to the server. Helix understands two of them:

| Key | Meaning |
|---|---|
| `project` | The project whose services unqualified names refer to (default `main`). |
| `max-rows` | The most rows any one result may return. |

Helix refuses any other key with **HDS-OPTION: unknown connection option**, so that a typing mistake does not go
unnoticed. The driver's own `chunkBufferCapacity` is the one exception: the driver sends it to the server, and Helix
ignores it.

## 3. Excel

**Data > Get Data > From Other Sources > From ODBC**.

1. Choose your DSN. Under **Advanced options** you may type a SQL statement instead of choosing a service.
2. When Excel asks for credentials, choose **Database** and type your Helix user name and password.
   Excel remembers them per data source; change them in **Data > Get Data > Data Source Settings**.
3. The Navigator shows the Helix catalog, then your projects, then the services you may query. Pick one and choose
   **Load**, or **Transform Data** to filter first. Power Query sends filters, column choices and row limits to
   Helix as SQL where it can, so only the rows you keep travel.
4. **Data > Refresh All** runs the queries again: each refresh runs the services' pipelines again unless the service
   is cached.

### Microsoft Query

**Data > Get Data > From Other Sources > From Microsoft Query**, then choose your DSN. Microsoft Query can build
simple queries over one or more services, or run SQL that you type.

### Excel for Mac

Not supported for now. Excel for Mac needs a macOS ODBC driver built for iODBC, and the Apache Arrow release
(27.0.0) publishes only the Windows driver. Use Excel for Windows, or the Helix web console's export.

## 4. What to expect

- **Types.** DECIMAL, DATE, TIMESTAMP, BOOLEAN, text and whole numbers arrive with their types; NULL arrives as an
  empty cell. TIMESTAMP values carry no time zone; columns with a time zone cannot be converted
  to text by this driver (Apache Arrow issue GH-47504).
- **Big imports.** Rows stream in batches; a million rows of ten columns are fine for Excel (about 100,000 rows a
  second through the driver on a small Windows machine, CWDI-505). Excel's own limit is
  1,048,576 rows per sheet; load larger results into the Data Model.
- **Services are views.** Helix lists services with the table type VIEW. Tools that ask only for tables (for
  example .NET's `GetSchema("Tables")`) see none; Excel's Navigator and Microsoft Query show views.
- **Timeouts work, cancel does not.** A query timeout set by the tool (SQL_ATTR_QUERY_TIMEOUT) becomes a gRPC
  deadline and stops the query on the server. The 27.0.0 driver does not implement SQLCancel, so a tool's Cancel
  button cannot stop a running query; Helix's own per-query time limit still applies.
- **No bound parameters.** The 27.0.0 driver does not implement SQLBindParameter. Microsoft Query parameter queries
  (`?`) do not work; Excel's Power Query does not need them. Use the Helix JDBC driver or ADBC for prepared
  statements.
- **Sign-in errors.** A wrong password shows Helix's message *wrong user name or password*. Several wrong attempts
  lock the user out at that address for a while. Note that this driver repeats a rejected API token in its error
  message, so error dialogs and logs may show it: replace a token that was mistyped somewhere others can see.
- **TLS errors.** A certificate the machine does not trust, a host name that is not in the certificate, or a
  plain-text connection to the TLS port all fail at connect.

## 5. Tested

The CWDI-505 checks run on Windows Server 2022 against the Helix Data Services sandbox (`windows/setup-odbc-test.ps1`,
see `windows/README.md`): catalog browsing, types, filters and joins, parameters, a 1-million-row import, query
timeout, cancel, API token sign-in, permissions, a wrong password, and TLS errors. The results are on the CWDI-505
test plan in Confluence.
