# JDBC: `jdbc:helix:`

Java tools connect to Helix Data Services with the **Helix JDBC driver**. Examples are DBeaver, Helix Report
Designer, Squirrel and your own code.

The driver is one jar, `helix-jdbc-<version>.jar`. It has no engine inside: the server plans and runs the SQL, and the
driver speaks Arrow Flight SQL to it. Its libraries (Apache Arrow, gRPC, Netty, Protobuf, Jackson) are shaded under
`com.crosswalkdata.helix.jdbc.shaded`, so they don't clash with the tool's own.

- Driver class: `com.crosswalkdata.helix.jdbc.HelixDriver`. It registers itself, so most tools find it on their own.
- Java 21 or later. The JVM needs `--add-opens=java.base/java.nio=ALL-UNNAMED`, because Apache Arrow reads off-heap
  memory. DBeaver (26.x) already starts with it; for other tools, add it to the tool's JVM options.

## URL

```
jdbc:helix://server[:port][?option=value&option=value...]
```

The default port is 32010. Options can be given in the URL or as connection properties; a property wins over the
same option in the URL. **An unknown option is refused**, so a typo shows at once instead of being ignored.

| Option | Meaning |
|---|---|
| `user`, `password` | Sign in with a Helix user name and password |
| `token` | Sign in with a Helix API token instead |
| `project` | The project that unqualified service names refer to (default: the server's default project) |
| `tls` | `true` (default). `false` works only against a server on loopback without TLS (tests) |
| `trustStore`, `trustStorePassword` | A PKCS12 or JKS trust store with the server's certificate authority (default: the JVM's) |
| `tlsRootCerts` | A PEM file with the server's certificate authority, instead of a trust store |
| `maxRows` | The most rows any query returns, unless a statement asks for fewer |
| `queryTimeout` | Seconds a query may take, unless a statement sets its own |

Example: `jdbc:helix://helix.example.com?project=sales`, with user and password in the tool's fields.

## What works

- **Queries.** `SELECT` with joins, grouping, subqueries, `CAST`/`CASE`, `LIMIT`/`OFFSET`. Helix is read-only:
  `INSERT`, `UPDATE`, DDL and transactions are refused, and the metadata says so.
- **Prepared statements.** Parameters are typed by the server when the statement is prepared:
  - `getParameterMetaData()` gives the types before anything runs;
  - `setDate`, `setTimestamp`, `setBigDecimal`, `setString` and so on are checked against those types.
- **Timeouts and cancel.**
  - `Statement.setQueryTimeout` becomes the server's deadline, and the query stops on the server too.
  - `Statement.cancel()` from another thread stops it on the server.
  - Closing a result set early stops the pipeline scan.
- **`setMaxRows`** goes to the server, which pushes the limit into the pipeline when it can.
- **Metadata.**
  - Catalog `helix`, one schema per project, one view per service. Only what the caller may see is listed.
  - Columns report their SQL types, sizes, digits and nullability as published.
  - `getTypeInfo` and the capability flags answer what Helix really does. For example, NULL sorts high: last in
    ascending order, first in descending order.
- **Sign-out.** `Connection.close()` ends the server session.

## Errors

Server errors arrive as `SQLException` with the Helix code at the start of the message:

| Code | SQLState | Meaning |
|---|---|---|
| `HDS-SIGNIN` | 28000 | Wrong user name, password or token |
| `HDS-SQL-PARSE`, `HDS-SQL-VALIDATE` | 42000 | The SQL is wrong, or names a service you may not see |
| `HDS-TIMEOUT` | HYT00 | The query timeout passed |
| `HDS-CANCELLED` | HY008 | The query was cancelled |
| `HDS-BUSY` | 08004 | The server is at its query limit; try again |
| `HDS-PERMISSION` | 42501 | Not allowed |

## DBeaver

1. Go to **Database > Driver Manager > New**.
2. Fill in the driver:
   - **Driver name:** Helix Data Services.
   - **Class name:** `com.crosswalkdata.helix.jdbc.HelixDriver`.
   - **URL template:** `jdbc:helix://{host}[:{port}]`.
   - **Default port:** 32010.
   - **Libraries:** add `helix-jdbc-<version>.jar`.
3. **New connection > Helix Data Services**: enter the host, user and password. To choose a project, open **Driver
   properties** and set `project`.
4. Nothing to add to `dbeaver.ini`: DBeaver 26.x already starts with `--add-opens=java.base/java.nio=ALL-UNNAMED`
   (checked with DBeaver Community 26.3.1). Older versions need it added after `-vmargs`.

The driver is also offered for download on the Helix server: account menu > **Connect with SQL tools**
(`/pentaho/plugin/helix-data-services/api/v1/connect`), for users with the "Query data services" permission.

## Pipelines

The Helix Data Services plugin adds the **Helix Data Services** connection type, so a Table input step reads a
service with SQL. Host and port are the server's endpoint; the database name is the project (empty for `main`). The
driver ships inside the plugin's Kettle folder, so nothing is copied into the server's or the designer's libraries.

## Releases

Releases follow the semantic-versioning flow in [RELEASING.md](../RELEASING.md), and need the owner's yes.
