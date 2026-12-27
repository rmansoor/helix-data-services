// The CWDI-505 ODBC test matrix, run by setup-odbc-test.ps1 through Windows PowerShell's Add-Type.
// C# 5 only (Windows PowerShell 5.1 compiles with the .NET Framework compiler): no string interpolation, no ?. .
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Odbc;
using System.Diagnostics;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

public static class HelixOdbcCheck
{
    const string Driver = "Apache Arrow Flight SQL ODBC Driver";

    static List<string> lines;
    static int passed, failed, known;

    /// A driver limitation the guide documents: reported as KNOWN, not as a failure, when the driver says so.
    static bool IsKnownLimit(Exception e)
    {
        string m = Flatten(e);
        return m.Contains("IM001") || m.Contains("is not implemented");
    }

    static void Check(string name, Func<string> test)
    {
        Stopwatch w = Stopwatch.StartNew();
        try
        {
            string detail = test();
            passed++;
            lines.Add("PASS  " + name + " (" + w.ElapsedMilliseconds + " ms): " + detail);
        }
        catch (Exception e)
        {
            if (IsKnownLimit(e))
            {
                known++;
                lines.Add("KNOWN " + name + " (" + w.ElapsedMilliseconds + " ms): driver limitation: " + Flatten(e));
                return;
            }
            failed++;
            lines.Add("FAIL  " + name + " (" + w.ElapsedMilliseconds + " ms): " + Flatten(e));
        }
    }

    static void Info(string name, Func<string> test)
    {
        Stopwatch w = Stopwatch.StartNew();
        try
        {
            lines.Add("INFO  " + name + " (" + w.ElapsedMilliseconds + " ms): " + test());
        }
        catch (Exception e)
        {
            lines.Add("INFO  " + name + " (" + w.ElapsedMilliseconds + " ms): error: " + Flatten(e));
        }
    }

    static string Flatten(Exception e)
    {
        StringBuilder b = new StringBuilder();
        for (Exception x = e; x != null; x = x.InnerException)
        {
            if (b.Length > 0) b.Append(" <- ");
            b.Append(x.GetType().Name).Append(": ").Append(x.Message.Replace("\r", " ").Replace("\n", " "));
        }
        return b.ToString();
    }

    static void Expect(bool ok, string what)
    {
        if (!ok) throw new Exception("expected " + what);
    }

    static string Direct(int port, string cert, string rest)
    {
        return "Driver={" + Driver + "};host=localhost;port=" + port + ";useEncryption=true;useSystemTrustStore=false;"
            + "trustedCerts=" + cert + ";" + rest;
    }

    static List<object[]> Rows(OdbcConnection c, string sql)
    {
        List<object[]> rows = new List<object[]>();
        using (OdbcCommand cmd = new OdbcCommand(sql, c))
        using (OdbcDataReader r = cmd.ExecuteReader())
        {
            while (r.Read())
            {
                object[] row = new object[r.FieldCount];
                r.GetValues(row);
                rows.Add(row);
            }
        }
        return rows;
    }

    static string Show(object v)
    {
        if (v == null || v is DBNull) return "NULL";
        if (v is DateTime) return ((DateTime)v).ToString("yyyy-MM-dd HH:mm:ss.fffffff");
        return Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// Runs every check and returns the report. Passwords and tokens never appear in it.
    public static string Run(string dsn, int port, string cert, string analystPassword, string viewerPassword,
                             string token, long orders)
    {
        lines = new List<string>();
        passed = 0;
        failed = 0;
        known = 0;
        string analyst = "DSN=" + dsn + ";UID=analyst;PWD=" + analystPassword + ";";

        Check("connect with the DSN, user and password", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                return "driver " + c.Driver + ", server " + c.ServerVersion + ", data source " + c.DataSource
                    + ", database '" + c.Database + "'";
            }
        });

        Check("catalog: services as views (SQLTables, type VIEW)", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                DataTable t = c.GetSchema("Views");
                List<string> names = new List<string>();
                foreach (DataRow r in t.Rows)
                    names.Add(Show(r["TABLE_CAT"]) + "." + Show(r["TABLE_SCHEM"]) + "." + Show(r["TABLE_NAME"])
                        + " (" + (t.Columns.Contains("TABLE_TYPE") ? Show(r["TABLE_TYPE"]) : "?") + ")");
                string all = string.Join(", ", names.ToArray());
                foreach (string s in new string[] { ".orders ", ".customers ", ".type_samples ", ".orders_slow " })
                    Expect(all.Contains(s), s.Trim() + " in " + all);
                return all;
            }
        });

        Info("catalog: SQLTables with type TABLE (what the .NET \"Tables\" collection asks for)", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                return c.GetSchema("Tables").Rows.Count + " rows (services are reported as views)";
            }
        });

        Check("catalog: columns of type_samples (SQLColumns)", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                DataTable t = c.GetSchema("Columns", new string[] { null, null, "type_samples", null });
                List<string> cols = new List<string>();
                foreach (DataRow r in t.Rows)
                    cols.Add(Show(r["COLUMN_NAME"]) + " " + Show(r["TYPE_NAME"]) + "(" + Show(r["COLUMN_SIZE"]) + ","
                        + Show(r["DECIMAL_DIGITS"]) + ") nullable=" + Show(r["NULLABLE"]));
                Expect(cols.Count == 10, "10 columns, got " + cols.Count);
                return string.Join("; ", cols.ToArray());
            }
        });

        Info("catalog: data types (SQLGetTypeInfo)", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                DataTable t = c.GetSchema("DataTypes");
                List<string> names = new List<string>();
                foreach (DataRow r in t.Rows) names.Add(Show(r["TypeName"]));
                return t.Rows.Count + " types: " + string.Join(", ", names.ToArray());
            }
        });

        Check("types: DECIMAL, DATE, TIMESTAMP, BOOLEAN, NULL, text", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                StringBuilder d = new StringBuilder();
                List<object[]> rows = new List<object[]>();
                using (OdbcCommand cmd = new OdbcCommand("SELECT * FROM type_samples ORDER BY id", c))
                using (OdbcDataReader r = cmd.ExecuteReader())
                {
                    for (int i = 0; i < r.FieldCount; i++)
                        d.Append(r.GetName(i)).Append('=').Append(r.GetDataTypeName(i)).Append('/')
                            .Append(r.GetFieldType(i).Name).Append(' ');
                    while (r.Read())
                    {
                        object[] row = new object[r.FieldCount];
                        r.GetValues(row);
                        rows.Add(row);
                    }
                }
                Expect(rows.Count == 4, "4 rows, got " + rows.Count);
                object[] first = rows[0];
                Expect(Convert.ToDecimal(first[5]) == 1234.5678m, "money 1234.5678, got " + Show(first[5]));
                Expect(Convert.ToDateTime(first[6]).Date == new DateTime(2026, 12, 27), "day 2026-12-27, got "
                    + Show(first[6]));
                Expect(Convert.ToDateTime(first[7]) == new DateTime(2026, 12, 27, 13, 45, 30, 125), "moment "
                    + "2026-12-27 13:45:30.125, got " + Show(first[7]));
                Expect(Convert.ToBoolean(first[9]), "flag true, got " + Show(first[9]));
                Expect(Show(rows[1][1]) == "Z\u00fcrich \u2013 \u6771\u4eac \u2013 \u0395\u03bb\u03bb\u03ac\u03b4\u03b1",
                    "the non-ASCII label, got " + Show(rows[1][1]));
                for (int i = 1; i < rows[3].Length; i++)
                    Expect(rows[3][i] is DBNull, "NULL in column " + i + " of row 4, got " + Show(rows[3][i]));
                List<string> extremes = new List<string>();
                foreach (object v in rows[2]) extremes.Add(Show(v));
                d.Append("| largest row: ").Append(string.Join(", ", extremes.ToArray()));
                List<string> second = new List<string>();
                foreach (object v in rows[1]) second.Add(Show(v));
                d.Append(" | row 2: ").Append(string.Join(", ", second.ToArray()));
                return d.ToString();
            }
        });

        Check("query: filter, join, GROUP BY, ORDER BY", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                List<object[]> rows = Rows(c, "SELECT c.segment, o.region, COUNT(*) AS n, SUM(o.amount) AS total "
                    + "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
                    + "WHERE o.shipped AND o.order_date >= DATE '2024-01-01' "
                    + "GROUP BY c.segment, o.region ORDER BY c.segment, o.region");
                Expect(rows.Count >= 15, "about 18 groups (3 segments x 5 regions and NULL), got " + rows.Count);
                return rows.Count + " groups; first: " + Show(rows[0][0]) + "/" + Show(rows[0][1]) + " n="
                    + Show(rows[0][2]) + " total=" + Show(rows[0][3]);
            }
        });

        Check("parameters (SQLBindParameter: DATE and INTEGER)", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                object literal = Rows(c, "SELECT COUNT(*) FROM orders WHERE order_date >= DATE '2024-06-01' "
                    + "AND quantity > 15")[0][0];
                using (OdbcCommand cmd = new OdbcCommand("SELECT COUNT(*) FROM orders WHERE order_date >= ? "
                    + "AND quantity > ?", c))
                {
                    cmd.Parameters.Add("d", OdbcType.Date).Value = new DateTime(2024, 6, 1);
                    cmd.Parameters.Add("q", OdbcType.Int).Value = 15;
                    object bound = cmd.ExecuteScalar();
                    Expect(Convert.ToInt64(bound) == Convert.ToInt64(literal), "the same count as with literals ("
                        + Show(literal) + "), got " + Show(bound));
                    return "count " + Show(bound);
                }
            }
        });

        Check("import: SELECT * FROM orders, every row", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                Stopwatch w = Stopwatch.StartNew();
                long n = 0;
                using (OdbcCommand cmd = new OdbcCommand("SELECT * FROM orders", c))
                using (OdbcDataReader r = cmd.ExecuteReader())
                {
                    object[] row = new object[r.FieldCount];
                    while (r.Read())
                    {
                        r.GetValues(row);
                        n++;
                    }
                }
                double s = w.Elapsed.TotalSeconds;
                Expect(n == orders, orders + " rows, got " + n);
                return n.ToString("N0") + " rows x 10 columns in " + s.ToString("0.0") + " s = "
                    + (n / s).ToString("N0") + " rows/s";
            }
        });

        Check("query timeout (SQL_ATTR_QUERY_TIMEOUT 2 s) on orders_slow", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                Stopwatch w = Stopwatch.StartNew();
                using (OdbcCommand cmd = new OdbcCommand("SELECT region, SUM(amount) FROM orders_slow GROUP BY region", c))
                {
                    cmd.CommandTimeout = 2;
                    try
                    {
                        using (OdbcDataReader r = cmd.ExecuteReader()) { while (r.Read()) { } }
                    }
                    catch (Exception e)
                    {
                        Expect(w.ElapsedMilliseconds < 6000, "the timeout within 6 s, took " + w.ElapsedMilliseconds
                            + " ms: " + Flatten(e));
                        return "stopped after " + w.ElapsedMilliseconds + " ms: " + Flatten(e);
                    }
                    throw new Exception("the query ran to its end (" + w.ElapsedMilliseconds + " ms): the driver did "
                        + "not apply the timeout");
                }
            }
        });

        Check("cancel (SQLCancel from another thread) on orders_slow", delegate
        {
            using (OdbcConnection c = new OdbcConnection(analyst))
            {
                c.Open();
                OdbcCommand cmd = new OdbcCommand("SELECT region, SUM(amount) FROM orders_slow GROUP BY region", c);
                Stopwatch w = Stopwatch.StartNew();
                Task<string> run = Task.Run<string>(new Func<string>(delegate
                {
                    try
                    {
                        using (OdbcDataReader r = cmd.ExecuteReader()) { while (r.Read()) { } }
                        return "ended normally";
                    }
                    catch (Exception e)
                    {
                        return "stopped: " + Flatten(e);
                    }
                }));
                Thread.Sleep(1500);
                try
                {
                    cmd.Cancel();
                }
                catch (Exception e)
                {
                    // Driver 27.0.0: SQLCancel returns an error ("SQLCancel is not implemented", sometimes with no text).
                    run.Wait(20000);
                    string m = Flatten(e);
                    if (m.Contains("not implemented") || m.Trim().EndsWith("OdbcException:"))
                        throw new Exception("SQLCancel is not implemented by the driver (" + m + "); the query then: "
                            + (run.IsCompleted ? run.Result : "still running") + " after " + w.ElapsedMilliseconds
                            + " ms");
                    throw;
                }
                Expect(run.Wait(8000), "the query to stop within 8 s of cancel");
                long ms = w.ElapsedMilliseconds;
                Expect(run.Result.StartsWith("stopped") && ms < 6000, "a stop within 6 s, got " + run.Result
                    + " after " + ms + " ms");
                return "after " + ms + " ms: " + run.Result;
            }
        });

        Check("sign in with an API token (and the driver's own chunkBufferCapacity, which it sends to the server)", delegate
        {
            using (OdbcConnection c = new OdbcConnection(Direct(port, cert, "token=" + token + ";chunkBufferCapacity=8;")))
            {
                c.Open();
                return "customers: " + Show(Rows(c, "SELECT COUNT(*) FROM customers")[0][0]) + " rows";
            }
        });

        Check("permissions: viewer sees only customers", delegate
        {
            using (OdbcConnection c = new OdbcConnection("DSN=" + dsn + ";UID=viewer;PWD=" + viewerPassword + ";"))
            {
                c.Open();
                DataTable t = c.GetSchema("Views");
                List<string> names = new List<string>();
                foreach (DataRow r in t.Rows) names.Add(Show(r["TABLE_NAME"]));
                Expect(names.Count == 1 && names[0] == "customers", "only customers, got "
                    + string.Join(", ", names.ToArray()));
                try
                {
                    Rows(c, "SELECT COUNT(*) FROM orders");
                }
                catch (Exception e)
                {
                    return "tables: customers; orders refused: " + Flatten(e);
                }
                throw new Exception("viewer could read orders");
            }
        });

        Check("wrong password refused", delegate
        {
            try
            {
                using (OdbcConnection c = new OdbcConnection("DSN=" + dsn + ";UID=analyst;PWD=not-the-password;"))
                {
                    c.Open();
                    Rows(c, "SELECT 1");
                }
            }
            catch (Exception e)
            {
                string m = Flatten(e);
                Expect(m.Contains("wrong user name or password"), "Helix's message, got " + m);
                return m;
            }
            throw new Exception("a wrong password was accepted");
        });

        Check("TLS: the test certificate is refused when not trusted (system trust store)", delegate
        {
            try
            {
                using (OdbcConnection c = new OdbcConnection("Driver={" + Driver + "};host=localhost;port=" + port
                    + ";useEncryption=true;useSystemTrustStore=true;UID=analyst;PWD=" + analystPassword + ";"))
                {
                    c.Open();
                    Rows(c, "SELECT 1");
                }
            }
            catch (Exception e)
            {
                return Flatten(e);
            }
            throw new Exception("an untrusted certificate was accepted");
        });

        Check("TLS: a plain-text connection to the TLS port fails", delegate
        {
            try
            {
                using (OdbcConnection c = new OdbcConnection("Driver={" + Driver + "};host=localhost;port=" + port
                    + ";useEncryption=false;UID=analyst;PWD=" + analystPassword + ";"))
                {
                    c.Open();
                    Rows(c, "SELECT 1");
                }
            }
            catch (Exception e)
            {
                return Flatten(e);
            }
            throw new Exception("a plain-text connection worked");
        });

        lines.Insert(0, "Helix Data Services ODBC check (CWDI-505): " + passed + " passed, " + failed + " failed, " + known
            + " known driver limitations, "
            + DateTime.Now.ToString("yyyy-MM-dd HH:mm") + ", " + Environment.OSVersion);
        string report = string.Join(Environment.NewLine, lines.ToArray());
        report = report.Replace(analystPassword, "<analyst password>").Replace(viewerPassword, "<viewer password>")
            .Replace(token, "<token>");
        return report;
    }
}
