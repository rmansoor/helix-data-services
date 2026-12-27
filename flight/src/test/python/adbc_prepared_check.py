"""CWDI-494 client check with the ADBC Flight SQL driver (run by AdbcPythonTest, opt-in).

Connects over TLS with a user and password, lists the catalog, then runs one prepared statement with a DATE and a
text parameter holding a quote 1,000 times. Prints one RESULT line per date and a final OK line.

Usage: python adbc_prepared_check.py <port> <root-cert.pem>   (env HDS_TEST_USER, HDS_TEST_PASSWORD)
"""
import datetime
import os
import sys
import time

import adbc_driver_flightsql.dbapi as flightsql
from adbc_driver_flightsql import DatabaseOptions

port, cert = int(sys.argv[1]), sys.argv[2]
with open(cert, encoding="ascii") as f:
    root_pem = f.read()

conn = flightsql.connect(
    f"grpc+tls://127.0.0.1:{port}",
    db_kwargs={
        "username": os.environ["HDS_TEST_USER"],
        "password": os.environ["HDS_TEST_PASSWORD"],
        DatabaseOptions.TLS_ROOT_CERTS.value: root_pem,
    },
)
try:
    tables = []
    for cat in conn.adbc_get_objects(depth="tables").read_all().to_pylist():
        for sch in cat["catalog_db_schemas"]:
            for tab in sch["db_schema_tables"]:
                tables.append(f"{cat['catalog_name']}.{sch['db_schema_name']}.{tab['table_name']}")
    print("TABLES " + ",".join(sorted(tables)))

    sql = "SELECT COUNT(*) AS n, SUM(quantity) AS q FROM orders WHERE order_date >= ? AND region <> ?"
    dates = [datetime.date(2020, 1, 1) + datetime.timedelta(days=90 * i) for i in range(10)]
    last = {}
    started = time.perf_counter()
    with conn.cursor() as cur:
        for i in range(1000):
            d = dates[i % len(dates)]
            cur.execute(sql, (d, "North' OR '1'='1"))
            last[d] = cur.fetchone()
    ms = (time.perf_counter() - started) * 1000
    for d in dates:
        n, q = last[d]
        print(f"RESULT {d.isoformat()} {n} {q}")
    print(f"OK executions=1000 ms={ms:.0f}")
finally:
    conn.close()
