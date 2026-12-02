"""Compare source (OLTP) and sink (analytics). Prints PASS/FAIL."""
import os
from pathlib import Path

import clickhouse_connect
import psycopg2
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().with_name(".env"))

source_host = os.getenv("PGHOST", "localhost")
def source_query(sql):
    connection = psycopg2.connect(
        host=source_host, dbname="clinic", user="postgres", password="postgres"
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchone()
    finally:
        connection.close()

clickhouse_password = os.getenv("CLICKHOUSE_PASSWORD")
if not clickhouse_password:
    raise RuntimeError("Set CLICKHOUSE_PASSWORD in .env or the environment")
sink = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
    username=os.getenv("CLICKHOUSE_USER", "analytics"),
    password=clickhouse_password,
    database=os.getenv("CLICKHOUSE_DATABASE", "analytics"),
)


def sink_query(sql):
    return sink.query(sql).result_rows[0]

checks = {
    "visit count":   ("SELECT COUNT(*) FROM visits",
                      "SELECT count() FROM visits_current WHERE is_deleted = 0"),
    "payment count": ("SELECT COUNT(*) FROM payments",
                      "SELECT count() FROM payments_current WHERE is_deleted = 0"),
    "payment sum":   ("SELECT COALESCE(ROUND(SUM(amount),2),0) FROM payments",
                      "SELECT ifNull(round(sum(amount), 2), 0) FROM payments_current WHERE is_deleted = 0"),
    "completed visits": ("SELECT COUNT(*) FROM visits WHERE status='completed'",
                         "SELECT count() FROM visits_current WHERE status='completed' AND is_deleted = 0"),
}
ok = True
for name, (src, sink) in checks.items():
    a, b = source_query(src)[0], sink_query(sink)[0]
    match = float(a) == float(b)
    ok &= match
    print(f"{'PASS' if match else 'FAIL'}  {name}: source={a} sink={b}")
print("\nRECONCILIATION", "PASSED" if ok else "FAILED (stop simulator, wait a few seconds, rerun)")
sink.close()
