"""Live view of the analytics sink. Run in its own terminal."""
import os
import time
from pathlib import Path

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().with_name(".env"))

clickhouse_password = os.getenv("CLICKHOUSE_PASSWORD")
if not clickhouse_password:
    raise RuntimeError("Set CLICKHOUSE_PASSWORD in .env or the environment")
client = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
    username=os.getenv("CLICKHOUSE_USER", "analytics"),
    password=clickhouse_password,
    database=os.getenv("CLICKHOUSE_DATABASE", "analytics"),
)
while True:
    status = client.query("""SELECT status, count() FROM visits_current
                              WHERE is_deleted = 0 GROUP BY status ORDER BY status""").result_rows
    rev = client.query("""SELECT clinic_id, visits, round(revenue, 2)
                          FROM revenue_per_clinic ORDER BY clinic_id""").result_rows
    lat = client.query("""SELECT
                              round(avg(dateDiff(
                                  'millisecond',
                                  fromUnixTimestamp64Milli(toInt64(source_ts_ms)),
                                  ingested_at
                              ))),
                              round(max(dateDiff(
                                  'millisecond',
                                  fromUnixTimestamp64Milli(toInt64(source_ts_ms)),
                                  ingested_at
                              )))
                          FROM visits_current
                          WHERE ingested_at > now64(3) - INTERVAL 60 SECOND""").result_rows[0]
    print("\033c", end="")
    print("=== LIVE ANALYTICS ===")
    print("Visits by status :", dict(status))
    print("Clinic | visits | revenue")
    for r in rev:
        print(f"  {r[0]}    | {r[1]:>6} | {r[2]}")
    print(f"End-to-end latency last 60s (ms): avg={lat[0]} max={lat[1]}")
    time.sleep(2)
