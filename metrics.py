"""Live view of the analytics sink. Run in its own terminal."""
import os, time
import psycopg2

conn = psycopg2.connect(host=os.getenv("PGHOST", "localhost"), dbname="analytics",
                        user="postgres", password="postgres")
conn.autocommit = True
cur = conn.cursor()
while True:
    cur.execute("""SELECT status, COUNT(*) FROM visits_current
                   WHERE NOT is_deleted GROUP BY status ORDER BY status""")
    status = cur.fetchall()
    cur.execute("SELECT clinic_id, visits, ROUND(revenue::numeric,2) FROM revenue_per_clinic ORDER BY clinic_id")
    rev = cur.fetchall()
    cur.execute("""SELECT ROUND(AVG(EXTRACT(EPOCH FROM ingested_at)*1000 - source_ts_ms)),
                          ROUND(MAX(EXTRACT(EPOCH FROM ingested_at)*1000 - source_ts_ms))
                   FROM visits_current
                   WHERE ingested_at > now() - interval '60 seconds'""")
    lat = cur.fetchone()
    print("\033c", end="")
    print("=== LIVE ANALYTICS ===")
    print("Visits by status :", dict(status))
    print("Clinic | visits | revenue")
    for r in rev:
        print(f"  {r[0]}    | {r[1]:>6} | {r[2]}")
    print(f"End-to-end latency last 60s (ms): avg={lat[0]} max={lat[1]}")
    time.sleep(2)
