"""Compare source (OLTP) and sink (analytics). Prints PASS/FAIL."""
import os
import psycopg2

host = os.getenv("PGHOST", "localhost")
def q(db, sql):
    c = psycopg2.connect(host=host, dbname=db, user="postgres", password="postgres")
    cur = c.cursor(); cur.execute(sql); r = cur.fetchone(); c.close(); return r

checks = {
    "visit count":   ("SELECT COUNT(*) FROM visits",
                      "SELECT COUNT(*) FROM visits_current WHERE NOT is_deleted"),
    "payment count": ("SELECT COUNT(*) FROM payments",
                      "SELECT COUNT(*) FROM payments_current WHERE NOT is_deleted"),
    "payment sum":   ("SELECT COALESCE(ROUND(SUM(amount),2),0) FROM payments",
                      "SELECT COALESCE(ROUND(SUM(amount)::numeric,2),0) FROM payments_current WHERE NOT is_deleted"),
    "completed visits": ("SELECT COUNT(*) FROM visits WHERE status='completed'",
                         "SELECT COUNT(*) FROM visits_current WHERE status='completed' AND NOT is_deleted"),
}
ok = True
for name, (src, sink) in checks.items():
    a, b = q("clinic", src)[0], q("analytics", sink)[0]
    match = float(a) == float(b)
    ok &= match
    print(f"{'PASS' if match else 'FAIL'}  {name}: source={a} sink={b}")
print("\nRECONCILIATION", "PASSED" if ok else "FAILED (stop simulator, wait a few seconds, rerun)")
