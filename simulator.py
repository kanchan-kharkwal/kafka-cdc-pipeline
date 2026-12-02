"""Generates live OLTP traffic: new visits, status changes, payments, cancellations."""
import os, random, sys, time
import psycopg2
from faker import Faker

RATE = float(sys.argv[1]) if len(sys.argv) > 1 else 5  # actions per second
fake = Faker()
conn = psycopg2.connect(host=os.getenv("PGHOST", "localhost"), dbname="clinic",
                        user="postgres", password="postgres")
conn.autocommit = True
cur = conn.cursor()
NEXT = {"waiting": "in_progress", "in_progress": "completed"}

def new_visit():
    cur.execute("INSERT INTO visits (clinic_id, patient_name) VALUES (%s, %s)",
                (random.randint(1, 5), fake.name()))

def advance_visit():
    cur.execute("""UPDATE visits SET status = CASE status
                        WHEN 'waiting' THEN 'in_progress' ELSE 'completed' END,
                        updated_at = now()
                   WHERE visit_id = (SELECT visit_id FROM visits
                                     WHERE status IN ('waiting','in_progress')
                                     ORDER BY random() LIMIT 1)
                   RETURNING visit_id, status""")
    row = cur.fetchone()
    if row and row[1] == "completed":
        cur.execute("INSERT INTO payments (visit_id, amount) VALUES (%s, %s)",
                    (row[0], round(random.uniform(40, 400), 2)))

def cancel_visit():
    cur.execute("""DELETE FROM visits WHERE visit_id =
                   (SELECT visit_id FROM visits WHERE status = 'waiting'
                    ORDER BY random() LIMIT 1)""")

print(f"Simulating ~{RATE} actions/sec. Ctrl+C to stop.")
n = 0
while True:
    action = random.choices([new_visit, advance_visit, cancel_visit], [55, 40, 5])[0]
    action()
    n += 1
    if n % 50 == 0:
        print(f"{n} actions executed")
    time.sleep(1 / RATE)
