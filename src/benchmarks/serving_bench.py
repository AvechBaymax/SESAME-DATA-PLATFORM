"""Benchmark the serving database the way the web app uses it.

  python -m benchmarks.serving_bench                       # from the host: localhost:5433, login web_app
  python -m benchmarks.serving_bench --host postgres --port 5432   # from a container of the stack
  python -m benchmarks.serving_bench --checksum --save before.json # then re-run the export and
  python -m benchmarks.serving_bench --checksum --compare before.json

Default run: rows per table, the time of the dashboard's typical queries
(--runs times each after 3 warm-up runs; p50/p95/max in ms) and a check that
the web_app login cannot write into schema serving.
--checksum: a fingerprint of every batch table (rows and an md5 of their content
without updated_at, numbers rounded to 6 decimals), to show that re-running
gold_to_serving gives the same data.
"""
import argparse
import json
import os
import sys
import time

import psycopg2

from benchmarks.evaluation import summarize
from lakehouse import serving

# (name, SQL, parameter taken from the data: None, "season", "farm", "device", "province")
QUERIES = [
    ("map: status of every plot", "SELECT * FROM serving.farm_status", None),
    ("season chart: daily water balance", "SELECT * FROM serving.season_daily WHERE season_id = %s ORDER BY date",
     "season"),
    ("alert list: latest 50", "SELECT * FROM serving.alerts ORDER BY start_date DESC LIMIT 50", None),
    ("weather: last 30 days of a farm",
     "SELECT * FROM serving.weather_daily WHERE farm_id = %s ORDER BY date DESC LIMIT 30", "farm"),
    ("sensor chart: last 24 h of a device",
     "SELECT * FROM serving.sensor_recent WHERE device_id = %s "
     "AND ts > (SELECT max(ts) FROM serving.sensor_recent) - interval '1 day' ORDER BY ts", "device"),
    ("device health view", "SELECT * FROM serving.device_health", None),
    ("region chart", "SELECT * FROM serving.region_daily WHERE province = %s ORDER BY date", "province"),
]
SAMPLES = {
    "season": "SELECT season_id FROM serving.season_daily GROUP BY 1 ORDER BY count(*) DESC LIMIT 1",
    "farm": "SELECT farm_id FROM serving.weather_daily GROUP BY 1 ORDER BY count(*) DESC LIMIT 1",
    "device": "SELECT device_id FROM serving.sensor_recent GROUP BY 1 ORDER BY count(*) DESC LIMIT 1",
    "province": "SELECT province FROM serving.region_daily GROUP BY 1 ORDER BY count(*) DESC LIMIT 1",
}


def connect(args):
    return psycopg2.connect(host=args.host, port=args.port, dbname=args.db, user=args.user,
                            password=args.password)


def table_counts(cur):
    out = {}
    for name in serving.TABLES:
        cur.execute(f"SELECT count(*) FROM {serving.SCHEMA}.{name}")
        out[name] = cur.fetchone()[0]
    return out


def time_queries(cur, runs):
    params = {}
    for key, sql in SAMPLES.items():
        cur.execute(sql)
        row = cur.fetchone()
        params[key] = row[0] if row else None
    results = []
    for name, sql, needs in QUERIES:
        args = () if needs is None else (params[needs],)
        if needs and params[needs] is None:
            results.append({"query": name, "skipped": f"no {needs} in the table"})
            continue
        times, rows = [], 0
        for i in range(runs + 3):
            started = time.perf_counter()
            cur.execute(sql, args)
            rows = len(cur.fetchall())
            if i >= 3:
                times.append((time.perf_counter() - started) * 1000)
        results.append({"query": name, "rows": rows, "ms": summarize(times, 2)})
    return results


def web_app_is_read_only(conn):
    cur = conn.cursor()
    try:
        cur.execute("INSERT INTO serving.alerts (alert_id) VALUES ('benchmark-probe')")
        conn.rollback()
        return False
    except psycopg2.errors.InsufficientPrivilege:
        conn.rollback()
        return True


def checksums(cur, include_stream=False):
    out = {}
    for t in serving.TABLES.values():
        if t.name == "sensor_recent" and not include_stream:
            continue
        # doubles rounded: averages summed in another order differ in the 15th digit
        cols = ", ".join(f"round({c}::numeric, 6)" if kind == serving.DBL else c
                         for c, kind in t.columns if c != serving.UPDATED[0])
        cur.execute(f"SELECT count(*), md5(coalesce(string_agg(r, '|' ORDER BY r), '')) "
                    f"FROM (SELECT ROW({cols})::text AS r FROM {t.qualified}) x")
        rows, digest = cur.fetchone()
        out[t.name] = {"rows": rows, "md5": digest}
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="Benchmark the serving database (read-only)")
    ap.add_argument("--host", default=os.getenv("SERVING_HOST", "localhost"))
    ap.add_argument("--port", type=int, default=int(os.getenv("SERVING_PORT", "5433")))
    ap.add_argument("--db", default=os.getenv("SERVING_DB", "sesame"))
    ap.add_argument("--user", default=serving.WEB_ROLE)
    ap.add_argument("--password", default=os.getenv("WEB_DB_PASSWORD", "web_app_dev"))
    ap.add_argument("--runs", type=int, default=30)
    ap.add_argument("--checksum", action="store_true", help="fingerprint the batch tables instead")
    ap.add_argument("--save", help="--checksum: write the fingerprint to this JSON file")
    ap.add_argument("--compare", help="--checksum: compare with a fingerprint saved before")
    args = ap.parse_args(argv)

    conn = connect(args)
    try:
        cur = conn.cursor()
        if args.checksum:
            sums = checksums(cur)
            for name, s in sums.items():
                print(f"{name:20s} {s['rows']:>8} rows  {s['md5']}")
            if args.save:
                with open(args.save, "w") as fh:
                    json.dump(sums, fh, indent=1)
                print(f"saved to {args.save}")
            if args.compare:
                with open(args.compare) as fh:
                    before = json.load(fh)
                changed = [n for n in sums if before.get(n) != sums[n]]
                print("=> identical to the saved run" if not changed else f"=> different: {', '.join(changed)}")
                return 1 if changed else 0
            return 0
        counts = table_counts(cur)
        print("Rows per serving table:")
        for name, n in counts.items():
            print(f"  {name:20s} {n:>8}")
        results = time_queries(cur, args.runs)
        print(f"\nDashboard queries ({args.runs} runs each, ms):")
        print(f"  {'query':40s} {'rows':>6} {'p50':>8} {'p95':>8} {'max':>8}")
        for r in results:
            if "skipped" in r:
                print(f"  {r['query']:40s} skipped: {r['skipped']}")
            else:
                m = r["ms"]
                print(f"  {r['query']:40s} {r['rows']:>6} {m['p50']:>8} {m['p95']:>8} {m['max']:>8}")
        read_only = web_app_is_read_only(conn)
        print(f"\nweb_app cannot write into schema serving: {'yes' if read_only else 'NO'}")
        print("\nEVAL_JSON " + json.dumps({"rows": counts, "queries": results, "web_app_read_only": read_only}))
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
