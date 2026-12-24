#!/usr/bin/env python3
"""One-off repair for `pebble_daily` rows written before 1.4.0.

Those were filed a day early: the watch sends local midnight, which was snapped
to the UTC day. The `health` mirror always had the right day, so it is used to
prove, row by row, that a shift is needed before anything is changed.

  repair-daily-dates.py http://influx:8086                 # dry run
  repair-daily-dates.py http://influx:8086 --apply         # backup, then repair

--drop-distance 2026-12-23 also removes that day's (wrong) distance from both
databases. Stop pebble-ingest first, and start 1.4.0 or newer afterwards.
Assumes a timezone east of Greenwich, and no Influx authentication.
"""
import argparse, datetime as dt, json, sys, time, urllib.parse, urllib.request, zoneinfo

p = argparse.ArgumentParser()
p.add_argument("url")
p.add_argument("--tz", default="Europe/Amsterdam")
p.add_argument("--drop-distance", action="append", default=[], metavar="YYYY-MM-DD")
p.add_argument("--apply", action="store_true")
a = p.parse_args()
TZ, DAY = zoneinfo.ZoneInfo(a.tz), 86400
INTS = "steps sleep_s sleep_restful_s active_s distance_m active_kcal resting_kcal hr_resting".split()


def call(path, params, body=None):
    url = f"{a.url.rstrip('/')}/{path}?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=20) as r:
        return r.read()


def query(db, q, change=False):
    v = json.loads(call("query", {"db": db, "q": q, "epoch": "s"}, b"" if change else None))
    res = v["results"][0]
    if "error" in res:
        sys.exit(f"influx: {res['error']}")
    s = res.get("series")
    return [dict(zip(s[0]["columns"], r)) for r in s[0]["values"]] if s else []


def line(m, row, t, fmt):
    f = ",".join(f"{k}={fmt(v)}" for k, v in row.items() if v is not None and k not in ("time", "device"))
    return f"{m},device={row['device']} {f} {t}"


utc_date = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).date()
stamp = lambda d: int(dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc).timestamp())

daily = query("pebble", "SELECT * FROM pebble_daily")
health = query("health", "SELECT * FROM activities WHERE device =~ /.+/")
by_day = {(r["device"], dt.datetime.fromtimestamp(r["time"], TZ).date()): r for r in health}
if not daily:
    sys.exit("no pebble_daily rows")

early = right = 0
unproven, extra = [], [k for r in daily for k in r if k not in INTS + ["time", "device"]]
for r in daily:
    d, n = utc_date(r["time"]), r["steps"]
    same = lambda day: (h := by_day.get((r["device"], day))) and n is not None and h["steps"] == n
    if same(d + dt.timedelta(days=1)):
        early += 1
    elif same(d):
        right += 1
    else:
        unproven.append(str(d))
print(f"{len(daily)} rows, {utc_date(daily[0]['time'])} to {utc_date(daily[-1]['time'])}: "
      f"{early} proven a day early, {right} already right, {len(unproven)} without a match {unproven}")

moved = [dict(r, time=r["time"] + DAY) for r in daily]
fixed_health = []
for s in a.drop_distance:
    d = dt.date.fromisoformat(s)
    for r in moved:
        if r["time"] == stamp(d):
            print(f"{d}: dropping pebble_daily distance_m={r['distance_m']}")
            r["distance_m"] = None
    for (dev, day), h in by_day.items():
        if day == d:
            print(f"{d}: dropping health distance_total={h['distance_total']}")
            fixed_health.append(dict(h, distance_total=None))

if right or extra or not early:
    sys.exit("nothing changed: rows are already right, or have fields this script doesn't know")
if not a.apply:
    sys.exit("dry run: nothing changed")

name = f"pebble-daily-backup-{int(time.time())}.json"
with open(name, "w") as f:
    json.dump({"pebble_daily": daily, "health_activities": health}, f)
print(f"backup: {name}")

query("pebble", "DELETE FROM pebble_daily", True)
body = "\n".join(line("pebble_daily", r, r["time"], lambda v: f"{int(v)}i") for r in moved)
call("write", {"db": "pebble", "precision": "s"}, body.encode())
for h in fixed_health:
    query("health", f"DELETE FROM activities WHERE device = '{h['device']}' AND time = {h['time']}s", True)
    call("write", {"db": "health", "precision": "s"},
         line("activities", h, h["time"], lambda v: repr(float(v))).encode())

now = query("pebble", "SELECT * FROM pebble_daily")
ok = len(now) == len(moved) and all(
    {k: v for k, v in n.items() if v is not None} == {k: v for k, v in m.items() if v is not None}
    for n, m in zip(now, sorted(moved, key=lambda r: r["time"])))
print("verified: every row moved one day" if ok else f"MISMATCH: restore from {name}")
sys.exit(0 if ok else 1)
