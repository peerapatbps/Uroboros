#!/usr/bin/env python3
"""ดึงค่า SCADA มหาสวัสดิ์ (aquadat2 dev API) ของทุก tag ออกเป็น CSV

ใช้ stdlib อย่างเดียว (ไม่ต้อง pip install)

    python aq2_pull_all_tags.py                       # ตั้งแต่ 2026-11-18 ถึงตอนนี้ รายนาที
    python aq2_pull_all_tags.py --from "2026-11-25 00:00" --to "2026-11-26 00:00"
    python aq2_pull_all_tags.py --tags RW_2FT01A_AI01,RW_2FT01B_AI01 --out out_rw

ผลลัพธ์ใน --out (ค่าเริ่ม ./out):
    tags.csv          รายชื่อ tag + ความหมาย สถานี หน่วย ตัวคูณ สถานะ ค่าล่าสุด
    series_long.csv   ts,tag,value  (ทุก tag ต่อกัน รูปแบบยาว)
    series_wide.csv   ts,<tag1>,<tag2>,...  (1 แถว = 1 นาที)
    summary.csv       จำนวนจุด เวลาแรก/สุดท้าย min/max/mean ต่อ tag
"""
import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

API = "http://172.16.198.197/aquadat2/api/"
FMT = "%Y-%m-%d %H:%M"
CHUNK_H = 48          # <=48 ชม. ต่อครั้ง ถึงจะได้ค่ารายนาที (step=min)
DATA_START = "2026-11-18 00:00"


def get_json(path, params=None, retries=3):
    url = API + path + ("?" + urllib.parse.urlencode(params) if params else "")
    for i in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")
            if e.code in (400, 404):
                raise RuntimeError(f"{e.code} {url}: {body}")
            err = f"{e.code} {body}"
        except Exception as e:  # network / timeout
            err = str(e)
        time.sleep(2 * (i + 1))
    raise RuntimeError(f"failed {url}: {err}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", default=DATA_START)
    ap.add_argument("--to", dest="to", default=None, help="ค่าเริ่ม = ตอนนี้")
    ap.add_argument("--tags", default=None, help="คั่นด้วย , (ค่าเริ่ม = ทุก tag)")
    ap.add_argument("--out", default="out")
    ap.add_argument("--delay", type=float, default=0.2, help="วินาทีระหว่าง request")
    a = ap.parse_args()

    os.makedirs(a.out, exist_ok=True)
    t_from = datetime.strptime(a.frm, FMT)
    t_to = datetime.strptime(a.to, FMT) if a.to else datetime.now().replace(second=0, microsecond=0)

    # 1) รายชื่อ tag ทั้งหมด
    latest = get_json("latest.php")
    tags = latest["tags"]
    if a.tags:
        want = set(a.tags.split(","))
        tags = [t for t in tags if t["short"] in want]
    cols = ["short", "label", "station", "unit", "scale", "status", "value", "raw", "q", "last_ts", "silent"]
    with open(os.path.join(a.out, "tags.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for t in tags:
            w.writerow([t.get(c) for c in cols])
    print(f"[latest] {len(tags)} tags · newest={latest.get('newest')}", file=sys.stderr)

    # 2) ค่าย้อนหลังทีละ tag ทีละช่วง 48 ชม.
    wide = {}            # ts -> {tag: value}
    summary = []
    with open(os.path.join(a.out, "series_long.csv"), "w", newline="", encoding="utf-8-sig") as fl:
        wl = csv.writer(fl)
        wl.writerow(["ts", "tag", "value"])
        for i, t in enumerate(tags, 1):
            tag = t["short"]
            n, vmin, vmax, vsum, first, last = 0, None, None, 0.0, None, None
            cur = t_from
            while cur < t_to:
                nxt = min(cur + timedelta(hours=CHUNK_H), t_to)
                s = get_json("series.php", {"tag": tag, "from": cur.strftime(FMT), "to": nxt.strftime(FMT)})
                if s.get("step") != "min":
                    print(f"  WARN {tag} step={s.get('step')}", file=sys.stderr)
                for ts, v in s.get("points", []):
                    if last is not None and ts <= last:   # กันจุดซ้ำที่รอยต่อช่วง
                        continue
                    wl.writerow([ts, tag, v])
                    wide.setdefault(ts, {})[tag] = v
                    if v is not None:
                        n += 1
                        vsum += v
                        vmin = v if vmin is None else min(vmin, v)
                        vmax = v if vmax is None else max(vmax, v)
                    first = first or ts
                    last = ts
                cur = nxt
                time.sleep(a.delay)
            summary.append([tag, t.get("label"), t.get("station"), t.get("unit"), t.get("status"),
                            n, first, last, vmin, vmax, round(vsum / n, 4) if n else None])
            print(f"[{i}/{len(tags)}] {tag}: {n} pts", file=sys.stderr)

    with open(os.path.join(a.out, "series_wide.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        names = [t["short"] for t in tags]
        w.writerow(["ts"] + names)
        for ts in sorted(wide):
            row = wide[ts]
            w.writerow([ts] + [row.get(k, "") for k in names])

    with open(os.path.join(a.out, "summary.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["tag", "label", "station", "unit", "status", "points", "first_ts", "last_ts", "min", "max", "mean"])
        w.writerows(summary)
    print(f"done -> {os.path.abspath(a.out)}", file=sys.stderr)


if __name__ == "__main__":
    main()
