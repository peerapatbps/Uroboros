#!/usr/bin/env python3
"""สร้าง fixture สำหรับ C# Fifo2Detector parity test จากผล replay (fifo2, ค่าเริ่ม k=3 w=29 fp=2)

    python aq2_replay.py --variant fifo2 --no-plots     # ถ้ายังไม่มี out/replay_out/<tag>_fifo2.csv
    python make_fifo2_fixture.py

เขียนลง Uroboros.Tests/Fixtures/fifo2/
    meta.json        ต่อ tag: 30 ค่า seed (ก่อนจุดเริ่ม replay), delta, sigma_floor, จำนวน onset ทั้งไฟล์
    <tag>.csv        600 แถวต่อ tag รอบช่วงที่มี onset มากสุด
                     แถวที่ 0..28 ใช้ seed H, แถว 28 ต้องไม่ outlier (consec=0, active=False) จะได้เริ่ม state ตรง
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import aq2_replay as rp  # noqa: E402

OUT = os.path.normpath(os.path.join(HERE, "..", "..", "..", "..", "Uroboros.Tests", "Fixtures", "fifo2"))
REPLAY = os.path.join(HERE, "out", "replay_out")
ROWS = 600
WINDOW = 29
K = 3.0
COLS = ["ts", "value", "center", "sigma", "eff_sigma", "z", "outlier", "alarm"]


def main():
    os.makedirs(OUT, exist_ok=True)
    df_all = rp.load_long(rp.DEFAULT_TAGS)
    meta = {"k": K, "window": WINDOW, "for_polls": 2, "rows_per_tag": ROWS, "tags": {}}
    for tag in rp.DEFAULT_TAGS:
        g = df_all[df_all["tag"] == tag]
        s = g.dropna(subset=["value"]).drop_duplicates("ts", keep="first").set_index("ts")["value"].sort_index()
        seed_vals = s.values[: WINDOW + 1]               # = replay_tag: before.values[-n_seed:] กับ at = index[w+1]
        delta = rp.delta_of(seed_vals)
        floor = 1.001 * delta / K

        r = pd.read_csv(os.path.join(REPLAY, f"{tag}_fifo2.csv"), encoding="utf-8-sig")
        assert (r["phase"] == "SYNC").all(), f"{tag}: FSNL rows not supported by fixture"
        a = r["alarm"].astype(bool).values
        onset = np.r_[a[0], a[1:] & ~a[:-1]]
        # เลือกจุดเริ่มที่ onset ในช่วง ROWS มากสุด และแถว start+28 ไม่ outlier/alarm
        csum = np.r_[0, np.cumsum(onset)]
        best, best_n = None, -1
        for st in range(0, len(r) - ROWS):
            pivot = st + WINDOW - 1
            if r["outlier"].iat[pivot] or a[pivot]:
                continue
            n = csum[st + ROWS] - csum[st + WINDOW]
            # Raw_Water_Flow: บังคับให้ครอบแถวที่ sigma_floor มีผล
            if tag == "Raw_Water_Flow":
                n += 100 * int(((r["eff_sigma"] > r["sigma"]).values[st + WINDOW: st + ROWS]).sum() > 0)
            if n > best_n:
                best, best_n = st, n
        sl = r.iloc[best: best + ROWS][COLS]
        sl.to_csv(os.path.join(OUT, f"{tag}.csv"), index=False, float_format="%.17g", encoding="utf-8")

        meta["tags"][tag] = {
            "seed": [float(v) for v in seed_vals],
            "delta": delta,
            "sigma_floor": floor,
            "replay_rows": int(len(r)),
            "replay_onsets": int(onset.sum()),
            "slice_start_ts": str(sl["ts"].iat[0]),
            "slice_onsets": int(onset[best + WINDOW: best + ROWS].sum()),
        }
        print(f"{tag:28s} start={sl['ts'].iat[0]} onsets_in_slice={meta['tags'][tag]['slice_onsets']} "
              f"floor={floor:.6g}")
    with open(os.path.join(OUT, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=1)
    print("->", OUT)


if __name__ == "__main__":
    main()
