#!/usr/bin/env python3
"""Replay harness: AQ2 SCADA tag -> z-score alarm (FSNL seed 30 ค่า แล้ว SYNC ทีละนาที)

ดู PLAN: out/PLAN_aq2_iot_replay.md หัวข้อ 4

    python aq2_replay.py                                   # 8 tag ในตาราง, ทุก variant, ตั้งแต่ต้นข้อมูล
    python aq2_replay.py --tag RW_2FT01A_AI01 --at "2026-11-23 12:00" --until "2026-11-23 16:00"
    python aq2_replay.py --tag 2_7FT01_PV --op-tag 2_7MV02B_PV,3_7MV02C_PV,TPS1_P4_rDV4_POS_FB
    python aq2_replay.py --variant canary --robust --bed-n 6 --tau-b 0.89 --n-eto 40

ผลลัพธ์ใน --out (ค่าเริ่ม out/replay_out, อยู่ใต้ out/ ที่ถูก gitignore):
    <tag>_<variant>.csv   ts,value,phase,center,sigma,eff_sigma,lo,hi,z,outlier,n_o,pe,c,alarm,suppressed,reset
    replay_summary.csv    ต่อ tag ต่อ variant: เตือนเท็จ/วัน, เหตุที่จับได้, latency, alarm ค้าง
    replay_events.csv     ต่อเหตุ ต่อ variant
    replay_rate.csv       อัตรารวมทุก tag ต่อ 10 นาที เทียบ ISA-18.2
    png/<tag>.png         ภาพรวมทั้งช่วง (ค่าจริง, แถบ ±kσ, แถบช่วงที่เตือน) แถวละ variant
    png/<tag>_evN.png     ซูมรอบเหตุ

แกนหลักคือฟังก์ชันล้วน step(cfg, state, ts, value, suppress) -> (state, out)
ไม่มี side effect, state เป็น tuple ทั้งหมด เพื่อแปลงเป็น C# ได้ตรง ๆ
"""
from __future__ import annotations

import argparse
import math
import os
import sys
from dataclasses import dataclass, field, replace
from datetime import time as dtime

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "out", "series_long.csv")

DEFAULT_TAGS = [
    "RW_2FT01A_AI01", "RW_2FT01B_AI01", "FT01_FlwS", "Raw_Water_Flow",
    "2_7FT01_PV", "C7ft01a_real", "C7ft01b_real", "P6_pressure_delivery_float",
]

# เหตุจริงจาก PLAN หัวข้อ 3 (ปรับ start/end ตามข้อมูลจริงที่ดูแล้ว) -> (start, end, คำอธิบาย)
REAL_EVENTS = {
    "RW_2FT01A_AI01": [
        ("2026-11-23 13:56", "2026-11-23 14:32", "flow ตก 4.3 -> 0.35 m3/s"),
        ("2026-11-19 10:09", "2026-11-19 10:19", "ลดลง 1.07 m3/s"),
        ("2026-11-19 11:47", "2026-11-19 11:58", "กลับขึ้น +0.91 (ts 11:47:50)"),
    ],
    "Raw_Water_Flow": [
        ("2026-11-22 13:07", "2026-11-22 13:12", "+5,924 m3/h (ค้าง 20250)"),
        ("2026-11-22 13:57", "2026-11-22 14:06", "-9,111 m3/h"),
    ],
    "C7ft01a_real": [
        ("2026-11-21 22:26", "2026-11-21 22:32", "ลด ~2,900 m3/h"),
        ("2026-11-21 23:00", "2026-11-21 23:08", "ลด ~2,900 m3/h"),
        ("2026-11-22 22:43", "2026-11-22 22:54", "ลด ~3,000 m3/h"),
    ],
}
# ช่วงเดินระบบตามรอบ (ไม่ควรเตือน) ต่อ tag: (hh:mm, hh:mm) ข้ามเที่ยงคืนได้
OP_WINDOWS = {
    "2_7FT01_PV": [("23:45", "00:45"), ("05:30", "06:45")],
}
DETECT_PRE_MIN = 2      # alarm onset ก่อน start ไม่เกินเท่านี้ยังนับว่าจับได้
DETECT_POST_MIN = 10    # หลัง end ไม่เกินเท่านี้
EXCL_PRE_MIN = 10       # ช่วงที่ไม่นับเป็นช่วงเดินปกติ (รอบเหตุ)
EXCL_POST_MIN = 40      # หลังเหตุ window 29 ยังดูดซับระดับใหม่อยู่
BIG_FRAC = 0.20         # "เหตุใหญ่" ที่ตรวจอัตโนมัติ: เปลี่ยน >20% ใน 10 นาที (ใช้ติดป้ายเท่านั้น ไม่ใช่กฎเตือน)


# --------------------------------------------------------------------------- core (pure)

@dataclass(frozen=True)
class Cfg:
    variant: str = "fifo2"      # fifo1 | fifo2 | canary
    k: float = 3.0              # τa = k (ใช้ mean ไม่ใช่ LPC)
    window: int = 29            # n_H
    for_polls: int = 2          # fifo
    bed_n: int = 6              # n_B
    tau_b: float = 0.89         # τB -> 4 จาก 6
    n_eto: int = 40             # event timeout (รอบ)
    robust: bool = False        # median + 1.4826·MAD แทน mean + SD
    sigma_floor: float = 0.0    # 1.001·δ/k (ตั้งตอน FSNL)


@dataclass(frozen=True)
class State:
    H: tuple = ()               # หน้าต่างประวัติ (เก่า -> ใหม่) ใช้คิด center/σ
    R: tuple = ()               # ค่าดิบล่าสุด n_H ค่า (ใช้เติม H ตอน event timeout)
    bed: tuple = ()             # outlier flags n_B ค่าล่าสุด (canary)
    consec: int = 0             # breach ติดกัน (fifo)
    c: int = 0                  # ตัวนับรอบในสถานะเหตุ (canary, สมการ 10.6)
    active: bool = False


def binom_cdf_half(n_o: int, n: int) -> float:
    """P_E = Σ_{i=0..n_o} C(n,i)·0.5^n  (สมการ 10.5, p_B = 0.5)"""
    return sum(math.comb(n, i) for i in range(n_o + 1)) / (2 ** n)


def bed_m_required(n: int, tau_b: float) -> int:
    for m in range(n + 1):
        if binom_cdf_half(m, n) >= tau_b:
            return m
    return n + 1


def window_stats(H: tuple, robust: bool) -> tuple[float, float]:
    a = np.asarray(H, dtype=float)
    if robust:
        c = float(np.median(a))
        return c, 1.4826 * float(np.median(np.abs(a - c)))
    c = float(a.mean())
    return c, float(a.std())          # population σ เหมือน AnomalyMath.Evaluate


def seed(cfg: Cfg, values: list[float]) -> State:
    """FSNL: เอา n_H ค่าล่าสุดเป็น H (และ R)"""
    H = tuple(float(v) for v in values[-cfg.window:])
    return State(H=H, R=H, bed=(False,) * cfg.bed_n)


def step(cfg: Cfg, st: State, ts, value: float, suppress: bool = False) -> tuple[State, dict]:
    center, s = window_stats(st.H, cfg.robust)
    eff = max(s, cfg.sigma_floor, 1e-12)
    z = (value - center) / eff
    outlier = abs(z) >= cfg.k
    R = st.R[1:] + (value,)
    out = dict(ts=ts, value=value, phase="SYNC", center=center, sigma=s, eff_sigma=eff,
               lo=center - cfg.k * eff, hi=center + cfg.k * eff, z=z, outlier=outlier,
               n_o=0, pe=np.nan, c=0, alarm=False, suppressed=suppress, reset=False)

    if cfg.variant in ("fifo1", "fifo2"):
        fp = cfg.for_polls
        H = st.H[1:] + (value,)                      # FIFO เต็มรูป: ใส่ 1 ทิ้ง 1 เสมอ
        if suppress:
            nst = replace(st, H=H, R=R, consec=0, active=False)
        else:
            consec = st.consec + 1 if outlier else 0
            active = outlier and (st.active or consec >= fp)   # = AlarmEngine.Step
            nst = replace(st, H=H, R=R, consec=consec, active=active)
        out["alarm"] = nst.active
        return nst, out

    if cfg.variant == "canary":
        if suppress:
            # OP เปลี่ยน: ให้ baseline ตามค่าจริง ล้าง BED และตัวนับ
            nst = replace(st, H=st.H[1:] + (value,), R=R, bed=(False,) * cfg.bed_n, c=0, active=False)
            out.update(n_o=0, pe=binom_cdf_half(0, cfg.bed_n), c=0)
            return nst, out
        bed = st.bed[1:] + (outlier,)
        n_o = int(sum(bed))
        pe = binom_cdf_half(n_o, cfg.bed_n)
        alarm = pe >= cfg.tau_b
        if alarm:
            c = st.c + 1
        elif pe <= 0.5:
            c = 0
        else:
            c = st.c                                 # 0.5 < P_E < τB คงค่าเดิม
        H = st.H if outlier else st.H[1:] + (value,)  # สมการ 10.4
        reset = False
        if c >= cfg.n_eto:                           # สมการ 10.6: baseline ใหม่จากค่าดิบล่าสุด
            H, bed, c, reset = R, (False,) * cfg.bed_n, 0, True
        nst = replace(st, H=H, R=R, bed=bed, c=c, active=alarm)
        out.update(n_o=n_o, pe=pe, c=c, alarm=alarm, reset=reset)
        return nst, out

    raise ValueError(f"unknown variant {cfg.variant}")


# --------------------------------------------------------------------------- helpers

def delta_of(values) -> float:
    """δ = เปอร์เซ็นไทล์ที่ 1 ของ |diff| ที่ไม่ใช่ 0"""
    d = np.abs(np.diff(np.asarray(values, dtype=float)))
    d = d[np.isfinite(d) & (d > 0)]
    return float(np.percentile(d, 1)) if len(d) else 0.0


def parse_hm(s: str) -> dtime:
    h, m = s.split(":")
    return dtime(int(h), int(m))


def in_daily(ts: pd.DatetimeIndex, windows) -> np.ndarray:
    """mask ของ ts ที่อยู่ในช่วงเวลารายวัน (ข้ามเที่ยงคืนได้)"""
    mins = ts.hour * 60 + ts.minute
    mask = np.zeros(len(ts), dtype=bool)
    for a, b in windows:
        a, b = parse_hm(a) if isinstance(a, str) else a, parse_hm(b) if isinstance(b, str) else b
        am, bm = a.hour * 60 + a.minute, b.hour * 60 + b.minute
        mask |= ((mins >= am) & (mins < bm)) if am <= bm else ((mins >= am) | (mins < bm))
    return mask


def load_long(tags: list[str]) -> pd.DataFrame:
    df = pd.read_csv(DATA, encoding="utf-8-sig")
    df = df[df["tag"].isin(tags)].copy()
    df["ts"] = pd.to_datetime(df["ts"])
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df


def op_suppress_mask(ts: pd.DatetimeIndex, op: pd.DataFrame, at, thr: float | None,
                     look_min: int, hold_min: int) -> tuple[np.ndarray, dict]:
    """OP เปลี่ยน = |op(t) - op(t-look)| > thr ใน op tag ใดก็ได้ แล้วพักต่ออีก hold นาที"""
    info = {}
    changing = np.zeros(len(ts), dtype=bool)
    for tag, g in op.groupby("tag"):
        s = g.dropna(subset=["value"]).drop_duplicates("ts").set_index("ts")["value"].sort_index()
        if thr is not None:
            t_thr = thr
        else:
            # 5·δ_op จากข้อมูลก่อน T ทั้งหมด; วาล์วที่นิ่งสนิทได้ δ=0 -> ใช้ค่าต่ำสุดของ op tag อื่นไม่ได้ จึงบังคับให้ระบุเอง
            t_thr = 5 * delta_of(s[s.index < at].values)
            if t_thr <= 0:
                raise SystemExit(f"OP tag {tag}: δ ก่อน {at} = 0 (ค่านิ่ง) ระบุ --op-thresh เอง")
        info[tag] = round(t_thr, 4)
        now = s.reindex(ts, method="ffill").values
        prev = s.reindex(ts - pd.Timedelta(minutes=look_min), method="ffill").values
        with np.errstate(invalid="ignore"):
            changing |= np.nan_to_num(np.abs(now - prev) > t_thr, nan=False).astype(bool)
    # ขยายช่วงพักไป hold นาทีหลังการเปลี่ยนครั้งสุดท้าย
    sup = np.zeros(len(ts), dtype=bool)
    last = None
    tsv = ts.values
    for i in range(len(ts)):
        if changing[i]:
            last = tsv[i]
        if last is not None and (tsv[i] - last) <= np.timedelta64(hold_min, "m"):
            sup[i] = True
    return sup, info


# --------------------------------------------------------------------------- driver

def replay_tag(tag: str, s: pd.Series, cfg0: Cfg, at, until, args, suppress_all: np.ndarray | None):
    """s: index=ts (เรียง, ไม่ซ้ำ, ไม่มี NaN). คืน DataFrame ของผลทุกจุดหลัง at และ meta"""
    before = s[s.index < at]
    n_seed = cfg0.window + 1
    if len(before) < n_seed:
        raise SystemExit(f"{tag}: ข้อมูลก่อน {at} มีแค่ {len(before)} จุด ต้องการ {n_seed}")
    seed_vals = before.values[-n_seed:]
    if args.delta is not None:
        delta = args.delta
    elif args.delta_hours:
        delta = delta_of(before[before.index >= at - pd.Timedelta(hours=args.delta_hours)].values)
    else:
        delta = delta_of(seed_vals)
    cfg = replace(cfg0, sigma_floor=1.001 * delta / cfg0.k)
    st = seed(cfg, list(seed_vals))

    after = s[(s.index >= at) & (s.index <= until)] if until is not None else s[s.index >= at]
    ts_all = s.index
    rows = []
    reseeds = 0
    prev_ts = before.index[-1]
    stale = pd.Timedelta(seconds=args.stale_sec)
    for i, (ts, v) in enumerate(after.items()):
        if ts - prev_ts > stale:
            # readiness ไม่ผ่าน -> กลับไป FSNL แล้ว seed ใหม่จาก n_H+1 ค่าล่าสุด (รวมค่าปัจจุบัน)
            hist = s[s.index <= ts].values[-n_seed:]
            st = seed(cfg, list(hist))
            reseeds += 1
            rows.append(dict(ts=ts, value=v, phase="FSNL", alarm=False, suppressed=False, reset=False,
                             outlier=False))
            prev_ts = ts
            continue
        sup = bool(suppress_all[i]) if suppress_all is not None else False
        st, out = step(cfg, st, ts, float(v), sup)
        rows.append(out)
        prev_ts = ts
    df = pd.DataFrame(rows)
    return df, dict(delta=delta, sigma_floor=cfg.sigma_floor, reseeds=reseeds)


def episodes(df: pd.DataFrame) -> pd.DataFrame:
    """alarm 0->1 = onset, จบเมื่อ 1->0"""
    a = df["alarm"].fillna(False).astype(bool).values
    ts = df["ts"].values
    eps = []
    i = 0
    n = len(a)
    while i < n:
        if a[i]:
            j = i
            while j + 1 < n and a[j + 1]:
                j += 1
            end = ts[j + 1] if j + 1 < n else ts[j]
            eps.append((pd.Timestamp(ts[i]), pd.Timestamp(end)))
            i = j + 1
        else:
            i += 1
    return pd.DataFrame(eps, columns=["on", "off"])


def big_windows(s: pd.Series) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """ช่วงที่ค่าเปลี่ยน >20% ใน 10 นาที (ใช้ติดป้ายช่วงที่ไม่ใช่ 'ปกติ')"""
    m = s.resample("1min").last().ffill()
    prev = m.shift(10)
    big = (np.abs(m - prev) > BIG_FRAC * np.abs(prev)).fillna(False)
    out = []
    start = None
    for ts, b in big.items():
        if b and start is None:
            start = ts - pd.Timedelta(minutes=10)
        elif not b and start is not None:
            out.append((start, ts))
            start = None
    if start is not None:
        out.append((start, m.index[-1]))
    return out


def mask_windows(ts: pd.Series, wins, pre, post) -> np.ndarray:
    mk = np.zeros(len(ts), dtype=bool)
    for a, b in wins:
        mk |= ((ts >= a - pd.Timedelta(minutes=pre)) & (ts <= b + pd.Timedelta(minutes=post))).values
    return mk


def evaluate(tag, variant, df, eps, s, at, until):
    real = [(pd.Timestamp(a), pd.Timestamp(b), d) for a, b, d in REAL_EVENTS.get(tag, [])]
    real = [e for e in real if e[0] >= at and (until is None or e[1] <= until)]
    bigs = big_windows(s[(s.index >= at) & ((s.index <= until) if until is not None else True)])
    op_w = OP_WINDOWS.get(tag, [])

    sync = df[df["phase"] == "SYNC"]
    ts = sync["ts"].reset_index(drop=True)
    on = eps["on"] if len(eps) else pd.Series([], dtype="datetime64[ns]")

    excl = mask_windows(ts, [(a, b) for a, b, _ in real] + bigs, EXCL_PRE_MIN, EXCL_POST_MIN)
    opmask = in_daily(pd.DatetimeIndex(ts), op_w) if op_w else np.zeros(len(ts), dtype=bool)
    normal = ~excl & ~opmask
    # เวลาปกติ (วัน) = จำนวนจุดปกติ × 1 นาที
    normal_days = normal.sum() / 1440.0

    def bucket(t):
        idx = ts.searchsorted(t)
        idx = min(idx, len(ts) - 1)
        if opmask[idx]:          # ช่วงเดินระบบตามรอบมาก่อน (เหตุใหญ่อัตโนมัติของ TPS คือรอบกลางคืนเอง)
            return "op"
        if excl[idx]:
            return "event"
        return "normal"

    kinds = [bucket(t) for t in on]
    n_normal = kinds.count("normal")
    n_op = kinds.count("op")

    ev_rows = []
    for a, b, d in real:
        lo, hi = a - pd.Timedelta(minutes=DETECT_PRE_MIN), b + pd.Timedelta(minutes=DETECT_POST_MIN)
        hit = eps[(eps["on"] >= lo) & (eps["on"] <= hi)] if len(eps) else eps
        # รวมกับ alarm ที่ค้างมาตั้งแต่ก่อน lo แล้วยังไม่ดับ
        cont = eps[(eps["on"] < lo) & (eps["off"] > a)] if len(eps) else eps
        if len(hit):
            first = hit.iloc[0]
            lat = (first["on"] - a).total_seconds() / 60
            # alarm ค้าง = รวมทุก episode ใน [first.on, hi + 60]
            stay = eps[(eps["on"] >= first["on"]) & (eps["on"] <= hi + pd.Timedelta(minutes=60))]
            dur = ((stay["off"] - stay["on"]).dt.total_seconds() / 60).sum()
            ev_rows.append(dict(tag=tag, variant=variant, start=a, end=b, desc=d, detected=True,
                                latency_min=round(lat, 1), alarm_min=round(dur, 1), n_onsets=len(stay)))
        else:
            ev_rows.append(dict(tag=tag, variant=variant, start=a, end=b, desc=d,
                                detected=bool(len(cont)), latency_min=np.nan, alarm_min=0.0, n_onsets=0))

    alarm_min = ((eps["off"] - eps["on"]).dt.total_seconds() / 60).sum() if len(eps) else 0.0
    summ = dict(
        tag=tag, variant=variant, points=len(sync),
        days=round(len(sync) / 1440, 2), normal_days=round(normal_days, 2),
        onsets=len(eps), fp_normal=n_normal,
        fp_per_day=round(n_normal / normal_days, 2) if normal_days > 0 else np.nan,
        op_onsets=n_op, event_onsets=kinds.count("event"),
        alarm_min_total=round(alarm_min, 1),
        mean_alarm_min=round(alarm_min / len(eps), 1) if len(eps) else 0.0,
        real_events=len(real), real_detected=sum(r["detected"] for r in ev_rows),
        median_latency=np.nanmedian([r["latency_min"] for r in ev_rows]) if any(
            r["detected"] and not np.isnan(r["latency_min"]) for r in ev_rows) else np.nan,
        big_windows=len(bigs),
    )
    return summ, ev_rows


def rate_table(all_onsets: dict[str, list[pd.Timestamp]], t0, t1) -> pd.DataFrame:
    rows = []
    bins = pd.date_range(t0.floor("10min"), t1.ceil("10min"), freq="10min")
    for variant, ons in all_onsets.items():
        c = pd.Series(1, index=pd.DatetimeIndex(ons)).resample("10min").sum().reindex(bins[:-1], fill_value=0) \
            if ons else pd.Series(0, index=bins[:-1])
        rows.append(dict(variant=variant, bins=len(c), total_onsets=int(c.sum()),
                         mean_per_10min=round(c.mean(), 3), p95=float(c.quantile(.95)), max=int(c.max()),
                         pct_bins_gt1=round(100 * (c > 1).mean(), 2), pct_bins_gt2=round(100 * (c > 2).mean(), 2),
                         pct_bins_ge10_flood=round(100 * (c >= 10).mean(), 2),
                         isa_ok=bool(c.mean() <= 1.0)))
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------- plots

def plot_tag(tag, results: dict[str, pd.DataFrame], k, path, t0=None, t1=None, title_extra=""):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    vs = list(results)
    fig, axes = plt.subplots(len(vs), 1, figsize=(16 if t0 is None else 10, 2.8 * len(vs)), sharex=True,
                             squeeze=False)
    for ax, v in zip(axes[:, 0], vs):
        df = results[v]
        if t0 is not None:
            df = df[(df["ts"] >= t0) & (df["ts"] <= t1)]
        d = df[df["phase"] == "SYNC"]
        ax.fill_between(d["ts"], d["lo"], d["hi"], color="tab:blue", alpha=.18, lw=0, label=f"±{k:g}σ")
        ax.plot(df["ts"], df["value"], color="k", lw=.7, label="value")
        o = d[d["outlier"]]
        ax.scatter(o["ts"], o["value"], s=6, color="tab:orange", zorder=3, label="outlier")
        r = d[d["reset"]]
        for t in r["ts"]:
            ax.axvline(t, color="tab:green", lw=.8, ls="--")
        ymin, ymax = ax.get_ylim()
        bar = ymin + (ymax - ymin) * 0.0
        h = (ymax - ymin) * 0.06
        al = d["alarm"].astype(bool).values
        ax.fill_between(d["ts"], bar, bar + h, where=al, color="tab:red", step="post", lw=0, label="alarm")
        sp = d["suppressed"].astype(bool).values
        if sp.any():
            ax.fill_between(d["ts"], bar + h, bar + 2 * h, where=sp, color="tab:gray", step="post", lw=0,
                            alpha=.6, label="suppressed")
        ax.set_ylim(ymin, ymax)
        n_on = int((np.diff(np.r_[0, al.astype(int)]) == 1).sum())
        ax.set_title(f"{tag} · {v} · onsets={n_on}{title_extra}", fontsize=9, loc="left")
        ax.legend(fontsize=7, loc="upper right", ncol=6)
        ax.grid(alpha=.3)
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)


# --------------------------------------------------------------------------- main

def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", default=",".join(DEFAULT_TAGS), help="comma list (ค่าเริ่ม 8 tag ในตาราง PLAN)")
    ap.add_argument("--at", help='จุดเริ่ม "YYYY-MM-DD HH:MM" (ค่าเริ่ม = ต้นข้อมูล + 30 จุด)')
    ap.add_argument("--all", action="store_true", help="ไล่ทุก T ตั้งแต่ต้นข้อมูล (เหมือนไม่ใส่ --at)")
    ap.add_argument("--until", help="หยุดที่เวลานี้")
    ap.add_argument("--variant", default="fifo1,fifo2,canary")
    ap.add_argument("--k", type=float, default=3.0)
    ap.add_argument("--window", type=int, default=29)
    ap.add_argument("--bed-n", type=int, default=6)
    ap.add_argument("--tau-b", type=float, default=0.89)
    ap.add_argument("--n-eto", type=int, default=40)
    ap.add_argument("--robust", action="store_true", help="σ จาก MAD (สมการ 8.2)")
    ap.add_argument("--delta", type=float, help="ระบุ δ เอง (ใช้กับทุก tag)")
    ap.add_argument("--delta-hours", type=float, default=0,
                    help="คิด δ จาก N ชม. ก่อน T แทน 30 จุด seed (เช่น 6 = series ขั้นต่ำของ API)")
    ap.add_argument("--stale-sec", type=float, default=180, help="ช่องว่างเกินนี้ -> กลับ FSNL แล้ว re-seed")
    ap.add_argument("--op-tag", help="comma list ของ OP tag ใช้พักการเตือนเมื่อ OP เปลี่ยน")
    ap.add_argument("--op-thresh", type=float, help="เกณฑ์ |Δop| ใน --op-look นาที (ค่าเริ่ม 5·δ_op)")
    ap.add_argument("--op-look", type=int, default=5)
    ap.add_argument("--op-hold", type=int, default=30, help="พักต่อหลัง OP หยุดเปลี่ยน (นาที)")
    ap.add_argument("--quiet", help='ตารางพักการเตือนรายวัน เช่น "23:45-00:45,05:30-06:45"')
    ap.add_argument("--out", default=os.path.join(HERE, "out", "replay_out"))
    ap.add_argument("--suffix", default="", help="ต่อท้ายชื่อไฟล์ผลลัพธ์ (เทียบหลายชุดค่าตั้ง)")
    ap.add_argument("--no-plots", action="store_true")
    ap.add_argument("--no-series", action="store_true", help="ไม่เขียน <tag>_<variant>.csv")
    args = ap.parse_args(argv)
    try:
        sys.stdout.reconfigure(encoding="utf-8")   # console cp874 พิมพ์ σ/τ ไม่ได้
    except Exception:
        pass

    tags = [t.strip() for t in args.tag.split(",") if t.strip()]
    variants = [v.strip() for v in args.variant.split(",") if v.strip()]
    op_tags = [t.strip() for t in args.op_tag.split(",")] if args.op_tag else []
    os.makedirs(args.out, exist_ok=True)
    if not args.no_plots:
        os.makedirs(os.path.join(args.out, "png"), exist_ok=True)

    df_all = load_long(tags + op_tags)
    missing = [t for t in tags + op_tags if t not in set(df_all["tag"])]
    if missing:
        raise SystemExit(f"ไม่พบ tag: {missing}")

    m_req = bed_m_required(args.bed_n, args.tau_b)
    print(f"k={args.k} window={args.window} BED {m_req}/{args.bed_n} (τB={args.tau_b}) n_ETO={args.n_eto} "
          f"robust={args.robust} stale={args.stale_sec}s")

    sfx = args.suffix
    summaries, events = [], []
    all_onsets = {v: [] for v in variants}
    t_min, t_max = None, None
    for tag in tags:
        g = df_all[df_all["tag"] == tag]
        nan_n = int(g["value"].isna().sum())
        s = g.dropna(subset=["value"]).drop_duplicates("ts", keep="first").set_index("ts")["value"].sort_index()
        at = pd.Timestamp(args.at) if args.at and not args.all else s.index[args.window + 1]
        until = pd.Timestamp(args.until) if args.until else None
        after_ts = s[(s.index >= at) & ((s.index <= until) if until is not None else True)].index

        sup = np.zeros(len(after_ts), dtype=bool)
        op_info = {}
        if op_tags:
            m, op_info = op_suppress_mask(after_ts, df_all[df_all["tag"].isin(op_tags)], at,
                                          args.op_thresh, args.op_look, args.op_hold)
            sup |= m
        if args.quiet:
            wins = [tuple(w.split("-")) for w in args.quiet.split(",")]
            sup |= in_daily(after_ts, wins)

        results = {}
        for v in variants:
            cfg = Cfg(variant=v, k=args.k, window=args.window, for_polls=1 if v == "fifo1" else 2,
                      bed_n=args.bed_n, tau_b=args.tau_b, n_eto=args.n_eto, robust=args.robust)
            df, meta = replay_tag(tag, s, cfg, at, until, args, sup if sup.any() else None)
            results[v] = df
            eps = episodes(df[df["phase"] == "SYNC"])
            all_onsets[v].extend(list(eps["on"]))
            summ, evr = evaluate(tag, v, df, eps, s, at, until)
            summ.update(delta=meta["delta"], sigma_floor=meta["sigma_floor"], reseeds=meta["reseeds"],
                        nan_dropped=nan_n, suppressed_pts=int(sup.sum()),
                        sigma_med=float(df["sigma"].median()) if "sigma" in df else np.nan)
            summaries.append(summ)
            events.extend(evr)
            if not args.no_series:
                df.to_csv(os.path.join(args.out, f"{tag}_{v}{sfx}.csv"), index=False, encoding="utf-8-sig")
            print(f"  {tag:28s} {v:7s} onsets={summ['onsets']:4d} fp/day={summ['fp_per_day']:6} "
                  f"op={summ['op_onsets']:3d} real={summ['real_detected']}/{summ['real_events']} "
                  f"δ={meta['delta']:.4g} σfloor={meta['sigma_floor']:.4g}"
                  + (f" OP thr={op_info}" if op_info else ""))
        t_min = at if t_min is None else min(t_min, at)
        t_max = after_ts[-1] if t_max is None else max(t_max, after_ts[-1])

        if not args.no_plots:
            plot_tag(tag, results, args.k, os.path.join(args.out, "png", f"{tag}{sfx}.png"))
            for i, (a, b, d) in enumerate(REAL_EVENTS.get(tag, []), 1):
                a, b = pd.Timestamp(a), pd.Timestamp(b)
                if a < at or (until is not None and b > until):
                    continue
                plot_tag(tag, results, args.k, os.path.join(args.out, "png", f"{tag}_ev{i}{sfx}.png"),
                         a - pd.Timedelta(minutes=60), b + pd.Timedelta(minutes=90))
            for i, (a, b) in enumerate(OP_WINDOWS.get(tag, []), 1):
                # ซูมคืนแรกที่มีในช่วง
                day = (at + pd.Timedelta(days=1)).normalize()
                a0 = day + pd.Timedelta(hours=parse_hm(a).hour, minutes=parse_hm(a).minute)
                if parse_hm(a) > parse_hm(b):
                    a0 -= pd.Timedelta(days=1)
                plot_tag(tag, results, args.k, os.path.join(args.out, "png", f"{tag}_op{i}{sfx}.png"),
                         a0 - pd.Timedelta(minutes=30), a0 + pd.Timedelta(minutes=150))

    sm = pd.DataFrame(summaries)
    ev = pd.DataFrame(events)
    rt = rate_table(all_onsets, t_min, t_max)
    sm.to_csv(os.path.join(args.out, f"replay_summary{sfx}.csv"), index=False, encoding="utf-8-sig")
    ev.to_csv(os.path.join(args.out, f"replay_events{sfx}.csv"), index=False, encoding="utf-8-sig")
    rt.to_csv(os.path.join(args.out, f"replay_rate{sfx}.csv"), index=False, encoding="utf-8-sig")
    print("\nrate (ทุก tag รวม ต่อ 10 นาที):")
    print(rt.to_string(index=False))
    if len(ev):
        print("\nเหตุจริง:")
        print(ev[["tag", "variant", "start", "detected", "latency_min", "alarm_min", "n_onsets"]].to_string(index=False))
    print(f"\n-> {args.out}")


if __name__ == "__main__":
    sys.exit(main())
