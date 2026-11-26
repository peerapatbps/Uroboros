#!/usr/bin/env python3
"""กราฟสรุปว่าแต่ละวิธี (variant) ตรวจจับเหตุไหนได้ — อ่านผลจาก aq2_replay.py

    python aq2_replay.py                       # ต้องรันก่อน (ได้ <tag>_<variant>.csv)
    python aq2_replay.py --tag 2_7FT01_PV --op-tag ... --op-thresh 5 --op-hold 60 --suffix _op   # (ถ้ามี จะเพิ่มเลน fifo2+OP)
    python aq2_detect_chart.py

ผลลัพธ์ใน out/replay_out/png/:
    detect_events.png    เหตุจริง 8 เหตุ + รอบกลางคืน TPS: ค่าจริง, ช่วงเหตุ, เลน alarm ต่อวิธี และเวลาที่ช้า
    detect_matrix.png    ตาราง เหตุ × วิธี: จับได้ไหม ช้ากี่นาที alarm ค้างกี่นาที
    detect_timeline.png  ทั้งสัปดาห์ ทุก tag: จุดเริ่ม alarm ของแต่ละวิธี แยกสี จับเหตุจริง / เตือนเท็จ / รอบเดินระบบ
"""
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.transforms as mtrans
import numpy as np
import pandas as pd
from matplotlib.patches import Patch
from matplotlib.lines import Line2D

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aq2_replay as rp  # noqa: E402

plt.rcParams["font.family"] = ["Leelawadee UI", "Tahoma", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False

OUT = os.path.join(rp.HERE, "out", "replay_out")
PNG = os.path.join(OUT, "png")
VARIANTS = ["fifo1", "fifo2", "canary"]
VCOL = {"fifo1": "#9aa0a6", "fifo2": "#1a73e8", "canary": "#d93025", "fifo2+OP": "#188038"}
C_HIT, C_FALSE, C_OP, C_EVT = "#188038", "#d93025", "#f29900", "#9aa0a6"


def load(tag, variant, sfx=""):
    p = os.path.join(OUT, f"{tag}_{variant}{sfx}.csv")
    if not os.path.exists(p):
        return None
    d = pd.read_csv(p, encoding="utf-8-sig", parse_dates=["ts"])
    d["alarm"] = d["alarm"].astype(str).str.lower().eq("true")
    return d[d["phase"] == "SYNC"].reset_index(drop=True)


def lanes_for(tag):
    out = {v: load(tag, v) for v in VARIANTS}
    op = load(tag, "fifo2", "_op")
    if op is not None:
        out["fifo2+OP"] = op
    return {k: v for k, v in out.items() if v is not None}


def match_event(eps, a, b):
    """onset แรกในช่วงตรวจ หรือ alarm ที่ค้างมาตั้งแต่ก่อนเหตุ -> (detected, latency_min, alarm_min, on)"""
    lo = a - pd.Timedelta(minutes=rp.DETECT_PRE_MIN)
    hi = b + pd.Timedelta(minutes=rp.DETECT_POST_MIN)
    if len(eps) == 0:
        return False, np.nan, 0.0, None
    hit = eps[(eps["on"] >= lo) & (eps["on"] <= hi)]
    if len(hit):
        first = hit.iloc[0]
        stay = eps[(eps["on"] >= first["on"]) & (eps["on"] <= hi + pd.Timedelta(minutes=60))]
        dur = ((stay["off"] - stay["on"]).dt.total_seconds() / 60).sum()
        return True, (first["on"] - a).total_seconds() / 60, dur, first["on"]
    cont = eps[(eps["on"] < lo) & (eps["off"] > a)]
    if len(cont):
        c = cont.iloc[0]
        return True, np.nan, (c["off"] - c["on"]).total_seconds() / 60, c["on"]
    return False, np.nan, 0.0, None


def event_list():
    evs = []
    for tag, lst in rp.REAL_EVENTS.items():
        for a, b, d in lst:
            evs.append(dict(tag=tag, a=pd.Timestamp(a), b=pd.Timestamp(b), desc=d, kind="real"))
    evs.sort(key=lambda e: (e["tag"], e["a"]))
    # รอบกลางคืน TPS (ไม่ควรเตือน): คืนแรกที่มีข้อมูลเต็ม ทั้งช่วงลดและช่วงขึ้น
    d = load("2_7FT01_PV", "fifo2")
    if d is not None:
        day = (d["ts"].iloc[0] + pd.Timedelta(days=1)).normalize() + pd.Timedelta(days=1)
        evs.append(dict(tag="2_7FT01_PV", a=day - pd.Timedelta(minutes=10), b=day + pd.Timedelta(minutes=20),
                        desc="TPS ลด flow ตอนเที่ยงคืน (ไม่ควรเตือน)", kind="op"))
        evs.append(dict(tag="2_7FT01_PV", a=day + pd.Timedelta(hours=5, minutes=50),
                        b=day + pd.Timedelta(hours=6, minutes=30),
                        desc="TPS เพิ่ม flow ตอนเช้า (ไม่ควรเตือน)", kind="op"))
    return evs


# --------------------------------------------------------------------------- 1) event panels

def fig_events(evs):
    n = len(evs)
    ncol = 2
    nrow = int(np.ceil(n / ncol))
    fig, axes = plt.subplots(nrow, ncol, figsize=(17, 4.1 * nrow), squeeze=False)
    for ax in axes.flat[n:]:
        ax.axis("off")
    for ax, ev in zip(axes.flat, evs):
        lanes = lanes_for(ev["tag"])
        t0, t1 = ev["a"] - pd.Timedelta(minutes=45), ev["b"] + pd.Timedelta(minutes=75)
        base = next(iter(lanes.values()))
        w = base[(base["ts"] >= t0) & (base["ts"] <= t1)]
        ax.plot(w["ts"], w["value"], color="k", lw=1.1)
        # ค่าอยู่บน 62% ของกรอบ เลน alarm อยู่ด้านล่าง
        vmin, vmax = w["value"].min(), w["value"].max()
        span = (vmax - vmin) or 1.0
        nl = len(lanes)
        lane_h = 0.075
        bottom_frac = 0.06 + nl * lane_h + 0.04
        ax.set_ylim(vmin - span * bottom_frac / (1 - bottom_frac - 0.05), vmax + span * 0.05 / 0.9)
        shade = "#e6f4ea" if ev["kind"] == "real" else "#fef7e0"
        ax.axvspan(ev["a"], ev["b"], color=shade, zorder=0)
        tr = mtrans.blended_transform_factory(ax.transData, ax.transAxes)
        verdicts = []
        for i, (v, d) in enumerate(lanes.items()):
            y = 0.06 + (nl - 1 - i) * lane_h
            dd = d[(d["ts"] >= t0) & (d["ts"] <= t1)]
            ax.fill_between(dd["ts"], y, y + lane_h * 0.7, where=dd["alarm"].values, step="post",
                            color=VCOL[v], transform=tr, lw=0)
            ax.plot([t0, t1], [y + lane_h * 0.35] * 2, color=VCOL[v], lw=.4, alpha=.4, transform=tr)
            ax.text(0.003, y + lane_h * 0.35, v, transform=ax.transAxes, fontsize=8, va="center",
                    color=VCOL[v], fontweight="bold", zorder=5,
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=.9))
            eps = rp.episodes(d)
            det, lat, dur, on = match_event(eps, ev["a"], ev["b"])
            if ev["kind"] == "real":
                if det and on is not None and on >= t0:
                    ax.plot([on], [y + lane_h * 0.35], marker="v", color="k", ms=5, transform=tr)
                txt = ("✓ " + ("ค้างมาก่อน" if np.isnan(lat) else
                               (f"ก่อน {-lat:.0f}m" if lat < 0 else f"ช้า {lat:.0f}m")) + f", ค้าง {dur:.0f}m") \
                    if det else "✗ ไม่เตือน"
            else:
                inwin = eps[(eps["on"] >= ev["a"] - pd.Timedelta(minutes=10)) &
                            (eps["on"] <= ev["b"] + pd.Timedelta(minutes=30))] if len(eps) else eps
                txt = "✓ เงียบ" if len(inwin) == 0 else f"✗ เตือน {len(inwin)} ครั้ง"
            ok = txt.startswith("✓")
            ax.text(0.997, y + lane_h * 0.35, txt, transform=ax.transAxes, fontsize=8, va="center",
                    ha="right", color=C_HIT if ok else C_FALSE, zorder=5,
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=.9))
            verdicts.append(ok)
        unit = ""
        ax.set_title(f"{ev['tag']} · {ev['a']:%d %b %H:%M} · {ev['desc']}", fontsize=10, loc="left")
        ax.grid(alpha=.25)
        ax.tick_params(labelsize=8)
        ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%H:%M"))
    fig.legend(handles=[Patch(color="#e6f4ea", label="ช่วงเหตุจริง (ควรเตือน)"),
                        Patch(color="#fef7e0", label="ช่วงเดินระบบตามรอบ (ไม่ควรเตือน)")]
               + [Patch(color=c, label=f"alarm {v}") for v, c in VCOL.items()]
               + [Line2D([], [], marker="v", color="k", ls="", label="เริ่มเตือน")],
               loc="upper center", bbox_to_anchor=(0.5, 0.982), ncol=7, fontsize=9, frameon=False)
    fig.suptitle("เหตุแต่ละครั้ง แต่ละวิธีตรวจจับได้หรือไม่ (ช้ากี่นาที, alarm ค้างกี่นาที)", y=0.998, fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.965))
    p = os.path.join(PNG, "detect_events.png")
    fig.savefig(p, dpi=105)
    plt.close(fig)
    return p


# --------------------------------------------------------------------------- 2) matrix

def fig_matrix(evs):
    cols = VARIANTS + (["fifo2+OP"] if load("2_7FT01_PV", "fifo2", "_op") is not None else [])
    rows = []
    for ev in evs:
        lanes = lanes_for(ev["tag"])
        r = []
        for v in cols:
            d = lanes.get(v)
            if d is None:
                r.append(None)
                continue
            eps = rp.episodes(d)
            if ev["kind"] == "real":
                det, lat, dur, _ = match_event(eps, ev["a"], ev["b"])
                r.append(("hit" if det else "miss", lat, dur))
            else:
                inwin = eps[(eps["on"] >= ev["a"] - pd.Timedelta(minutes=10)) &
                            (eps["on"] <= ev["b"] + pd.Timedelta(minutes=30))] if len(eps) else eps
                r.append(("quiet" if len(inwin) == 0 else "false", len(inwin), 0))
        rows.append(r)
    fig, ax = plt.subplots(figsize=(3.2 + 2.3 * len(cols), 0.62 * len(evs) + 1.4))
    for i, (ev, r) in enumerate(zip(evs, rows)):
        for j, cell in enumerate(r):
            if cell is None:
                color, txt = "#f1f3f4", "—"
            elif cell[0] == "hit":
                lat, dur = cell[1], cell[2]
                color = "#ceead6" if (np.isnan(lat) or lat <= 2) else "#e6f4ea"
                txt = ("ค้างมาก่อน" if np.isnan(lat) else
                       (f"เตือนก่อน {-lat:.0f} นาที" if lat < 0 else f"ช้า {lat:.0f} นาที")) + f"\nค้าง {dur:.0f} นาที"
            elif cell[0] == "miss":
                color, txt = "#fad2cf", "ไม่เตือน"
            elif cell[0] == "quiet":
                color, txt = "#ceead6", "เงียบ (ถูก)"
            else:
                color, txt = "#fad2cf", f"เตือน {cell[1]} ครั้ง"
            ax.add_patch(plt.Rectangle((j, i), 1, 1, color=color, ec="white", lw=2))
            ax.text(j + .5, i + .5, txt, ha="center", va="center", fontsize=8.5)
    ax.set_xlim(0, len(cols))
    ax.set_ylim(len(evs), 0)
    ax.set_xticks(np.arange(len(cols)) + .5)
    ax.set_xticklabels(cols, fontsize=10, fontweight="bold")
    ax.xaxis.tick_top()
    ax.set_yticks(np.arange(len(evs)) + .5)
    ax.set_yticklabels([f"{e['tag']}  {e['a']:%d/%m %H:%M}\n{e['desc']}" for e in evs], fontsize=8.5)
    ax.tick_params(length=0)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.set_title("เหตุ × วิธี", fontsize=12, pad=28)
    fig.tight_layout()
    p = os.path.join(PNG, "detect_matrix.png")
    fig.savefig(p, dpi=110)
    plt.close(fig)
    return p


# --------------------------------------------------------------------------- 3) week timeline

def classify(tag, d, eps):
    s = d.set_index("ts")["value"]
    real = [(pd.Timestamp(a), pd.Timestamp(b)) for a, b, _ in rp.REAL_EVENTS.get(tag, [])]
    bigs = rp.big_windows(s)
    kinds = []
    for on in eps["on"]:
        hit = any(a - pd.Timedelta(minutes=rp.DETECT_PRE_MIN) <= on <= b + pd.Timedelta(minutes=rp.DETECT_POST_MIN)
                  for a, b in real)
        if hit:
            kinds.append("hit")
            continue
        if rp.OP_WINDOWS.get(tag) and rp.in_daily(pd.DatetimeIndex([on]), rp.OP_WINDOWS[tag])[0]:
            kinds.append("op")
            continue
        near = any(a - pd.Timedelta(minutes=rp.EXCL_PRE_MIN) <= on <= b + pd.Timedelta(minutes=rp.EXCL_POST_MIN)
                   for a, b in real + bigs)
        kinds.append("evt" if near else "false")
    return kinds


def fig_timeline():
    tags = [t for t in rp.DEFAULT_TAGS if load(t, "fifo2") is not None]
    lanes_all = [(t, lanes_for(t)) for t in tags]
    nl = sum(len(l) for _, l in lanes_all)
    fig, ax = plt.subplots(figsize=(18, 0.34 * nl + 2.2))
    y = 0
    yt, yl = [], []
    sep = []
    for tag, lanes in lanes_all:
        y0 = y
        for v, d in lanes.items():
            eps = rp.episodes(d)
            kinds = classify(tag, d, eps)
            colmap = {"hit": C_HIT, "false": C_FALSE, "op": C_OP, "evt": C_EVT}
            for on, k in zip(eps["on"], kinds):
                ax.plot([on, on], [y + .12, y + .88], color=colmap[k], lw=1.3 if k != "false" else .9)
            nf = kinds.count("false")
            days = (d["ts"].iloc[-1] - d["ts"].iloc[0]).total_seconds() / 86400
            ax.text(1.003, y + .5, f"เท็จ {nf} ({nf / days:.1f}/วัน)", transform=mtrans.blended_transform_factory(
                ax.transAxes, ax.transData), fontsize=7.5, va="center", color=C_FALSE)
            yt.append(y + .5)
            yl.append(f"{tag} · {v}")
            y += 1
        for a, b, _ in rp.REAL_EVENTS.get(tag, []):
            ax.fill_betweenx([y0, y], pd.Timestamp(a) - pd.Timedelta(minutes=20),
                             pd.Timestamp(b) + pd.Timedelta(minutes=20), color="#e6f4ea", zorder=0, lw=0)
        sep.append(y)
        y += .4
    for s in sep[:-1]:
        ax.axhline(s + .2, color="#dadce0", lw=.8)
    ax.set_ylim(y, -0.2)
    ax.set_yticks(yt)
    ax.set_yticklabels(yl, fontsize=7.5)
    ax.xaxis.set_major_locator(matplotlib.dates.DayLocator())
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%d %b"))
    ax.grid(axis="x", alpha=.3)
    ax.legend(handles=[Line2D([], [], color=C_HIT, lw=2, label="จับเหตุจริงได้"),
                       Line2D([], [], color=C_FALSE, lw=2, label="เตือนเท็จ (ช่วงเดินปกติ)"),
                       Line2D([], [], color=C_OP, lw=2, label="เตือนในรอบเดินระบบ TPS (ไม่ควรเตือน)"),
                       Line2D([], [], color=C_EVT, lw=2, label="ใกล้ช่วงเปลี่ยนใหญ่ (>20%/10 นาที, ไม่นับ)"),
                       Patch(color="#e6f4ea", label="ช่วงเหตุจริง")],
              loc="upper center", bbox_to_anchor=(0.5, 1.0 + 1.4 / (0.34 * nl + 2.2)), ncol=5, fontsize=8.5,
              frameon=False)
    ax.set_title("ทุกครั้งที่เริ่มเตือน ทั้งสัปดาห์ แยก tag และวิธี", fontsize=12, pad=30)
    fig.tight_layout()
    p = os.path.join(PNG, "detect_timeline.png")
    fig.savefig(p, dpi=105)
    plt.close(fig)
    return p


def main():
    os.makedirs(PNG, exist_ok=True)
    evs = event_list()
    for p in (fig_events(evs), fig_matrix(evs), fig_timeline()):
        print(p)


if __name__ == "__main__":
    main()
