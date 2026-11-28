"""live registry export -> + RWS2 ระบบผลิตเฟส 3/4 (flow สาย C/D) + รอบปั๊มน้ำดิบ RWS2 1/2/4/5 (alarm_feed).
usage: python -I cb_group_rws2.py in.json out.json   (needs ALARM_FEED + rulesets PHASE_STATE / STOP_ONLY from cb_group_rws1.py)

spec (user 28 พ.ย. 2026):
  ระบบผลิตเฟส 3 = flow สาย C (FT01_FlwS) · เฟส 4 = สาย D (Raw_Water_Flow)
    Active = flow > 0.5 m3/s · AQ2 ส่ง C/D เป็น m3/h อยู่แล้ว (scale 1, ~14,000-18,000) → active_on 1800
    Active -> Deactive  : "หยุดการทำงานระบบผลิตเฟส 3"
    Active -> ยัง Active : "กำลังการระบบผลิตเฟส 3 มีการเปลี่ยนแปลง"
  รอบปั๊มน้ำดิบ RWS2 1/2/4/5 = HVF1ASP_InsS, HVF2ASP_InsS (%), Pump4_FB_Speed, Pump5_FB_Speed (rpm)
    Active = รอบ > 100 ทุกตัว (user ยืนยัน แม้ปั๊ม 1/2 อ่าน ~95 %) · ต่ำกว่า = Deactive
    Active -> Deactive  : "สถานีสูบน้ำดิบ 2 ปั๊ม 1 หยุดทำงาน"   (กรณีอื่นไม่ดัง)
  ไม่ได้ Active ก่อน = ไม่ดัง (default_then ของ param = log)
  ใช้กลุ่มเดิม RW2_LINES (param RW2_flow ที่ปิดอยู่อ้างถึง) position C/D -> 3/4 · กลุ่มใหม่ RW2_PUMPS
"""
import json, sys

d = json.load(open(sys.argv[1], encoding="utf-8"))
FLOW_ACTIVE_ON = 0.5 * 3600   # 0.5 m3/s; C/D signals already arrive in m3/h (scale 1)
SPEED_ACTIVE_ON = 100

def one(lst, code):
    m = [x for x in lst if x["code"] == code]
    assert len(m) == 1, code
    return m[0]

assert any(s["code"] == "ALARM_FEED" for s in d["sinks"]), "run cb_group_cds1.py first (ALARM_FEED sink)"
for rs in ("PHASE_STATE", "STOP_ONLY"):
    one(d["rulesets"], rs)   # created by cb_group_rws1.py
for sig in ("RW2C_flow_pv", "RW2D_flow_pv"):
    assert one(d["signals"], sig).get("scale", 1) == 1, f"{sig}: scale changed, re-check FLOW_ACTIVE_ON"

# (group, new?, active_on, description, ruleset, [(position, equipment, param, name)])
GROUPS = [
    ("RW2_LINES", False, FLOW_ACTIVE_ON,
     f"RWS2 ระบบผลิตเฟส 3 (สาย C) / เฟส 4 (สาย D) · flow > 0.5 m³/s (= {FLOW_ACTIVE_ON:g} m³/h) = Active",
     "PHASE_STATE",
     [("3", "RW2_LINE_C", "FT01_FlwS", "ระบบผลิตเฟส 3"),
      ("4", "RW2_LINE_D", "Raw_Water_Flow", "ระบบผลิตเฟส 4")]),
    ("RW2_PUMPS", True, SPEED_ACTIVE_ON,
     f"ปั๊มน้ำดิบ RWS2 1/2/4/5 · รอบ > {SPEED_ACTIVE_ON} = Active (1/2 เป็น % ~95 · 4/5 ~517 rpm)",
     "STOP_ONLY",
     [("1", "EQ_HVF1ASP_InsS", "HVF1ASP_InsS", "สถานีสูบน้ำดิบ 2 ปั๊ม 1"),
      ("2", "EQ_HVF2ASP_InsS", "HVF2ASP_InsS", "สถานีสูบน้ำดิบ 2 ปั๊ม 2"),
      ("4", "EQ_Pump4_FB_Speed", "Pump4_FB_Speed", "สถานีสูบน้ำดิบ 2 ปั๊ม 4"),
      ("5", "EQ_Pump5_FB_Speed", "Pump5_FB_Speed", "สถานีสูบน้ำดิบ 2 ปั๊ม 5")]),
]

for gcode, new, on, desc, _, members in GROUPS:
    eqs = {eq for _, eq, _, _ in members}
    for other in d["groups"]:   # an equipment may sit in only one group with active_on
        if other["code"] != gcode and other.get("active_on") is not None:
            clash = {m["equipment"] for m in other.get("members", [])} & eqs
            assert not clash, f"{clash} already in active group {other['code']}"
    for pos, eq, _, name in members:
        one(d["equipment"], eq)["name"] = name   # what is spoken / shown in {equipment_name}
    mem = [{"position": pos, "equipment": eq} for pos, eq, _, _ in members]
    if new:
        d["groups"] = [g for g in d["groups"] if g["code"] != gcode] + [{
            "code": gcode, "kind": "redundant", "aggregate": "count_active", "active_on": on,
            "swap_window_sec": 0, "description": desc, "members": mem}]
    else:
        g = one(d["groups"], gcode)
        assert {m["equipment"] for m in g["members"]} == eqs, f"{gcode}: members changed"
        g["active_on"] = on
        g["description"] = desc
        g["members"] = mem

for _, _, _, _, rs, members in GROUPS:
    for _, _, code, _ in members:
        p = one(d["params"], code)
        assert p.get("scope") == "equipment", code
        p["ruleset"] = rs
        p["sink"] = "ALARM_FEED"
        p["enabled"] = True

json.dump(d, open(sys.argv[2], "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(d["params"]), "params,", len(d["groups"]), "groups,", len(d["rulesets"]), "rulesets")
