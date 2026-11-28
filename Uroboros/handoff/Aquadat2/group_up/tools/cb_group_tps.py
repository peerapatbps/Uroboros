"""live registry export -> + TPS อัตราไหลสูบส่งรวม + วาล์วปั๊มสูบส่ง TR1-4 + เคส Deactive -> Active (เริ่มทำงาน).
usage: python -I cb_group_tps.py in.json out.json
       (needs ALARM_FEED + PUMP_STATE / SPEED_STATE / STOP_ONLY from cb_group_cds1 / cws2 / rws1 / rws2)

spec (user 28 พ.ย. 2026):
  TPS อัตราไหลสูบส่งรวม (T2_7FT01_PV, m3/h, ~45,600) · Active = flow > 5000
    Active -> Deactive  : "หยุดการทำงานสถานีสูบส่ง"                 (critical)
    Active -> ยัง Active : "สถานีสูบส่งมีการเปลี่ยนแปลงอัตราการไหล"    (warning)
  วาล์วปั๊มสูบส่ง 1-4 (T2_7MV02A_PV, T2_7MV02B_PV, T3_7MV02C_PV, TPS1_P4_rDV4_POS_FB) · Active = %วาล์ว > 50
    Active -> Deactive  : "ปั๊ม TR1 หยุดทำงาน"   (critical)
    Deactive -> Active  : "ปั๊ม TR1 เริ่มทำงาน"  (info)   · Active -> Active ไม่ดัง
  เพิ่ม Deactive -> Active = "{ชื่อ} เริ่มทำงาน" (info) ให้:
    RWS1 ปั๊ม 1A/1B/1C, RWS2 ปั๊ม 1/2/4/5   -> ruleset ใหม่ ON_OFF (STOPPED + STARTED) แทน STOP_ONLY
    CWS2 Turbine / Scraper                   -> SPEED_STATE + STARTED
    CDS1 PAC A/B/C                           -> PUMP_STATE มี STARTED อยู่แล้ว (ตรวจเท่านั้น)
"""
import json, sys

d = json.load(open(sys.argv[1], encoding="utf-8"))
FLOW_ACTIVE_ON = 5000
VALVE_ACTIVE_ON = 50

def one(lst, code):
    m = [x for x in lst if x["code"] == code]
    assert len(m) == 1, code
    return m[0]

def then(status, sev, title, playlist):
    return {"status": status, "severity": sev, "title": title, "playlist": playlist, "case": "none"}

assert any(s["code"] == "ALARM_FEED" for s in d["sinks"]), "run cb_group_cds1.py first (ALARM_FEED sink)"
assert one(d["signals"], "TPS_flow_pv").get("scale", 1) == 1, "TPS_flow_pv: scale changed, re-check FLOW_ACTIVE_ON"

STOPPED = {"ord": 1, "code": "STOPPED", "when": {"was_active": True, "is_active": False}, "enabled": True,
           "then": then("stopped", "critical", "{equipment_name} หยุดทำงาน",
                        ["s_{group}_{position}", "s_pump_stopped"]),
           "description": "Active → Deactive"}

def started(ord_):
    return {"ord": ord_, "code": "STARTED", "when": {"was_active": False, "is_active": True}, "enabled": True,
            "then": then("started", "info", "{equipment_name} เริ่มทำงาน",
                         ["s_{group}_{position}", "s_pump_started"]),
            "description": "Deactive → Active"}

# --- rulesets -------------------------------------------------------------------------------------
new_rs = [
    {"code": "ON_OFF", "version": 1,
     "description": "อุปกรณ์รายตัว: ดังเมื่อ Active → Deactive (หยุดทำงาน) และ Deactive → Active (เริ่มทำงาน) · Active → Active ไม่ดัง",
     "rules": [STOPPED, started(2)]},
    {"code": "FLOW_STATE", "version": 1,
     "description": "อัตราไหลรวมของสถานี: Active = ค่า ≥ active_on ของกลุ่ม · หยุด / เปลี่ยนอัตราการไหล · ไม่ได้ Active ก่อน = ไม่ดัง",
     "rules": [
         {"ord": 1, "code": "STOPPED", "when": {"was_active": True, "is_active": False}, "enabled": True,
          "then": then("stopped", "critical", "หยุดการทำงาน{equipment_name}",
                       ["s_stop_operation", "s_{group}_{position}"]),
          "description": "Active → Deactive"},
         {"ord": 2, "code": "CHANGED", "when": {"was_active": True, "is_active": True}, "enabled": True,
          "then": then("changed", "warning", "{equipment_name}มีการเปลี่ยนแปลงอัตราการไหล",
                       ["s_{group}_{position}", "s_flow_changed"]),
          "description": "Active และยัง Active"},
     ]},
]
codes = {r["code"] for r in new_rs}
d["rulesets"] = [r for r in d["rulesets"] if r["code"] not in codes] + new_rs

speed = one(d["rulesets"], "SPEED_STATE")
if not any(r["code"] == "STARTED" for r in speed["rules"]):
    speed["rules"].append(started(max(r["ord"] for r in speed["rules"]) + 1))
    speed["version"] = speed.get("version", 1) + 1
    speed["description"] = (speed.get("description") or "").rstrip() + " · Deactive → Active = เริ่มทำงาน"
assert any(r["code"] == "STARTED" and r["when"] == {"was_active": False, "is_active": True}
           for r in one(d["rulesets"], "PUMP_STATE")["rules"]), "PUMP_STATE lost STARTED"

# --- groups ---------------------------------------------------------------------------------------
# (group, new?, active_on, description, ruleset, [(position, equipment, param, name)])
GROUPS = [
    ("TPS_FLOW", True, FLOW_ACTIVE_ON,
     f"TPS อัตราไหลสูบส่งรวม · flow > {FLOW_ACTIVE_ON} m³/h = Active (ปกติ ~45,000)",
     "FLOW_STATE",
     [("main", "TPS_MAIN", "T2_7FT01_PV", "สถานีสูบส่ง")]),
    ("TPS_VALVES", False, VALVE_ACTIVE_ON,
     f"วาล์วปั๊มสูบส่ง TR1-4 · %วาล์ว > {VALVE_ACTIVE_ON} = Active · ทุกคืน ~00:00 ปิด 2 ใน 3 ตัวแรก เปิดตัว 4 · กลับ ~06:00",
     "ON_OFF",
     [("1", "TPS_V1", "T2_7MV02A_PV", "ปั๊ม TR1"),
      ("2", "TPS_V2", "T2_7MV02B_PV", "ปั๊ม TR2"),
      ("3", "TPS_V3", "T3_7MV02C_PV", "ปั๊ม TR3"),
      ("4", "TPS_V4", "TPS1_P4_rDV4_POS_FB", "ปั๊ม TR4")]),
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

def wire(code, rs):
    p = one(d["params"], code)
    assert p.get("scope") == "equipment", code
    p["ruleset"] = rs
    p["sink"] = "ALARM_FEED"
    p["enabled"] = True

for _, _, _, _, rs, members in GROUPS:
    for _, _, code, _ in members:
        wire(code, rs)

# RWS1 / RWS2 pumps: STOP_ONLY -> ON_OFF (STOP_ONLY kept in the registry, unused)
for code in ("RW_1P01A_Spd_AI01", "RW_1P01B_Spd_AI01", "RW_1P01C_Spd_AI01",
             "HVF1ASP_InsS", "HVF2ASP_InsS", "Pump4_FB_Speed", "Pump5_FB_Speed"):
    assert one(d["params"], code)["ruleset"] in ("STOP_ONLY", "ON_OFF"), code
    wire(code, "ON_OFF")

json.dump(d, open(sys.argv[2], "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(d["params"]), "params,", len(d["groups"]), "groups,", len(d["rulesets"]), "rulesets")
