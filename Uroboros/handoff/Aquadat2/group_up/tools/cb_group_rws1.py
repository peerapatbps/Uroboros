"""live registry export -> + RWS1 ระบบผลิตเฟส 1/2 (flow สาย A/B) + รอบปั๊มน้ำดิบ 1A/1B/1C (alarm_feed).
usage: python -I cb_group_rws1.py in.json out.json   (needs ALARM_FEED sink from cb_group_cds1.py)

spec (user 28 พ.ย. 2026):
  ระบบผลิตเฟส 1 = flow สาย A (RW_2FT01A_AI01) · เฟส 2 = สาย B (RW_2FT01B_AI01)
    Active = flow > 0.5 (AQ2 ส่ง m3/s; box เก็บ ×3600 = m3/h → active_on 1800) · ต่ำกว่า = Deactive
    Active -> Deactive  : "หยุดการทำงานระบบผลิตเฟส 1"
    Active -> ยัง Active : "กำลังการระบบผลิตเฟส 1 มีการเปลี่ยนแปลง"
  รอบปั๊มน้ำดิบ 1A/1B/1C = RW_1P01A/B/C_Spd_AI01
    Active = รอบ > 100 · ต่ำกว่า = Deactive
    Active -> Deactive  : "สถานีสูบน้ำดิบ 1 ปั๊ม 1A หยุดทำงาน"   (กรณีอื่นไม่ดัง)
  ไม่ได้ Active ก่อน = ไม่ดัง (default_then ของ param = log)
  ใช้กลุ่มเดิม RW1_LINES / RW1_PUMPS (param RW1_flow / RW1_pumps ที่ปิดอยู่อ้างถึง) · เปลี่ยน position เป็น 1/2 และ 1A/1B/1C
"""
import json, sys

d = json.load(open(sys.argv[1], encoding="utf-8"))
FLOW_ACTIVE_ON = 0.5 * 3600   # 0.5 m3/s in the signal's scaled unit (m3/h)
SPEED_ACTIVE_ON = 100

def one(lst, code):
    m = [x for x in lst if x["code"] == code]
    assert len(m) == 1, code
    return m[0]

assert any(s["code"] == "ALARM_FEED" for s in d["sinks"]), "run cb_group_cds1.py first (ALARM_FEED sink)"
for sig in ("RW1A_flow_pv", "RW1B_flow_pv"):
    assert one(d["signals"], sig).get("scale") == 3600, f"{sig}: scale changed, re-check FLOW_ACTIVE_ON"

# (group, active_on, description, ruleset, [(position, equipment, param, name)])
GROUPS = [
    ("RW1_LINES", FLOW_ACTIVE_ON,
     f"RWS1 ระบบผลิตเฟส 1 (สาย A) / เฟส 2 (สาย B) · flow > 0.5 m³/s (= {FLOW_ACTIVE_ON:g} m³/h) = Active",
     "PHASE_STATE",
     [("1", "RW1_LINE_A", "RW1A_flow", "ระบบผลิตเฟส 1"),
      ("2", "RW1_LINE_B", "RW1B_flow", "ระบบผลิตเฟส 2")]),
    ("RW1_PUMPS", SPEED_ACTIVE_ON,
     f"ปั๊มน้ำดิบ RWS1 1A/1B/1C · รอบ > {SPEED_ACTIVE_ON} = Active (ทำงาน ~550-750 · หยุด ~0)",
     "STOP_ONLY",
     [("1A", "RW1_P1", "RW_1P01A_Spd_AI01", "สถานีสูบน้ำดิบ 1 ปั๊ม 1A"),
      ("1B", "RW1_P2", "RW_1P01B_Spd_AI01", "สถานีสูบน้ำดิบ 1 ปั๊ม 1B"),
      ("1C", "RW1_P3", "RW_1P01C_Spd_AI01", "สถานีสูบน้ำดิบ 1 ปั๊ม 1C")]),
]

for gcode, on, desc, _, members in GROUPS:
    g = one(d["groups"], gcode)
    eqs = {eq for _, eq, _, _ in members}
    assert {m["equipment"] for m in g["members"]} == eqs, f"{gcode}: members changed"
    for other in d["groups"]:   # an equipment may sit in only one group with active_on
        if other["code"] != gcode and other.get("active_on") is not None:
            clash = {m["equipment"] for m in other.get("members", [])} & eqs
            assert not clash, f"{clash} already in active group {other['code']}"
    for pos, eq, _, name in members:
        one(d["equipment"], eq)["name"] = name   # what is spoken / shown in {equipment_name}
    g["active_on"] = on
    g["description"] = desc
    g["members"] = [{"position": pos, "equipment": eq} for pos, eq, _, _ in members]

def then(status, sev, title, playlist):
    return {"status": status, "severity": sev, "title": title, "playlist": playlist, "case": "none"}

RULESETS = [
    {"code": "PHASE_STATE", "version": 1,
     "description": "ระบบผลิต (flow รายสาย): Active = ค่า ≥ active_on ของกลุ่ม · เช็กเมื่อ fifo2 จับการเปลี่ยนแปลงได้ · ไม่ได้ Active ก่อน = ไม่ดัง",
     "rules": [
         {"ord": 1, "code": "STOPPED", "when": {"was_active": True, "is_active": False}, "enabled": True,
          "then": then("stopped", "critical", "หยุดการทำงาน{equipment_name}",
                       ["s_stop_operation", "s_{group}_{position}"]),
          "description": "Active → Deactive"},
         {"ord": 2, "code": "CHANGED", "when": {"was_active": True, "is_active": True}, "enabled": True,
          "then": then("changed", "warning", "กำลังการ{equipment_name} มีการเปลี่ยนแปลง",
                       ["s_capacity_of", "s_{group}_{position}", "s_changed"]),
          "description": "Active และยัง Active"},
     ]},
    {"code": "STOP_ONLY", "version": 1,
     "description": "อุปกรณ์รายตัว: ดังเฉพาะ Active → Deactive (ค่า < active_on ของกลุ่ม) · กรณีอื่นไม่ดัง",
     "rules": [
         {"ord": 1, "code": "STOPPED", "when": {"was_active": True, "is_active": False}, "enabled": True,
          "then": then("stopped", "critical", "{equipment_name} หยุดทำงาน",
                       ["s_{group}_{position}", "s_pump_stopped"]),
          "description": "Active → Deactive"},
     ]},
]
codes = {r["code"] for r in RULESETS}
d["rulesets"] = [r for r in d["rulesets"] if r["code"] not in codes] + RULESETS

for _, _, _, rs, members in GROUPS:
    for _, _, code, _ in members:
        p = one(d["params"], code)
        assert p.get("scope") == "equipment", code
        p["ruleset"] = rs
        p["sink"] = "ALARM_FEED"
        p["enabled"] = True

json.dump(d, open(sys.argv[2], "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(d["params"]), "params,", len(d["groups"]), "groups,", len(d["rulesets"]), "rulesets")
