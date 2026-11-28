"""live registry export -> + CWS2_Turbine / CWS2_Scraper speed-state alarms (alarm_feed).
usage: python -I cb_group_cws2.py in.json out.json   (needs ALARM_FEED sink from cb_group_cds1.py)

spec (user 28 พ.ย. 2026):
  Active = รอบ >= 50 (ต่ำกว่า 50 = Deactive) · เช็กเมื่อ fifo2 จับการเปลี่ยนแปลงได้
  Active -> Deactive         : "Turbine 3A หยุดทำงาน"
  Active -> ยัง Active        : "Turbine 3A มีการเปลี่ยนแปลงความเร็วรอบ"
  Deactive -> * (ไม่ได้ Active ก่อน): ไม่ดัง (default_then ของ param = log)
  Scraper 4A/4B ใช้กฎเดียวกัน คำว่า Turbine -> Scraper
"""
import json, sys

d = json.load(open(sys.argv[1], encoding="utf-8"))
ACTIVE_ON = 50

def one(lst, code):
    m = [x for x in lst if x["code"] == code]
    assert len(m) == 1, code
    return m[0]

assert any(s["code"] == "ALARM_FEED" for s in d["sinks"]), "run cb_group_cds1.py first (ALARM_FEED sink)"

# (group, kind word, [(position, equipment, param)])
GROUPS = [
    ("CWS2_Turbine", "Turbine", [("3A", "EQ_RE_CF1_SpdS", "RE_CF1_SpdS"),
                                 ("3B", "EQ_RE_CF2_SpdS", "RE_CF2_SpdS"),
                                 ("4A", "EQ_4_3MOD01A_Spd", "T4_3MOD01A_Spd"),
                                 ("4B", "EQ_4_3MOD01B_Spd", "T4_3MOD01B_Spd")]),
    ("CWS2_Scraper", "Scraper", [("4A", "EQ_4_3MOD02A_Spd", "T4_3MOD02A_Spd"),
                                 ("4B", "EQ_4_3MOD02B_Spd", "T4_3MOD02B_Spd")]),
]

for gcode, word, members in GROUPS:
    for pos, eq, _ in members:
        one(d["equipment"], eq)["name"] = f"{word} {pos}"   # what is spoken / shown in {equipment_name}
    # an equipment may sit in only one group with active_on
    for g in d["groups"]:
        if g["code"] != gcode and g.get("active_on") is not None:
            clash = {m["equipment"] for m in g.get("members", [])} & {eq for _, eq, _ in members}
            assert not clash, f"{clash} already in active group {g['code']}"
    d["groups"] = [g for g in d["groups"] if g["code"] != gcode] + [{
        "code": gcode, "kind": "redundant", "aggregate": "sum", "active_on": ACTIVE_ON, "swap_window_sec": 0,
        "description": f"รอบ {word} " + "/".join(p for p, _, _ in members) + f" (CWS2) · รอบ ≥ {ACTIVE_ON} = Active",
        "members": [{"position": pos, "equipment": eq} for pos, eq, _ in members]}]

def then(status, sev, text, clip):
    return {"status": status, "severity": sev, "title": "{equipment_name} " + text,
            "playlist": ["s_{group}_{position}", clip], "case": "none"}

rs = {"code": "SPEED_STATE", "version": 1,
      "description": "รอบอุปกรณ์รายตัว (Turbine/Scraper): Active = ค่า ≥ active_on ของกลุ่ม · เช็กเมื่อ fifo2 จับการเปลี่ยนแปลงได้ · ไม่ได้ Active ก่อน = ไม่ดัง",
      "rules": [
          {"ord": 1, "code": "STOPPED", "when": {"was_active": True, "is_active": False}, "enabled": True,
           "then": then("stopped", "critical", "หยุดทำงาน", "s_pump_stopped"), "description": "Active → Deactive"},
          {"ord": 2, "code": "SPEED", "when": {"was_active": True, "is_active": True}, "enabled": True,
           "then": then("speed_changed", "warning", "มีการเปลี่ยนแปลงความเร็วรอบ", "s_speed_changed"),
           "description": "Active และยัง Active"},
      ]}
d["rulesets"] = [r for r in d["rulesets"] if r["code"] != "SPEED_STATE"] + [rs]

for _, _, members in GROUPS:
    for _, _, code in members:
        p = one(d["params"], code)
        p["ruleset"] = "SPEED_STATE"
        p["sink"] = "ALARM_FEED"
        p["enabled"] = True

json.dump(d, open(sys.argv[2], "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(d["params"]), "params,", len(d["groups"]), "groups,", len(d["rulesets"]), "rulesets")
