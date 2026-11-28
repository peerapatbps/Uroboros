"""live registry export -> + CDS1_PACl / CDS1_Alum pump-state alarms (alarm_feed). usage: python -I cb_cds1.py in.json out.json"""
import json, sys

d = json.load(open(sys.argv[1], encoding="utf-8"))

def one(lst, code):
    m = [x for x in lst if x["code"] == code]
    assert len(m) == 1, code
    return m[0]

# slot type + sink
if not any(s["code"] == "alarm_feed" for s in d["slot_types"]):
    d["slot_types"].append({"code": "alarm_feed", "kind": "sink", "schema_file": "alarm_feed.schema.json",
                            "description": "verdict ที่มี title/playlist → alarm feed (IoT room, device, MHxView) ผ่าน payload ของ alarm.eval"})
if not any(s["code"] == "ALARM_FEED" for s in d["sinks"]):
    d["sinks"].append({"code": "ALARM_FEED", "slot_type": "alarm_feed", "params": {"zone": "", "hold_sec": 900, "repeat": 2},
                       "description": "alarm เข้า IoT room / device · ค้าง 15 นาที"})

# equipment names = what is spoken / shown
for x in "ABC":
    one(d["equipment"], "PAC_P" + x)["name"] = "ปั๊มแพ็ค " + x
for i, x in enumerate("ABC", 1):
    e = one(d["equipment"], f"EQ_CHE1_8P01{x}_PV_AI01")
    e["name"] = f"ปั๊มสารส้ม {i}"
    e["kind"] = "pump"

# groups: the old PAC sample group (active_on 5) becomes CDS1_PACl (active_on 1) so a pump is in one active group
g = one(d["groups"], "CHEM_DOSE_1")
g["code"] = "CDS1_PACl"
g["active_on"] = 1
g["description"] = "ปั๊ม PACl A/B/C (CDS1) · stroke ≥ 1 = Active"
for p in d["params"]:
    if p.get("group") == "CHEM_DOSE_1":
        p["group"] = "CDS1_PACl"
if not any(x["code"] == "CDS1_Alum" for x in d["groups"]):
    d["groups"].append({"code": "CDS1_Alum", "kind": "redundant", "aggregate": "sum", "active_on": 1, "swap_window_sec": 0,
                        "description": "ปั๊มสารส้ม 1/2/3 (CDS1) · stroke ≥ 1 = Active · ปิดไว้จนตรวจค่า API กับหน้างาน",
                        "members": [{"position": str(i), "equipment": f"EQ_CHE1_8P01{x}_PV_AI01"} for i, x in enumerate("ABC", 1)]})

# ruleset
def then(status, sev, text, clip, **kw):
    t = {"status": status, "severity": sev, "title": "{equipment_name} " + text,
         "playlist": ["s_{group}_{position}", clip], "case": "none"}
    t.update(kw)
    return t

rs = {"code": "PUMP_STATE", "version": 1,
      "description": "ปั๊มสารเคมีรายตัว: Active = ค่า ≥ active_on ของกลุ่ม · เช็กเมื่อ fifo2 จับการเปลี่ยนแปลงได้",
      "rules": [
          {"ord": 1, "code": "STOPPED", "when": {"was_active": True, "is_active": False}, "enabled": True,
           "then": then("stopped", "critical", "หยุดทำงาน", "s_pump_stopped"), "description": "Active → Deactive"},
          {"ord": 2, "code": "STROKE", "when": {"was_active": True, "is_active": True}, "enabled": True,
           "then": then("stroke_changed", "warning", "มีการเปลี่ยนแปลง % stroke", "s_stroke_changed"), "description": "Active และยัง Active"},
          {"ord": 3, "code": "STARTED", "when": {"was_active": False, "is_active": True}, "enabled": True,
           "then": then("started", "info", "เริ่มทำงาน", "s_pump_started"), "description": "Deactive → Active"},
      ]}
d["rulesets"] = [r for r in d["rulesets"] if r["code"] != "PUMP_STATE"] + [rs]

# params
for code, enabled in [("Lime_22P03A_Scale", True), ("Lime_22P03B_Scale", True), ("Lime_22P03C_Scale", True),
                      ("CHE1_8P01A_PV_AI01", False), ("CHE1_8P01B_PV_AI01", False), ("CHE1_8P01C_PV_AI01", False)]:
    p = one(d["params"], code)
    p["ruleset"] = "PUMP_STATE"
    p["sink"] = "ALARM_FEED"
    p["enabled"] = enabled
    if not enabled:
        p["description"] = (p.get("description") or "") + " · ปิดไว้: ค่าใน API ไม่ตรงหน้างาน ต้องตรวจก่อน"

json.dump(d, open(sys.argv[2], "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(d["params"]), "params")
