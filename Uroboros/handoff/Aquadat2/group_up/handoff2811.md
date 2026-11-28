# Handoff 28 พ.ย. 2026 — connector box ประเมินตัวเอง (ไม่มีกฎ) + เปิดทุก tag + Alarm Monitor

ต่อจาก [handoff2611.md](handoff2611.md) (connector box ขั้น 1–8) และ [../../handoff2711.md](../../handoff2711.md) (cb.runner FAIL เมื่ออ่านไม่ได้)

## 1. อ่านก่อนเริ่ม (อ้างอิง ไม่เขียนซ้ำ)

| อะไร | ที่อยู่ |
|---|---|
| **ถาม-ตอบ config + สถานะบนเครื่องจริงรอบนี้ (ข้อ 0.1–0.5, 0b)** | `Uroboros/handoff/Aquadat2/09_plant_config_qa.md` |
| Design v2 / API contract | `Aquadat2/07_trigger_event_log_design.md`, `Aquadat2/08_cb_api_contract_bellbeast.md` (ยังไม่ได้อัปเดตเรื่อง ruleset optional / `default_then`) |
| โค้ดที่แก้รอบนี้ | ดู commit บน branch `Sapphire` ของทั้งสอง repo (หัวข้อ 2) |

## 2. ทำอะไรไปแล้ว (commit แล้ว ยังไม่ push)

**Uroboros** (`Sapphire`)
- `param.ruleset` เป็น optional + ช่องใหม่ `param.default_then` (รูปแบบ `rule.then` ไม่มี `retry`) = ผลเมื่อไม่มี ruleset หรือไม่มีกฎข้อไหนเข้า · param ไม่มีทั้งสองอย่าง → import ไม่ผ่าน · ของเดิมไม่เปลี่ยนพฤติกรรม
- DB: `cb_param.ruleset_id`, `ev_event.ruleset_id/ruleset_version` nullable + `cb_param.default_then_json` · migration rebuild ตาราง (`CbSchemaMigration` ใน `CbRegistry.cs`) เรียกจาก `EnsureSchema` ของ registry และ runtime
- `CbRuleEngine.Evaluate(rules, defaultThen, …)`, `CbChecker`, `/api/cb/rules/test` (`used_default_then`)
- `GET /api/cb/monitor` คืนรายละเอียดต่อ param: description, scope, group, detector, k, ruleset, signals (tag/unit/name + ค่าล่าสุด) — ใช้โดยหน้า Alarm Monitor
- test ใหม่ `Uroboros.Tests/CbOptionalRulesetTests.cs` + เพิ่มใน `CbApiTests` · ผล 498/498

**BellBeast** (`Sapphire`)
- `/AlarmMonitor`: ส่วน Connector box (ตารางทุก param/สัญญาณ, ค้นหา, ซ่อน param ที่ปิด, เหตุการณ์ล่าสุด, กราฟค่า + ±kσ + z, เลือกช่วง 1/4/12/24 ชม.) อยู่บน · ส่วน alarm engine เดิมอยู่ล่าง · `Pages/AlarmMonitor.cshtml`, `wwwroot/js/alarmmonitor.js`
- `cbadmin.js`: ตาราง param แสดง "ไม่มีกฎ", หน้าทดสอบกฎบอก default_then
- test 229/230 (`Process_Overwrites_Client_Supplied_Token_And_User` ล้มมาก่อนแล้ว)
- **ไม่ได้แตะ** `.claude/launch.json` ของ BellBeast ที่ถูกแก้ค้างตั้งแต่ 24 พ.ย. (ไม่ได้ commit)

## 3. สถานะบนเครื่องจริง (`Fullscale_V3`, 28 พ.ย. ~10:35)

- deploy ทั้งสองระบบแล้ว · backup `Fullscale_V3\_backup\before_optrs_20261128_091147` (มี data.db) · ไฟล์ที่ลง `_staging_cb_20261128\`
- registry rev `2b2cdda9` · **115 param เปิด** = ทุก tag ใน `latest.php` เป็น param ของตัวเอง (scope equipment, ไม่มีกฎ, `default_then`, sink `LOG_ONLY`) · param กลุ่มเดิม 7 ตัวปิด
- `AQ2_LATEST` เอา `accept_status` ออก (รับทุก status) · `min_q 192` คงไว้
- cb.runner OK ~640 ms/รอบ · 114 สัญญาณ SYNC · `P6_7P02B_SPEED (2)` ไม่มีค่า (q=4, duplicate) · ณ เวลาเขียนยังไม่มี event
- กราฟ cb อยู่ใน RAM (`CbMonitorBoard`, 1440 จุด/สัญญาณ) หายเมื่อรีสตาร์ท และค่า seed ไม่ถูกใส่กราฟ
- **ยังไม่ได้เห็นหน้า `/AlarmMonitor` จริง** (ต้อง login admin; ทดสอบด้วย harness + mock API เท่านั้น) — ตรวจว่า JS ใหม่ถูก serve และ proxy `/api/cb/monitor` ตอบ 200

## 4. สิ่งที่ต้องรู้

- user ต้องการ: box ประเมินตัวเองจาก 30 ค่าล่าสุดของสัญญาณ (fifo2 z-score) ก่อน · กฎ/SP = threshold ที่คนใส่ภายหลัง มีหรือไม่มีก็ได้ · ยังไม่ต้องคิดเรื่องกลุ่ม (A+B) · ทำงาน step นี้ให้แข็งแรงก่อนค่อยปรับ
- "input" ที่ user หมายถึง = กฎ/SP/ข้อมูลอื่น ไม่ใช่แหล่งค่าของสัญญาณ (AQ2 URL ใช้ต่อได้) · cb.runner ทำ FSNL/SYNC เอง
- Claude **หยุด** BellBeast/Uroboros ตรงไม่ได้ (โปรเซสรันแบบ admin, taskkill = Access denied) แต่เรียก `STOP_FULLSCALE.cmd` / `START_FULLSCALE_LOCALHOST.cmd` ผ่าน `Start-Process` ได้ (ทั้งสองระบบรีสตาร์ทพร้อมกัน)
- Uroboros port 8888 hard-code → รันตัวที่สองเพื่อทดสอบไม่ได้
- Python บนเครื่องเป็น Windows store python: ไฟล์ที่ python เขียนอาจเปลี่ยน line ending · DDL ใน `CbRuntime.cs` อาจเป็น CRLF ใน checkout (โค้ด migration รองรับแล้ว) · bash heredoc ยาว ๆ ที่มี python ฝังพังได้ → เขียนสคริปต์ลงไฟล์ก่อน
- พอร์ต 8765 ถูก Windows กัน (ใช้ 5174 แทนสำหรับ harness)
- กฎเดิม: ห้าม hard code tag/SP/กฎ/severity/ข้อความ · ไม่ commit จนกว่า user สั่ง · ตอบภาษาไทย

## 5. ค้าง / ถัดไป

1. ให้ user เปิด `http://localhost:443/AlarmMonitor` ดูของจริง แล้วแก้ตามที่เห็น
2. สังเกต event ช่วง shadow (log `[CB]`, `/api/cb/events`) · tag สถานะ `stuck`/`bad`/`unknown` อาจเตือนถี่ (σ ใกล้ 0) → พิจารณาปิดรายตัวหรือใช้ `sigma_floor`
3. กราฟ cb หลังรีสตาร์ท: เติมย้อนหลังจาก `ev_signal_window` (ยังไม่ทำ)
4. อัปเดต design 07 / API 08 เรื่อง ruleset optional + `default_then` + shape ใหม่ของ `/api/cb/monitor`
5. push branch `Sapphire` ทั้งสอง repo (ยังไม่ push) ถ้า user สั่ง
6. ค้างจาก handoff2611 หัวข้อ 5–6 (ถาม-ตอบรายระบบ A–F, OP ของ TPS, SP จริง, sink bellbeast, KPI) — รอ user ยืนยันว่ายังต้องการหลัง step นี้แข็งแรง

## 6. Suggested skills

- `run` — เปิดแอป/หน้าเว็บตรวจผล (ระวัง login admin: ให้ user login ใน browser pane เอง)
- `code-review` (low/medium) — รีวิว commit รอบนี้ก่อน push
- `grill-me` — ถ้ากลับไปถาม-ตอบ config รายระบบ (handoff2611 หัวข้อ 5)
- `handoff:handoff` — ปิด session
