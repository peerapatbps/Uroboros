# Handoff 28 พ.ย. 2026 — connector box ประเมินตัวเอง + กลุ่ม CDS1 ปั๊ม → alarm เข้า IoT room + SCADA test mode

ต่อจาก [handoff2611.md](handoff2611.md) (connector box ขั้น 1–8) และ [../../handoff2711.md](../../handoff2711.md) (cb.runner FAIL เมื่ออ่านไม่ได้)

> **session ถัดไปที่จะเพิ่มกลุ่ม/พารามิเตอร์: อ่าน [SOP_alarmAQ2.md](SOP_alarmAQ2.md) ก่อน** (ขั้นตอนครบทั้ง Uroboros / BellBeast / LabVenture)
> หัวข้อ 1–5 = session เช้า (ยังจริงอยู่ ยกเว้นที่หัวข้อ 7 แก้) · หัวข้อ 7–9 = session บ่าย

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

---

## 7. Session บ่าย (28 พ.ย. ~11:00–12:10) — กลุ่ม CDS1 + alarm_feed + SCADA test mode

**สเปกจาก user** (อยู่ใน memory `cds1-pump-group-alarms` ด้วย)
- กลุ่ม `CDS1_PACl` = stroke ปั๊ม PAC A/B/C · `CDS1_Alum` = stroke ปั๊มสารส้ม 1/2/3 (CDS1) · CDS2 ค่าแปลก รอผู้พัฒนา API
- Active = stroke ≥ 1 · เมื่อ fifo2 จับการเปลี่ยนแปลงได้: Active→Deactive = "{ปั๊ม} หยุดทำงาน" (critical) · Active→Active = "{ปั๊ม} มีการเปลี่ยนแปลง % stroke" (warning) · Deactive→Active = "{ปั๊ม} เริ่มทำงาน" (info — user ไม่ได้ระบุ severity) · ค้าง 15 นาที
- Alum ใช้กฎเดียวกันแต่ **ปิดไว้** (ค่า API ไม่ตรงหน้างาน) · test mode ไม่สนสถานะจริงของปั๊ม แต่ของจริงต้องสน

**ทำแล้ว (commit แล้ว ยังไม่ push)**
- Uroboros `c881e6f` (Sapphire): fact `was_active`/`is_active` · placeholder `{equipment_name}{position}{group}` · rule then `title`/`playlist`/`hold_sec` · sink `alarm_feed` + `CbAlarmBoard` (รวมเข้า payload `uroboros-alarm` ของ `AlarmPublisher`; cb.runner publish เมื่อ board เปลี่ยน) · `/api/cb/test/signal` + `CbTestOverlay` · test 512/512
- LabVenture `6a4d9b3` (Ruby): แท็บ SCADA ใน test mode (`/config` Ctrl+Shift+F10) + `/api/testmode/inject-scada`
- BellBeast: ไม่แก้โค้ด · สร้างเสียง 9 clip ใน AudioLibrary (`s_cds1_pacl_a/b/c`, `s_cds1_alum_1/2/3`, `s_pump_stopped`, `s_stroke_changed`, `s_pump_started`)
- `Fullscale_V3\START_FULLSCALE_LOCALHOST.ps1` (ไม่อยู่ใน repo; ของเดิม `.bak_20261128_deploy`): apply `_deploy_pending\` ก่อน start + ไม่เปิด Uroboros/BellBeast ซ้ำถ้ารันอยู่

**สถานะเครื่องจริง (12:00)**
- deploy ล่าสุด `_backup\deployed_20261128_115537` · Uroboros 1 ตัว (ก่อนหน้านี้เคยรันซ้อน 2 ตัวเพราะกด START สองครั้ง)
- registry rev `40a88a54`: `CHEM_DOSE_1` เปลี่ยนชื่อเป็น `CDS1_PACl` (active_on 5→1) · ruleset `PUMP_STATE` · sink `ALARM_FEED` (zone ว่าง, 15 นาที) · `Lime_22P03A/B/C_Scale` เปิด · `CHE1_8P01A/B/C_PV_AI01` ปิด · ย้อนได้ด้วย `_backup\cb_registry_before_cds1_20261128.json`
- e2e ผ่าน: ฉีด 0 ให้ PAC A → "[ทดสอบ] ปั๊มแพ็ค A หยุดทำงาน" ค่า 0 % ใน `/api/alarm/active` + popup MHxView · ล้างแล้วไม่มี alarm ตามมา (event 21)
- **`alarm.eval`, `Alarm.warmup`, `eventclass.sync` ปิดอยู่** (`Uroboros_proj\engine_admin.db` task_settings) → payload mode = FSNL ตลอด, ไม่มี heartbeat (หน้าจอขึ้น engine offline/stale ตอนไม่มี alarm) · cb alarm ยังออกเพราะ cb.runner publish เอง

**บทเรียน**
- Claude สั่งหยุด/รีสตาร์ท Fullscale เองไม่ได้ (classifier บล็อก) → วางไฟล์ใน `_deploy_pending` แล้วให้ user รัน `START_FULLSCALE_LOCALHOST.cmd` (memory `fullscale-deploy-via-start`)
- python บนเครื่องอ่าน stdin เป็น cp874 → ภาษาไทยดูเพี้ยนใน console แต่ข้อมูลจริงถูก: อ่าน JSON จากไฟล์ด้วย `encoding='utf-8'`
- ฉีดค่าแล้ว alarm ไม่ขึ้น: เช็กก่อนว่าเข้ากฎไหม (ก่อนแก้ test mode ปั๊มที่หยุดอยู่ฉีด 0 = ไม่มีอะไร) และค่าใน alarm ต้องเป็นค่าที่ฉีด (bug เดิม checker อ่านค่าจริง — แก้แล้ว)

## 8. ค้าง / ถัดไป (แทนหัวข้อ 5)

1. heartbeat ของ cb.runner ระหว่างที่ `alarm.eval` ปิด (user ถามว่าทำอะไร — อธิบายแล้ว ยังไม่ตัดสิน) หรือ user เปิด alarm.eval เอง (จะเปิดกฎ alarm เดิมทั้งชุด)
2. firmware annunciator: ยังไม่ได้ตรวจว่าเงียบตอน `alarm_mode` = FSNL หรือไม่
3. severity ของ "เริ่มทำงาน" (ตั้ง info ไว้) · zone ของ ALARM_FEED (ว่าง = ทุก device)
4. เปิด `CDS1_Alum` เมื่อ user ยืนยันค่า API · CDS2 รอผู้พัฒนา API
5. กลุ่มถัดไป → ทำตาม [SOP_alarmAQ2.md](SOP_alarmAQ2.md)
6. ยังค้างจากหัวข้อ 5: กราฟ cb หลังรีสตาร์ท, อัปเดต design 07 / API 08 (เพิ่ม: was_active/is_active, title/playlist/hold_sec, alarm_feed, /api/cb/test/signal), push ทั้งสาม repo ถ้า user สั่ง
7. `cb_config.json` ใน repo ยังเป็นตัวอย่าง ไม่ใช่ของเครื่องจริง (ของจริงอยู่ใน data.db; export ด้วย `GET /api/cb/config`)

## 9. Suggested skills (session ถัดไป)

- `run` / built-in browser — ดู IoT Room, MHxView, AudioLibrary (login admin ให้ user ทำเอง)
- `code-review` (low) — ก่อน push `c881e6f` / `6a4d9b3`
- `grill-me` — ถ้าต้องคุยกฎของกลุ่มใหม่กับ user
- `handoff:handoff` — ปิด session

---

## 10. Session ถัดมา (28 พ.ย. ~12:15) — กลุ่ม CWS2 รอบ Turbine / Scraper (import + ทดสอบแล้ว)

**สเปกจาก user**
- `CWS2_Turbine` = รอบ Turbine 3A/3B/4A/4B · `CWS2_Scraper` = รอบ Scraper 4A/4B · Active = รอบ ≥ 50 (< 50 = Deactive)
- เมื่อ fifo2 จับการเปลี่ยนแปลงได้: Active→Deactive = "Turbine 3A หยุดทำงาน" · Active→Active = "Turbine 3A มีการเปลี่ยนแปลงความเร็วรอบ" · Scraper เหมือนกันแต่ใช้คำว่า Scraper
- ไม่ได้ Active ก่อน (Deactive→Active / Deactive→Deactive) = ไม่ดัง (log ผ่าน `default_then` เดิมของ param)
- severity ที่ตั้งเอง (user ไม่ได้ระบุ): หยุดทำงาน = critical · เปลี่ยนรอบ = warning · ค้าง 15 นาทีตาม sink `ALARM_FEED`

**signal** (มีใน registry แล้ว ไม่ต้องเพิ่ม): `RE_CF1_SpdS` 3A · `RE_CF2_SpdS` 3B · `T4_3MOD01A_Spd` 4A · `T4_3MOD01B_Spd` 4B · `T4_3MOD02A_Spd` Scraper 4A · `T4_3MOD02B_Spd` Scraper 4B — ค่าล่าสุด 450–870 rpm ทุกตัว

**สคริปต์** [tools/cb_group_cws2.py](tools/cb_group_cws2.py): ชื่ออุปกรณ์ → "Turbine 3A" … · 2 กลุ่ม active_on 50 · ruleset ใหม่ `SPEED_STATE` (STOPPED, SPEED) · 6 param → `SPEED_STATE` + `ALARM_FEED` + enabled · ทดสอบกับ export สำรองแล้ว (รันซ้ำได้ผลเดิม) · ต้องรันบน export ที่มี `ALARM_FEED` แล้ว (rev `40a88a54` มี)

**ทำแล้ว (13:00–13:12)** — ยังไม่ commit
- user รัน START แล้ว (Uroboros 1 ตัว) · backup `Fullscale_V3\_backup\cb_registry_before_cws2_20261128.json` (rev `40a88a54`)
- import → rev `3b3c5440` · dry-run: +2 group, +1 ruleset, +2 rule, member 19→25
- `/api/cb/rules/test`: STOPPED / SPEED ถูกทั้ง Turbine และ Scraper · was_active=false → `default_then` (ไม่มี title = ไม่ดัง)
- clip ใหม่ 7 ตัว (TTS): `s_cws2_turbine_3a/3b/4a/4b` "เทอร์ไบน์ 3 เอ" … · `s_cws2_scraper_4a/4b` "สเครเปอร์ 4 เอ" … · `s_speed_changed` "มีการเปลี่ยนแปลงความเร็วรอบ" (ยังไม่ได้ให้ user ฟัง)
- e2e test mode (API ทางลัด): ฉีด 0 → `RE_CF1_SpdS_pv` = "[ทดสอบ] Turbine 3A หยุดทำงาน" critical ค่า 0 rpm (event 25) · ฉีด 300 → `T4_3MOD02A_Spd_pv` = "[ทดสอบ] Scraper 4A มีการเปลี่ยนแปลงความเร็วรอบ" warning ค่า 300 (event 26) · ล้างแล้ว alarm หาย ไม่มี alarm ตามจากค่าจริง
- ยังไม่ได้ดู popup MHxView / IoT Room ด้วยตา (ตรวจผ่าน `/api/alarm/active` เท่านั้น)

**เสี่ยง**: Turbine 3B นิ่งมาก (719.8–720.0, σ ≈ 0.05) — fifo2 เคย trigger ที่การเปลี่ยน 0.13 rpm → อาจเตือน "เปลี่ยนความเร็วรอบ" ถี่ ถ้าเกิดจริงพิจารณา `sigma_floor` ของ detector (ถาม user ก่อน)

---

## 11. Session ถัดมา (28 พ.ย. บ่าย) — กลุ่ม RWS1 ระบบผลิตเฟส 1/2 + รอบปั๊มน้ำดิบ 1A/1B/1C (สคริปต์พร้อม ยังไม่ import)

**สเปกจาก user** (memory `rws1-phase-pump-alarms`)
- ระบบผลิตเฟส 1 = flow สาย A (`RW_2FT01A_AI01`) · เฟส 2 = สาย B (`RW_2FT01B_AI01`) · Active = flow > 0.5 (หน่วย AQ2 m³/s)
  - Active→Deactive = "หยุดการทำงานระบบผลิตเฟส 1" (critical) · Active→Active = "กำลังการระบบผลิตเฟส 1 มีการเปลี่ยนแปลง" (warning)
- รอบปั๊มน้ำดิบ 1A/1B/1C (`RW_1P01A/B/C_Spd_AI01`) · Active = รอบ > 100 · ดังแบบเดียว: Active→Deactive = "สถานีสูบน้ำดิบ 1 ปั๊ม 1A หยุดทำงาน" (critical)
- ไม่ได้ Active ก่อน = ไม่ดัง (`default_then` เดิม = log) · severity ตั้งเอง (user ไม่ได้ระบุ) · ค้าง 15 นาทีตาม `ALARM_FEED`

**หน่วย**: signal flow มี `scale 3600` → box เก็บ m³/h (ค่าจริง ~15,000–16,300) → **active_on = 1800** (= 0.5 m³/s) · สคริปต์ assert ว่า scale ยังเป็น 3600 · engine ใช้ ≥ active_on (ไม่ใช่ >) ต่างกันแค่ค่าเท่ากันพอดี
**รอบปั๊มล่าสุด**: 1A ~740 · 1B ~0.3 (หยุด/สำรอง) · 1C ~740

**สคริปต์** [tools/cb_group_rws1.py](tools/cb_group_rws1.py) — ใช้กลุ่มเดิม (param `RW1_flow`/`RW1_pumps` ที่ปิดอยู่อ้างถึง ไม่เปลี่ยน code)
- `RW1_LINES` active_on 1800, position A/B → `1`/`2` · `RW1_PUMPS` active_on 300→100, position 1/2/3 → `1A`/`1B`/`1C`
- ชื่ออุปกรณ์ → "ระบบผลิตเฟส 1/2", "สถานีสูบน้ำดิบ 1 ปั๊ม 1A/1B/1C"
- ruleset ใหม่ `PHASE_STATE` (STOPPED, CHANGED) · `STOP_ONLY` (STOPPED เท่านั้น ใช้ซ้ำกับกลุ่มอื่นได้)
- 5 param (`RW1A_flow`, `RW1B_flow`, `RW_1P01A/B/C_Spd_AI01`) → ruleset + `ALARM_FEED` + enabled
- ทดสอบออฟไลน์: backup ก่อน CWS2 → cws2 → rws1 ผ่าน, รันซ้ำได้ผลเดิม, diff = 5 equipment + 2 group + 2 ruleset ใหม่ + 5 param

**clip ที่ต้องสร้าง (AudioLibrary)**: `s_rw1_lines_1` "ระบบผลิตเฟส 1" · `s_rw1_lines_2` "ระบบผลิตเฟส 2" · `s_rw1_pumps_1a/1b/1c` "สถานีสูบน้ำดิบ 1 ปั๊ม 1 เอ/บี/ซี" · `s_stop_operation` "หยุดการทำงาน" · `s_capacity_of` "กำลังการ" · `s_changed` "มีการเปลี่ยนแปลง" (`s_pump_stopped` มีแล้ว)
- playlist: หยุดเฟส = [s_stop_operation, s_rw1_lines_N] · เปลี่ยนเฟส = [s_capacity_of, s_rw1_lines_N, s_changed] · ปั๊ม = [s_rw1_pumps_X, s_pump_stopped]

**ค้าง** (ตอนเขียน Uroboros 8888 / BellBeast 443 ไม่ได้รัน)
1. user รัน `START_FULLSCALE_LOCALHOST.cmd` → export live + backup `_backup\cb_registry_before_rws1_20261128.json` → สคริปต์ → dry-run → import (SOP หัวข้อ 3)
2. สร้าง clip ข้างบน · `/api/cb/rules/test` ทุกกรณี · test mode (ฉีด 0 ให้ flow A → "หยุดการทำงานระบบผลิตเฟส 1", ฉีด 10000 → "กำลังการ…มีการเปลี่ยนแปลง", ฉีด 0 ให้ปั๊ม 1A)
3. **เสี่ยง**: flow สาย A แกว่ง ~15,200–16,300 m³/h → fifo2 อาจจับบ่อย = "กำลังการระบบผลิต…มีการเปลี่ยนแปลง" ถี่ → ถ้าเกิดจริงพิจารณา `sigma_floor` (ถาม user)
4. ข้อความ "กำลังการระบบผลิต" ใช้ตาม user ตรงตัว (อาจหมายถึง "กำลังการผลิตระบบผลิต") — แก้ที่ ruleset title + clip `s_capacity_of`

**ทำแล้ว (13:25–13:35)** — แทนข้อ "ค้าง" 1–2 ข้างบน · ยังไม่ commit
- user รัน START แล้ว (Uroboros 1 ตัว) · backup `Fullscale_V3\_backup\cb_registry_before_rws1_20261128.json` (rev `3b3c5440`)
- import → rev `ed7ad0f0` · dry-run: +2 ruleset, +3 rule, member 25 สร้างใหม่ (เท่าเดิม)
- `/api/cb/rules/test` 9 กรณีถูก: เฟส 1/2 STOPPED critical · เฟส CHANGED warning · ปั๊ม 1A/1B/1C STOPPED critical · ปั๊ม Active→Active และ Deactive→Active = `default_then` (ไม่ดัง) · `unresolved` ว่าง
- clip TTS 8 ตัวสร้างผ่าน `/api/audio/tts` (verified transcript ตรง) — ยังไม่ได้ให้ user ฟัง
- e2e test mode (API ทางลัด): ฉีด `RW1A_flow_pv`=0 → "[ทดสอบ] หยุดการทำงานระบบผลิตเฟส 1" critical 0 m3/h (event 30) · `RW1B_flow_pv`=10000 → "[ทดสอบ] กำลังการระบบผลิตเฟส 2 มีการเปลี่ยนแปลง" warning (event 31) · `RW1_P1_speed`=0 → "[ทดสอบ] สถานีสูบน้ำดิบ 1 ปั๊ม 1A หยุดทำงาน" critical 0 rpm (event 32) · playlist ถูกทุกตัว · ล้างแล้ว active_count 0 ไม่มี alarm ตาม
- ยังเหลือ: ข้อ "ค้าง" 3–4 (flow แกว่ง → sigma_floor, คำว่า "กำลังการระบบผลิต") · ยังไม่ได้ดู popup MHxView / IoT Room ด้วยตา

---

## 12. Session ถัดมา (28 พ.ย.) — กลุ่ม RWS2 ระบบผลิตเฟส 3/4 + รอบปั๊มน้ำดิบ สถานี 2 ปั๊ม 1/2/4/5 (สคริปต์พร้อม ยังไม่ import)

**สเปกจาก user** (memory `rws2-phase-pump-alarms`)
- ระบบผลิตเฟส 3 = flow สาย C (`FT01_FlwS`) · เฟส 4 = สาย D (`Raw_Water_Flow`) · Active = flow > 0.5 m³/s
  - Active→Deactive = "หยุดการทำงานระบบผลิตเฟส 3" (critical) · Active→Active = "กำลังการระบบผลิตเฟส 3 มีการเปลี่ยนแปลง" (warning) — ใช้ ruleset `PHASE_STATE` เดิม
- รอบปั๊มน้ำดิบ 1/2/4/5 (`HVF1ASP_InsS`, `HVF2ASP_InsS`, `Pump4_FB_Speed`, `Pump5_FB_Speed`) · Active = รอบ > 100 · ดังแบบเดียว: Active→Deactive = "สถานีสูบน้ำดิบ 2 ปั๊ม 1 หยุดทำงาน" (critical) — ruleset `STOP_ONLY` เดิม
- ไม่ได้ Active ก่อน = ไม่ดัง · ค้าง 15 นาทีตาม `ALARM_FEED`

**หน่วย / ค่าจริง** (`ev_signal_window` 60 จุดล่าสุด)
- flow C ~18,200 · D ~14,400 → AQ2 ส่ง **m³/h อยู่แล้ว** (scale 1 ต่างจากสาย A/B ที่ ×3600) → **active_on 1800** (user ยืนยัน) · สคริปต์ assert scale = 1
- ปั๊ม 1/2 หน่วย **%** อ่าน ~95 ตลอด · ปั๊ม 4/5 ~517 rpm
- ⚠️ **user เลือก > 100 ทุกตัว** แม้ปั๊ม 1/2 อ่าน ~95 → ตอนนี้ปั๊ม 1/2 = Deactive ตลอด **จะไม่ดัง** จนกว่าค่าเกิน 100 (ถ้าภายหลังต้องการ: แยกกลุ่มปั๊ม 1/2 ให้ active_on ต่ำลง)

**สคริปต์** [tools/cb_group_rws2.py](tools/cb_group_rws2.py) — ต้องรันหลัง `cb_group_rws1.py` (ใช้ `PHASE_STATE`/`STOP_ONLY`)
- `RW2_LINES` (กลุ่มเดิม, param `RW2_flow` ที่ปิดอยู่อ้างถึง) active_on 1800, position C/D → `3`/`4`
- กลุ่มใหม่ `RW2_PUMPS` active_on 100, position `1`/`2`/`4`/`5`
- ชื่ออุปกรณ์ → "ระบบผลิตเฟส 3/4", "สถานีสูบน้ำดิบ 2 ปั๊ม 1/2/4/5"
- 6 param (`FT01_FlwS`, `Raw_Water_Flow`, `HVF1ASP_InsS`, `HVF2ASP_InsS`, `Pump4_FB_Speed`, `Pump5_FB_Speed`) → ruleset + `ALARM_FEED` + enabled
- ทดสอบออฟไลน์: `cb_registry_before_rws1_20261128.json` → rws1 → rws2 ผ่าน, รันซ้ำได้ผลเดิม, diff = 6 equipment + 1 group แก้ + 1 group ใหม่ + 6 param

**clip ที่ต้องสร้าง**: `s_rw2_lines_3` "ระบบผลิตเฟส 3" · `s_rw2_lines_4` "ระบบผลิตเฟส 4" · `s_rw2_pumps_1/2/4/5` "สถานีสูบน้ำดิบ 2 ปั๊ม 1/2/4/5" (`s_stop_operation`, `s_capacity_of`, `s_changed`, `s_pump_stopped` มีแล้ว)

**ค้าง** (ตอนเขียน Uroboros 8888 / BellBeast 443 ไม่ได้รัน)
1. user รัน `START_FULLSCALE_LOCALHOST.cmd` → export live (ควรเป็น rev `ed7ad0f0`) + backup `_backup\cb_registry_before_rws2_20261128.json` → `cb_group_rws2.py` → dry-run → import
2. สร้าง clip 6 ตัว · `/api/cb/rules/test` ทุกกรณี · test mode: ฉีด 0 ให้ `RW2C_flow_pv` → "หยุดการทำงานระบบผลิตเฟส 3" · 10000 ให้ `RW2D_flow_pv` → "กำลังการระบบผลิตเฟส 4 มีการเปลี่ยนแปลง" · 0 ให้ `Pump4_FB_Speed_pv` → "สถานีสูบน้ำดิบ 2 ปั๊ม 4 หยุดทำงาน" (ปั๊ม 1/2 ใน test mode ดังได้เพราะ test mode ถือว่าเดินอยู่ก่อนฉีด)

**ทำแล้ว (13:40–13:43)** — แทนข้อ "ค้าง" 1–2 ข้างบน · ยังไม่ commit
- user รัน START แล้ว (Uroboros 1 ตัว) · backup `Fullscale_V3\_backup\cb_registry_before_rws2_20261128.json` (rev `ed7ad0f0`)
- import → rev `164923d7` · dry-run: +1 group (`RW2_PUMPS`), member 25→29, อื่นเท่าเดิม
- clip TTS 6 ตัว (`s_rw2_lines_3/4`, `s_rw2_pumps_1/2/4/5`) ผ่าน `/api/audio/tts` จาก browser pane (session admin) · verified transcript ตรงทุกตัว · ยังไม่ได้ให้ user ฟัง
- `/api/cb/rules/test` 14 กรณีถูก: เฟส 3/4 STOPPED critical · CHANGED warning · Deactive→* = `default_then` (ไม่ดัง) · ปั๊ม 1/2/4/5 STOPPED critical · ปั๊ม Active→Active / Deactive→Active = `default_then` · `unresolved` ว่าง
- e2e test mode (API ทางลัด) ฉีดพร้อมกัน 4 ตัว → `/api/alarm/active`:
  - `RW2C_flow_pv`=0 → "[ทดสอบ] หยุดการทำงานระบบผลิตเฟส 3" critical 0 m3/h (event 33)
  - `HVF1ASP_InsS_pv`=0 → "[ทดสอบ] สถานีสูบน้ำดิบ 2 ปั๊ม 1 หยุดทำงาน" critical 0 % (event 34)
  - `Pump4_FB_Speed_pv`=0 → "[ทดสอบ] สถานีสูบน้ำดิบ 2 ปั๊ม 4 หยุดทำงาน" critical 0 rpm (event 35, `ack_by` testmode)
  - `RW2D_flow_pv`=10000 → "[ทดสอบ] กำลังการระบบผลิตเฟส 4 มีการเปลี่ยนแปลง" warning (event 36)
  - playlist ถูกทุกตัว · ล้างแล้ว active_count 0 ไม่มี alarm ตามจากค่าจริง
- หมายเหตุ: `/api/alarm/active` ใช้ field `alarm_id` (ไม่ใช่ `id`) · ยังไม่ได้ดู popup MHxView / IoT Room ด้วยตา
- เหลือ: ปั๊ม 1/2 (~95 %) จะไม่ดังตามค่าจริงด้วยเกณฑ์ > 100 (user เลือกเอง) · flow C/D แกว่ง → อาจเตือน "มีการเปลี่ยนแปลง" ถี่ → พิจารณา `sigma_floor` (ถาม user)

---

## 13. Session ถัดมา (28 พ.ย. ~14:00) — กลุ่ม TPS (อัตราไหลสูบส่งรวม + ปั๊ม TR1-4) + เคส Deactive→Active (import + ทดสอบกฎแล้ว)

**สเปกจาก user** (memory `tps-group-alarms`)
- อัตราไหลสูบส่งรวม (`T2_7FT01_PV`, m³/h, ค่าจริง ~45,600) · Active = flow > 5000
  - Active→Deactive = "หยุดการทำงานสถานีสูบส่ง" (critical) · Active→Active = "สถานีสูบส่งมีการเปลี่ยนแปลงอัตราการไหล" (warning) · Deactive→Active ไม่ดัง (user ไม่ได้ระบุ)
- วาล์วปั๊มสูบส่ง 1-4 (`T2_7MV02A_PV`, `T2_7MV02B_PV`, `T3_7MV02C_PV`, `TPS1_P4_rDV4_POS_FB`) · Active = %วาล์ว > 50
  - Active→Deactive = "ปั๊ม TR1 หยุดทำงาน" (critical) · Deactive→Active = "ปั๊ม TR1 เริ่มทำงาน" (info) · Active→Active ไม่ดัง
- **เคส Deactive→Active ที่ลืม** = "{ชื่อ} เริ่มทำงาน" (info, เหมือน CDS1) ให้ RWS1 ปั๊ม 1A/1B/1C · RWS2 ปั๊ม 1/2/4/5 · CWS2 Turbine 3A/3B/4A/4B + Scraper 4A/4B · CDS1 PAC มีอยู่แล้ว (`PUMP_STATE.STARTED`)

**สคริปต์** [tools/cb_group_tps.py](tools/cb_group_tps.py) (รันซ้ำได้ผลเดิม)
- กลุ่มใหม่ `TPS_FLOW` (active_on 5000, member `main` = `TPS_MAIN` ชื่อ "สถานีสูบส่ง") · `TPS_VALVES` active_on 15→50, ชื่อ "ปั๊ม TR1-4"
- ruleset ใหม่ `FLOW_STATE` (STOPPED, CHANGED) · `ON_OFF` (STOPPED + STARTED) · `SPEED_STATE` + STARTED (version 2)
- param ปั๊ม RWS1/RWS2 `STOP_ONLY` → `ON_OFF` (`STOP_ONLY` ยังอยู่ใน registry แต่ไม่มีใครใช้) · 5 param TPS → ruleset + `ALARM_FEED` + enabled

**ทำแล้ว** — ยังไม่ commit
- backup `Fullscale_V3\_backup\cb_registry_before_tps_20261128.json` (rev `164923d7`) · import → rev `e5f05882` · dry-run: +1 group, +2 ruleset, +5 rule, member 29→30
- `/api/cb/rules/test` 15 กรณีถูก (TPS flow STOPPED/CHANGED, False→True ไม่ดัง · TR STOPPED/STARTED, True→True ไม่ดัง · STARTED ของ RWS1/RWS2/CWS2/CDS1) · `unresolved` ว่าง
- clip TTS 6 ตัว verified: `s_tps_flow_main` "สถานีสูบส่ง" · `s_flow_changed` "มีการเปลี่ยนแปลงอัตราการไหล" · `s_tps_valves_1..4` "ปั๊ม ทีอาร์ 1..4" (ยังไม่ได้ให้ user ฟัง)
- e2e test mode (API ทางลัด, 14:13–14:20): `TPS_flow_pv`=0 → "[ทดสอบ] หยุดการทำงานสถานีสูบส่ง" critical 0 m3/h (event 47) · `TPS_V2_pos`=0 → "[ทดสอบ] ปั๊ม TR2 หยุดทำงาน" critical 0 % (event 48) · `TPS_flow_pv`=20000 → "[ทดสอบ] สถานีสูบส่งมีการเปลี่ยนแปลงอัตราการไหล" warning (event 49) · playlist ถูก · `ack_by` testmode · ล้างแล้ว active_count 0 และรอ 1 รอบไม่มี alarm ตามจากค่าจริง · ยังไม่ได้ดู popup MHxView ด้วยตา
- test mode ทดสอบ STARTED ไม่ได้ (ถือว่าเดินอยู่ก่อนฉีดเสมอ) → STARTED ตรวจด้วย rules/test เท่านั้น

**ต้องรู้**
- ค่าจริง 13:52: วาล์ว 1/2/3 ~100 % · วาล์ว 4 ~1.8 % · รอบกลางคืน (~00:00 ปิด 2 ใน 3 ตัวแรก เปิดตัว 4, ~06:00 กลับ) → **จะดัง "หยุดทำงาน"/"เริ่มทำงาน" ทุกคืนตามสเปก**
- เพิ่ม STARTED แล้ว: ปั๊มที่สำรองอยู่ (RWS1 1B ~0.3, RWS2 1/2 ~95 % < 100) จะดัง "เริ่มทำงาน" เมื่อค่าข้ามเกณฑ์
- CDS2 ยังไม่ทำ: มี stroke ปั๊มสารส้ม 1-6 (`P_AL1/2/3_StrS`, `P_AL4/5/6_StrS_N`; ค่า 0.44, 0.35, 99.4, 0.27, 2.3, 0 %) · น้ำหนักถังคลอรีน 1/2 (`WS_CB1/2_WgtS`) · ระดับถังสารส้ม 1/2 (`T_AL1/2_LevS`) — รอ user ยืนยันว่าต้องการอะไร

## 14. ค้าง / ถัดไป (สถานะ ~14:25 · registry rev `e5f05882` · user ยืนยัน "โอเค ตามนี้")

สรุปสถานะเคส Deactive→Active ("{ชื่อ} เริ่มทำงาน", info) — ทำครบแล้ว: RWS1 ปั๊ม 1A/1B/1C + RWS2 ปั๊ม 1/2/4/5 (`ON_OFF`) · CWS2 Turbine/Scraper (`SPEED_STATE` v2) · CDS1 PAC (`PUMP_STATE` มีอยู่เดิม) · TPS ปั๊ม TR1-4 (`ON_OFF`) · ตรวจด้วย `/api/cb/rules/test` เท่านั้น (test mode จำลอง STARTED ไม่ได้)

1. **CDS2** — รอ user บอกว่าต้องการ alarm อะไร + ค่าตรงหน้างานไหม (stroke ปั๊มสารส้ม 1-6, น้ำหนักถังคลอรีน 1/2, ระดับถังสารส้ม 1/2 — ดูหัวข้อ 13)
2. **RWS2 ปั๊ม 1/2** (หน่วย %, ~95) ใช้เกณฑ์ > 100 ตามที่ user เลือก → นับเป็น Deactive ตลอด: หยุดจริงไม่ดัง, ถ้าค่าเกิน 100 จะดัง "เริ่มทำงาน" · เสนอแยกกลุ่มให้ active_on ต่ำลง (รอ user บอกค่า) — แก้ใน `tools/cb_group_rws2.py` + `cb_group_tps.py` (กลุ่ม RW2_PUMPS ใช้ ON_OFF)
3. flow ที่แกว่ง (RWS1 A/B, RWS2 C/D, TPS รวม) อาจเตือน "มีการเปลี่ยนแปลง" ถี่ → ดู `/api/cb/events` ช่วง shadow แล้วพิจารณา `sigma_floor` (ถาม user)
4. คำว่า "กำลังการระบบผลิต" ใช้ตามตัว user — ถ้าแก้: title ใน `PHASE_STATE` + clip `s_capacity_of`
5. TPS flow ไม่มีเคส Deactive→Active (user ไม่ได้ระบุ) · วาล์ว TR จะดังหยุด/เริ่มทุกคืนตอนสลับวาล์ว ~00:00 / ~06:00 (ตามสเปก)
6. ให้ user ฟัง clip ใหม่ทั้งหมดของวันนี้ · ดู popup MHxView / IoT Room ด้วยตา (ยังตรวจผ่าน `/api/alarm/active` อย่างเดียว)
7. ยังไม่ commit: `handoff2811.md`, `SOP_alarmAQ2.md`, `tools/*.py` (cds1/cws2/rws1/rws2/tps) และอื่น ๆ ใน `git status` · commit / push เมื่อ user สั่ง
8. ค้างจากหัวข้อ 8 เดิม: heartbeat ตอน `alarm.eval` ปิด, firmware annunciator ตอน FSNL, เปิด `CDS1_Alum`, กราฟ cb หลังรีสตาร์ท, อัปเดต design 07 / API 08
