# Handoff 26 พ.ย. 2026 (รอบ 2) — Connector box ขั้น 1–8 + หน้า Admin + deploy + config จาก tagdump

**session ถัดไป = ถาม-ตอบเพื่อปรับ config ให้ตรงกับโรงงานจริง (หัวข้อ 5)**
**Claude เป็นฝ่ายถาม** user เป็นผู้ตอบ · ถามทีละข้อ (หรือทีละกลุ่มเล็ก ๆ ที่เกี่ยวกัน) · ทุกคำถามต้องอ้างข้อมูลจริงที่เห็น (tagdump / config ปัจจุบัน) และเสนอคำตอบที่คาดไว้ให้ user ยืนยันหรือแก้ · อย่าแก้ config จนกว่าคำตอบชัด แล้วสรุปให้ user อนุมัติก่อนเขียน

## 1. อ่านก่อนเริ่ม (อ้างอิง ไม่ต้องเขียนซ้ำ)

| อะไร | ที่อยู่ |
|---|---|
| Design v2 (กล่อง, registry, ev_*, กลุ่มอุปกรณ์, กฎ C0–C8, ลำดับงาน 1–9) | `Uroboros/handoff/Aquadat2/07_trigger_event_log_design.md` |
| สัญญา API Uroboros ↔ BellBeast | `Uroboros/handoff/Aquadat2/08_cb_api_contract_bellbeast.md` |
| **config ร่างจาก tagdump (ตัวที่ import อยู่บนเครื่องจริง)** | `Uroboros/handoff/Aquadat2/cb_config_draft_tagdump.json` |
| config ตัวอย่างที่ติดไปกับ build | `Uroboros/config/cb_config.json` (+ `cb_config.schema.json`, `cb_schema/*.schema.json`) |
| ข้อมูล SCADA ที่ dump มา (114 tag, รายนาที 18–26 พ.ย.) | `Uroboros/handoff/Aquadat2/tagdump/out/` (gitignore) — `tags.csv` ความหมาย/สถานี/หน่วย, `summary.csv` min/max/mean, `series_wide.csv` 1 แถว = 1 นาที, `PLAN_aq2_iot_replay.md` ผล replay |
| SOP ของ AQ2 tag API | `Uroboros/handoff/Aquadat2/SOP_Aquadat2_SCADA_Tag_API.docx` |

## 2. สถานะ

### โค้ด (branch `Sapphire`, push ขึ้น GitHub branch `Fullscale_v3` ด้วย)

Uroboros
| commit | ขั้น |
|---|---|
| `4d89fdf`…`038987f` | 1–7 registry, detector fifo2, input, runtime `ev_*`, checker, case, API `/api/cb/*` |
| `c6d59ba` | 8 `cb.runner` (ทุก 60 วิ) + ตาราง `ev_signal_window` (upsert ตาม signal+ts, เก็บ 2×seed) + sink `log_only` · ไฟล์ `Uroboros/CbRunner.cs` |

BellBeast
| commit | อะไร |
|---|---|
| `e20f8b2` | proxy `/api/cb/*` |
| `2c70438` | **Admin → Connector Box** (`/Admin/ConnectorBox`, `wwwroot/js/cbadmin.js`): ภาพรวม · ตั้งค่า (ฟอร์มสร้างจาก schema) · กฎ · ทดสอบกฎ · นำเข้า/ส่งออก · ทุกการแก้มี dry-run และ `?rev=` |

Test: Uroboros 491/491 · BellBeast 229/230 (`Process_Overwrites_Client_Supplied_Token_And_User` ล้มมาก่อนแล้ว, test Fleet บางตัวล้มบ้างไม่ล้มบ้าง)

### Deploy (เครื่องนี้ `C:\Users\peera\OneDrive\Desktop\Fullscale_V3`)

- **"Fullscale_v3" ที่ user พูดถึง = โฟลเดอร์ deploy นี้** (รันด้วย `START_FULLSCALE_LOCALHOST` / `STOP_FULLSCALE` แบบ admin) ไม่ใช่ branch git
- ลงแล้ว 26 พ.ย. 20:18: Uroboros `Uroboros.dll/.pdb` + `config\` · BellBeast `BellBeast.dll/.pdb`, `staticwebassets.endpoints.json`, `cbadmin.js` · backup เดิม `_backup\{uroboros,bellbeast}_before_cb_20261126_201844`
- ไม่แตะ `App_Data\*`, `appsettings.json` (Wayfarer path ของหน้างานต่างจาก repo), `alarm_rules.json`, `*.exe`
- ไฟล์ build ที่ลงอยู่ใน `Fullscale_V3\_staging_cb_20261126\` · `DEPLOY_CB_20261126.ps1` ไม่ได้ใช้ (ลบได้)
- Claude หยุด/เริ่มระบบจริงเองไม่ได้ (auto mode ปฏิเสธ) → ให้ user กด STOP/START แล้ว Claude copy ไฟล์

### Registry บนเครื่องจริง (Uroboros `localhost:8888`, `data.db`)

- import `cb_config_draft_tagdump.json` แล้ว rev `895dc62c` · **ทุก param ปิด** → runner ไม่เรียก AQ2, `ev_*` ว่าง
- params: `RW1_flow`, `RW2_flow`, `TPS_flow`, `CHEM_DOSE_1_valve`, `RW1_pumps`, `TPS_valves`, `DPS_flow`
- groups: `RW1_LINES`, `RW2_LINES`, `CHEM_DOSE_1` (PAC A/B/C, active_on 5), `RW1_PUMPS` (active_on 300 rpm, swap 120 s), `TPS_VALVES` (active_on 15 %, swap 600 s), `DPS_LINES`
- แก้ได้ที่ BellBeast Admin → Connector Box หรือ `PUT http://localhost:8888/api/cb/{entity}/{code}?dry=1&rev=` · import ทั้งชุด `POST /api/cb/config/import?dry=1&rev=`

## 3. สิ่งที่ต้องรู้

- **user อยู่นอกไซต์:** AQ2 `172.16.198.197` ต่อไม่ได้ (curl timeout) → อย่าเปิด param จนกว่าจะอยู่ในวง กปน. (เปิดไว้ก็ไม่พัง แค่ log `[CB] read …` ทุกนาที)
- **ค่า active_on / swap_window ในร่างมาจากข้อมูล** (ช่องว่างระหว่างค่าเปิด/ปิดใน 7 วัน) ไม่ใช่จากหน้างาน → ต้องยืนยัน
- **engine ยังไม่มีแนวคิด OP:** TPS เปลี่ยนรอบทุกคืนด้วยวาล์ว แต่ไม่มีกฎ/fact ที่ผูก "วาล์วเปลี่ยน → พักการตัดสิน TPS_flow" → `TPS_flow` ได้ `unmatched`, `TPS_valves` จะเกิด event ทุกคืน ถ้าเปิด · ต้องออกแบบเพิ่ม (fact ใหม่หรือ suppress window) หลังตอบคำถามหัวข้อ 5
- **schema role มีแค่** `pv, sp, valve_pct, speed, status` → stroke % ปั๊ม PAC ใช้ `valve_pct` ไปก่อน · ถ้าต้องการ role ใหม่ต้องแก้ `cb_config.schema.json` + `CbRegistry`
- **SP API (`RW_SP_API`) ยังเป็น placeholder** · RW1/RW2 จะจบที่ `no_sp` จนกว่าจะได้ URL จริง
- **TPS ไม่มี SP** · **DPS สาย 1 replay เตือนเท็จ ~7/วัน** (fifo2 k=3)
- **ห้าม hard code** tag / setpoint / กฎ / severity / ข้อความในโค้ด · ไม่มีกฎ % คงที่ · ไม่ commit จนกว่า user สั่ง · build + test ผ่านก่อนรายงาน · ตอบภาษาไทย
- เครื่องใช้ locale ไทย: ใช้ `InvariantCulture` · python ใช้ `-I` + `sys.stdout.reconfigure(encoding='utf-8')` และอ่าน JSON จาก pipe ด้วย `sys.stdin.buffer` (console เป็น cp874)

## 4. สิ่งที่เห็นในข้อมูล (ใช้เป็นฐานคำถาม)

| ระบบ | tag | สิ่งที่เห็นใน 7 วัน |
|---|---|---|
| RWS1 สาย | `RW_2FT01A_AI01`, `RW_2FT01B_AI01` (m³/s ×3600) | ปกติ ~4.3/4.4 · 23 พ.ย. 13:58 ตกเหลือ ~0.5 |
| RWS1 ปั๊ม | `RW_1P01A/B/C_Spd_AI01` (rpm) | ทำงาน ≥545 หยุด ≤0 · A 98% B 24% C 100% ของเวลา · 23 พ.ย. 13:21 สลับ A↔B นาทีเดียวกัน · 13:58 A+C ดับพร้อมกัน (trip) B ติดแทน 13:59 · 24 พ.ย. B เดิน 12 นาที (ทดลอง?) · 23 พ.ย. 10:07 B ติด → 10:45 A ดับ (ห่าง 38 นาที) |
| RWS2 สาย | `FT01_FlwS` (C), `Raw_Water_Flow` (D) m³/h | เตือนเท็จ fifo2 ~1.5 และ ~0.1/วัน |
| RWS2 ปั๊ม | `HVF1ASP_InsS`, `HVF2ASP_InsS` (%), `Pump4_FB_Speed`, `Pump5_FB_Speed` (rpm) | ทำงานตลอด ไม่เคยหยุด → ยังไม่ใส่ใน config |
| TPS | `2_7FT01_PV` (m³/h) | ลด ~00:00 ขึ้น ~06:00 ทุกวัน |
| TPS วาล์ว | `2_7MV02A_PV`, `2_7MV02B_PV`, `3_7MV02C_PV`, `TPS1_P4_rDV4_POS_FB` (%) | ทุกคืน ~00:00 ปิด 2 ใน 3 ตัวแรก (คู่ที่ปิดเปลี่ยนทุกคืน) เปิดตัว 4 · ~06:00 กลับ |
| DPS | `C7ft01a_real`, `C7ft01b_real` (m³/h), ปั๊ม `P6_7P01A/B_SPEED`, `P6_7P02A/B_SPEED` (VFD 400–890 rpm ไม่เคยหยุด) | สาย 1 เตือนเท็จสูง |
| PAC | `Lime_22P03A/B/C_Scale` (stroke %) | A ~0, B 10–18, C 29–36 ตลอด 7 วัน ไม่มีสลับ |
| สารส้มเฟส 3–4 | `P_AL1…6` (stroke %) | AL1 0→60 ครั้งเดียว · AL3 ~99.4 คงที่ · ที่เหลือ ~0 → ยังไม่ใส่ |
| สารส้มเฟส 1–2 | `CHE1_8P01A/B/C_PV_AI01` | ~0 ตลอด (idle) → ยังไม่ใส่ |
| tag เสีย | `2_7LT02_PV` (stuck), `T_AL1/2_LevS` (bad), `P4_FC07_LT_LevS` (stuck), `P6_7P02B_SPEED (2)` (ซ้ำ), `Perv_*` (ไม่มีชื่อ) | ไม่ใช้ |

## 5. แผน session ถัดไป: Claude ถาม user ทีละหัวข้อ

วิธีถาม: ใช้ skill `grill-me` (หรือถามเองแบบเดียวกัน) · ถามทีละข้อ · แต่ละข้อบอก "เห็นอะไรในข้อมูล → เข้าใจว่าอย่างไร → ถูกไหม" · จดคำตอบสะสมเป็นตารางในไฟล์ใหม่ `Uroboros/handoff/Aquadat2/09_plant_config_qa.md` ระหว่างคุย (คำถาม, คำตอบ, ผลต่อ config) · จบแต่ละหัวข้อสรุปการแก้ config ให้ user อนุมัติ แล้วแก้ผ่าน API ด้วย `?dry=1` ก่อน

ลำดับหัวข้อ (เรียงตามสิ่งที่จะเปิดใช้ก่อน):

**A. RWS1 น้ำดิบ**
1. ปั๊มมี 3 ตัวจริงไหม ปกติเดินกี่ตัว (ข้อมูลเห็น 2 ตัวเดิน 1 สำรอง) ตัวไหนเป็นตัวหลัก/สำรอง หรือหมุนเวียนตามรอบ
2. การสลับปั๊มทำอย่างไร: สลับทันที (เหมือน 23 พ.ย. 13:21) หรือติดตัวใหม่ก่อนแล้วค่อยดับตัวเก่า (10:07 → 10:45 ห่าง 38 นาที) → กำหนด `swap_window_sec`
3. 23 พ.ย. 13:58 A+C ดับพร้อมกัน คือเหตุอะไร (ไฟตก / trip / ตั้งใจ) ควรเป็น critical ไหม
4. 24 พ.ย. 13:43–13:55 B เดิน 12 นาที = ทดสอบเดินเครื่อง? ควรนับเป็น event ไหม
5. รอบปั๊มต่ำสุดที่ยังนับว่า "ทำงาน" (ร่างใช้ 300 rpm)
6. สาย A/B ผูกกับปั๊มตัวไหน หรือปั๊มทั้ง 3 จ่ายเข้าท่อรวมแล้วแยกสาย
7. SP ของ RWS1 มาจากไหน (API ไหน URL อะไร JSON หน้าตาอย่างไร) เป็น SP รวมหรือแยกสาย

**B. RWS2 น้ำดิบ**
8. ปั๊ม HVF1/HVF2 (%) กับ Pump4/Pump5 (rpm) คือปั๊มชุดเดียวกันหรือคนละชุด มีกี่ตัว ตัวไหนจ่ายสาย C/D
9. ปั๊ม RWS2 เคยหยุด/สลับไหม (ใน 7 วันไม่เคย) ควรเฝ้าอะไร
10. SP ของ RWS2

**C. TPS สูบส่ง**
11. รอบกลางคืน 00:00–06:00 คือการลดสูบตามค่าไฟใช่ไหม เวลาเลื่อนได้แค่ไหน
12. วาล์ว 4 ตัว ↔ ปั๊มสูบส่งกี่ตัว (วาล์วคือวาล์วขาออกของปั๊มแต่ละตัว?) ปั๊มตัวที่ 4 คือปั๊มเล็กสำหรับกลางคืนไหม
13. เวลาวาล์วเปลี่ยนตามรอบ ควรให้ระบบ "รู้" ว่าเป็นการเปลี่ยนตามแผน (OP) แล้วไม่เตือน TPS_flow ใช่ไหม → ใช้ออกแบบ fact/กฎ OP
14. นอกจากรอบกลางคืน วาล์วเปลี่ยนด้วยเหตุอะไรอีก อะไรคือเหตุผิดปกติที่อยากรู้
15. TPS มีค่าเป้าหมาย (SP) หรือเกณฑ์อัตราไหลที่ควรเป็นไหม

**D. DPS สูบจ่าย**
16. สาย 1/2 จ่ายไปไหน รวมกันแล้วมีความหมายไหม (ร่างตั้งกลุ่ม sum)
17. ปั๊ม P6_7P01A/B, P02A/B (VFD) ผูกกับสายไหน
18. สาย 1 ขึ้นลงบ่อย (เตือนเท็จ ~7/วัน) ปกติไหม ควรเฝ้าไหม หรือเพิ่ม k

**E. สารเคมี**
19. PAC A/B/C: ปกติเดินกี่ตัว (เห็น B+C) A เป็นสำรองไหม stroke % ต่ำสุดที่นับว่าเดิน (ร่าง 5%)
20. สารส้มเฟส 3–4 (P_AL1–6) และเฟส 1–2 (CHE1_8P01A/B/C) ใช้งานจริงตัวไหน ทำไม AL3 ค้าง ~99.4
21. ถังคลอรีน / ถังสารส้ม (น้ำหนัก, ระดับ) อยากเฝ้า "ถังใกล้หมด / เปลี่ยนถัง" ไหม (ต้องเป็น detector แบบอื่น ไม่ใช่ fifo2)

**F. ภาพรวมการเตือน**
22. severity: ทิศไหนสำคัญกว่าในแต่ละระบบ (ร่าง: RW ลด = critical, ปั๊มดับ = warning, PAC ดับ = warning)
23. case ค้างนานแค่ไหนถึงปิดเอง (`case_timeout_sec`)
24. ใครเป็นคน ack / ปิด case และอยากเห็นที่ไหน (MHxView card, IoT room, แค่ log ช่วง shadow)

## 6. To do หลังได้คำตอบ

- [ ] แก้ config ตามคำตอบ (ผ่าน API, dry-run ก่อน) · export แล้วบันทึกทับ `cb_config_draft_tagdump.json` หรือแยกเป็นไฟล์ใหม่ แล้ว commit
- [ ] ออกแบบ + ทำ OP สำหรับ TPS (ตามคำตอบข้อ 11–14): fact ใหม่ เช่น `op_changed` จากกลุ่มวาล์ว ภายในช่วงเวลา หรือ suppress window ของ param ที่ผูกกัน · ต้องแก้ `CbChecker` / schema `rule.when` / ฟอร์ม BellBeast สร้างตาม schema เอง
- [ ] role ใหม่ถ้าจำเป็น (เช่น `stroke_pct`)
- [ ] กลับไซต์: เปิด `RW1_pumps` และ `TPS_flow` ก่อน → shadow 1–2 วัน (sink `LOG_ONLY`) เทียบจำนวน event กับ replay
- [ ] URL SP จริง → เปิด `RW1_flow` / `RW2_flow`
- [ ] ค้างจากรอบก่อน: sink `bellbeast`, MHxView card จาก `/api/cb/summary`, กราฟ `/api/cb/monitor/{param}`, KPI จาก `ev_case.duration_sec` (ขั้น 9), audit การแก้ registry + auth พอร์ต 8888, BellBeast test `/api/process` token, ตัดสินใจเรื่อง `.docx` 2 ไฟล์ใน `group_up/`

## 7. Suggested skills

- `grill-me` — ถามตอบหัวข้อ 5 (ตรงกับรูปแบบที่ user ต้องการ: Claude เป็นฝ่ายถาม)
- `scrutinize` / `code-review` — ก่อนเปิด runner บนเครื่องจริง และหลังทำ OP
- `docs` — อัปเดตรายงาน Claude doc https://claude.ai/artifact/NiEr5KNvWS6JmTq6cGQKbm
- `handoff:handoff` — ปิด session
