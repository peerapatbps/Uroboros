# SOP — เพิ่มกลุ่ม / พารามิเตอร์ alarm จาก AQ2 (connector box → IoT room)

จุดเดียวที่ต้องอ่านเมื่อจะเพิ่มกลุ่มอุปกรณ์ (เช่น CDS1_PACl) ที่มีผลต่อ **Uroboros · BellBeast · LabVenture**
ตัวอย่างที่ทำจริงแล้ว: กลุ่ม CDS1 ปั๊มสารเคมี (28 พ.ย. 2026) — ดู [handoff2811.md](handoff2811.md) หัวข้อ 7

---

## 0. กติกาที่ใช้ทุกครั้ง

- **ไม่ hard code** tag / SP / threshold / ข้อความ / severity / clip id ในโค้ด — ทุกอย่างอยู่ใน registry ของ connector box (`cb_*` ใน `data.db`) หรือ AudioLibrary
- โค้ดแก้เฉพาะเมื่อกฎต้องใช้ fact / sink / placeholder ที่ยังไม่มี (หัวข้อ 6)
- **Claude หยุด/รีสตาร์ท Fullscale เองไม่ได้** → ไฟล์ใหม่วางใน `Fullscale_V3\_deploy_pending\` แล้วให้ user รัน `START_FULLSCALE_LOCALHOST.cmd` **ครั้งเดียว** (หัวข้อ 7)
- ไม่ commit / push จนกว่า user สั่ง · ตอบภาษาไทย
- ถ้ากฎยังไม่ชัด (Active คือเท่าไร, ข้อความ, severity, ค้างกี่นาที, กลุ่มไหนปิดไว้) → ถาม user ก่อน (`AskUserQuestion` / `grill-me`)

## 1. ภาพรวมสายส่ง alarm

```
AQ2 latest.php ──► cb.runner (Uroboros, ทุก 60 วิ)
                    input → fifo2 (z-score, for_polls 2) → trigger
                    → checker: facts (was_active / is_active / …) → ruleset → verdict (title, playlist, severity)
                    → sink alarm_feed → CbAlarmBoard (RAM, 1 alarm ต่อ param, ค้าง hold_sec)
                    → AlarmPublisher → BellBeast IoT room device "uroboros-alarm"
BellBeast /api/alarm/active ──► IoT Room · MHxView popup (MHxIotAlarm.js) · annunciator device
                                 เสียง = playlist ของ clip id จาก /api/audio/clip/{id}
LabVenture /config test mode (แท็บ SCADA) ──► Uroboros /api/cb/test/signal (ค่าปลอม) → สายเดียวกันทั้งหมด
```

| ส่วน | ไฟล์ |
|---|---|
| facts + rule engine + placeholder | `Uroboros/CbChecker.cs` |
| runner, sink factory, test overlay ใน tick | `Uroboros/CbRunner.cs` |
| sink alarm_feed + board | `Uroboros/CbAlarmFeed.cs` |
| ค่าปลอม test mode | `Uroboros/CbTestOverlay.cs` · route ใน `Uroboros/CbApi.cs` (`/api/cb/test/signal`) |
| รวมเข้า payload | `Uroboros/AlarmIo.cs` (`AlarmPublisher.PublishAsync`) |
| schema ของ config | `Uroboros/config/cb_config.schema.json`, `config/cb_schema/*.schema.json` |
| feed / เสียง | BellBeast `Services/AlarmFeedService.cs`, `Services/AudioLibraryService.cs`, `wwwroot/js/MHxIotAlarm.js` |
| test mode | LabVenture `server/routes/testMode.js`, `server/services/uroboros.js`, `client/src/components/testmode/ScadaTab.jsx` |

## 2. หา signal ของกลุ่ม

1. รายการ signal ที่ connector box รู้จัก + ค่าจริงล่าสุด: `GET http://localhost:8888/api/cb/test/signal` (field `signals`) หรือ `GET /api/cb/monitor`
2. จด: param code (เช่น `Lime_22P03B_Scale`), signal code (`PAC_PB_stroke`), equipment code (`PAC_PB`), tag AQ2, หน่วย
3. **เทียบค่ากับหน้างาน** — ถ้าไม่ตรง (เช่น CDS2, สารส้ม CDS1) ทำ config ไว้แต่ `enabled: false`
4. ถ้า tag ยังไม่มีใน registry → ต้องเพิ่ม signal/equipment/param ก่อน (ดู `handoff2611.md`, `09_plant_config_qa.md`)

## 3. แก้ registry (Uroboros)

1. export ของจริง + rev:
   `curl -D h.txt -o live.json http://localhost:8888/api/cb/config` (ETag = rev)
   เก็บสำเนาไว้ `Fullscale_V3\_backup\cb_registry_before_<งาน>_<วันที่>.json` (ใช้ย้อน)
2. แก้ด้วยสคริปต์ ไม่แก้มือ — ต้นแบบ: [tools/cb_group_cds1.py](tools/cb_group_cds1.py) (`python -I script.py live.json new.json`)
3. สิ่งที่ต้องตั้งต่อกลุ่ม:

| ส่วน | ตั้งอะไร | หมายเหตุ |
|---|---|---|
| `equipment[].name` | ชื่อที่พูด/แสดง เช่น "ปั๊มแพ็ค A" | ใช้ใน `{equipment_name}` ของ title |
| `groups[]` | `code`, `active_on`, `members[{position, equipment}]` | **อุปกรณ์หนึ่งตัวอยู่ได้กลุ่มเดียวที่มี active_on** (มีสองกลุ่ม → was/is_active = null, ไม่ดัง) · `code` + `position` ใช้สร้าง clip id |
| `rulesets[]` | ใช้ `PUMP_STATE` ซ้ำได้ถ้ากฎเหมือนกัน | กฎ: `when` (fact == ค่า) → `then` (`status`, `severity`, `title`, `playlist`, `hold_sec`?, `case`) |
| `params[]` | `ruleset`, `sink: "ALARM_FEED"`, `enabled`, `settle.settle_sec` (0 = ตัดสินทันที) | `default_then` ไม่มี title = ไม่ดัง (log อย่างเดียว) |
| `sinks[]` | `ALARM_FEED` (`zone`, `hold_sec`, `repeat`) มีแล้ว | zone ว่าง = ทุก device |

   fact ที่ใช้ใน `when` ได้: ดู `rule.when` ใน `cb_config.schema.json` (สำหรับปั๊มรายตัว: `was_active`, `is_active`)
   placeholder ใน `title` / `playlist`: `{equipment_name}` `{equipment}` `{position}` `{group}` `{param}` `{dir}` `{severity_by_dir}` + fact ใดก็ได้
   playlist ถูกแปลงเป็นตัวเล็ก → `s_{group}_{position}` = `s_cds1_pacl_a`
4. import: `POST /api/cb/config/import?dry=1` (ดู `counts` ว่าเพิ่ม/ลบตรงที่ตั้งใจ) → `POST /api/cb/config/import?rev=<ETag>` (`curl --data-binary @new.json -H "Content-Type: application/json"`)
   ไม่ต้องรีสตาร์ท: cb.runner rebuild เองเมื่อ rev เปลี่ยน
5. ถ้า import ฟ้อง `unknown property` → binary บนเครื่องยังไม่รู้จัก field นั้น ต้อง deploy Uroboros ก่อน (หัวข้อ 7)

## 4. เสียง (BellBeast AudioLibrary)

1. `http://localhost:443/Admin/AudioLibrary` (user login admin ใน browser pane เอง)
2. กล่อง "เพิ่ม clip ใหม่": id + ข้อความไทย → "สร้างด้วย TTS" (ข้อความผลลัพธ์อยู่ใน `#msg`)
3. ต้องมี: clip ชื่ออุปกรณ์ `s_<group ตัวเล็ก>_<position ตัวเล็ก>` ต่อสมาชิก 1 ตัว + clip เหตุการณ์ที่กฎใช้
   มีแล้ว: `s_pump_stopped` หยุดทำงาน · `s_stroke_changed` มีการเปลี่ยนแปลงเปอร์เซ็นต์สโตรก · `s_pump_started` เริ่มทำงาน · `s_test_notice` / `s_test_end` (test mode ใส่ให้เอง)
4. ตรวจ: `GET /api/audio/clips` → id ใหม่อยู่ใน `clips` · ฟังด้วยปุ่ม "ฟัง" (ให้ user ฟัง)
5. clip ที่ขาดตอน alarm ดัง → device เล่น horn + `fallback_text` แทน (ไม่พัง แต่ไม่มีเสียงพูด)

## 5. ทดสอบ (ไม่ต้องรอของจริง)

1. **กฎ**: `POST /api/cb/rules/test` `{"param":"<code>","dir":"-","facts":{"was_active":true,"is_active":false}}` → ดู `matched_rule`, `verdict.title`, `verdict.playlist`, `unresolved` ต้องว่าง · ลองทุกกรณีของกฎ + กรณีที่ต้องไม่ดัง
2. **ทั้งสาย (test mode)**: LabVenture `/config` → Ctrl+Shift+F10 (super admin) → แท็บ **SCADA** → เลือก signal → "หยุด (0)" หรือ "เปลี่ยน stroke" → ฉีดค่า
   - test mode **ไม่สนสถานะจริงของปั๊ม**: ถือว่าเดินอยู่ก่อนฉีด → ต่ำกว่า active_on = หยุดทำงาน, สูงกว่า = เปลี่ยน stroke · ของจริงใช้สถานะจริง
   - ระบบสั่ง cb.runner ติดกัน for_polls รอบ → ดังภายในไม่กี่วินาที
   - คาดหวัง: `/api/alarm/active` มี `cb:<param>:<event>` `test: true` **value = ค่าที่ฉีด** · title "[ทดสอบ] …" · MHxView popup (`.iota-title`) · IoT Room
   - ล้าง (ปุ่ม "ล้าง" / เก็บกวาดทั้งหมด) → alarm หาย และต้อง**ไม่มี** alarm ตามมาจากค่าจริงที่กลับ
   - ทางลัดไม่ผ่าน UI: `POST /api/cb/test/signal {"signal","value","ttl_min"}` → `POST /tasks/enqueue {"Name":"cb.runner"}` ×2 (รอ `last_tick_at` เปลี่ยน) → `DELETE /api/cb/test/signal?signal=`
   - ระวัง: ฉีดแล้ว annunciator จริงจะประกาศ "นี่เป็นสัญญาณทดสอบ…" — บอก user ก่อน
3. **event**: `GET /api/cb/events?param=<code>` → event ทดสอบ `ack_by = testmode`, facts มี `test_mode: true`

## 6. ถ้าต้องแก้โค้ด

- fact ใหม่: `CbFacts` + `ToMatchMap` + คำนวณใน `CbChecker.CheckAsync` + `rule.when` ใน `cb_config.schema.json`
- field ใหม่ใน then: `CbRuleEngine.Render` + `CbVerdict` + `rule_then`/`default_then` ใน schema
- sink ใหม่: class `ICbSink` + 1 บรรทัดใน `CbSinkFactory.Map` + `cb_schema/<code>.schema.json` + slot type ใน registry (test ที่นับ slot type: `CbApiTests`, `CbRegistryTests`)
- test: `Uroboros.Tests/CbPumpStateAlarmTests.cs` (ต้นแบบ) · `CbRunnerTests` (runner + overlay) · class ที่แตะ `CbAlarmBoard`/`CbTestOverlay` ต้องอยู่ใน `[Collection("CbAlarmBoard")]`
- รัน: `dotnet test Uroboros.Tests` (ต้องผ่านทั้งหมด) · LabVenture: `cd client && npm run build`
- BellBeast ไม่ต้องแก้ถ้า alarm ยังเป็น AlarmItem ใน payload เดิม

## 7. Deploy (Fullscale_V3)

1. build: `dotnet build Uroboros/Uroboros.csproj -c Release` → `bin/Release/net10.0/Uroboros.dll` + `.pdb` · schema ที่เปลี่ยน · LabVenture `client/dist`, `server/...` ที่แก้ · BellBeast ไฟล์ที่แก้
2. วางใน `Fullscale_V3\_deploy_pending\<Uroboros_proj|BellBeast_proj|DEPLOY_LabVenture>\<path เดิม>`
3. ให้ user รัน `START_FULLSCALE_LOCALHOST.cmd` ครั้งเดียว — สคริปต์หยุด 3 ระบบ (ไม่แตะ Wayfarer), backup ไป `_backup\<dir>_before_deploy_<ts>`, copy, ย้าย pending ไป `_backup\deployed_<ts>`, start
4. ตรวจ: `START_FULLSCALE.log` (`[DEPLOY]`, `[CHECK]`) · dll ตรงกับ build · Uroboros มี **process เดียว** · 8888 / 443 / 8889 ตอบ 200
5. แล้วค่อย import registry (หัวข้อ 3) และทดสอบ (หัวข้อ 5)
6. ย้อน: copy ไฟล์จาก `_backup\*_before_deploy_<ts>` ลง pending แล้ว START · registry: import export เดิม

## 8. สถานะ / กับดักที่รู้แล้ว

- `alarm.eval`, `Alarm.warmup`, `eventclass.sync` **ปิดอยู่** บนเครื่องจริง (`Uroboros_proj\engine_admin.db` → `task_settings`) → payload `alarm_mode` = FSNL ตลอด, ไม่มี heartbeat (หน้าจอขึ้น engine offline/stale ตอนไม่มี alarm) · cb alarm ยังออกเพราะ cb.runner publish เองเมื่อ board เปลี่ยน · แท็บแล็ป/คลอรีนของ test mode ใช้ไม่ได้จนกว่าจะเปิด alarm.eval
- alarm ที่ค้างใน `CbAlarmBoard` และค่าปลอม test mode อยู่ใน RAM → รีสตาร์ทแล้วหาย
- ฉีดค่าแล้วไม่ดัง: (1) param `enabled`? (2) sink = `alarm_feed`? (3) กฎเข้าไหม (`/api/cb/rules/test`) (4) อุปกรณ์อยู่หลายกลุ่มที่มี active_on? (5) cb.runner เปิดอยู่? (6) Uroboros ซ้อน 2 ตัว?
- python บนเครื่องอ่าน stdin เป็น cp874 → ไทยเพี้ยนใน console เท่านั้น; อ่านไฟล์ด้วย `encoding='utf-8'`
- `Uroboros/config/cb_config.json` ใน repo เป็นตัวอย่าง (ใช้ใน test) ไม่ใช่ของเครื่องจริง

## 9. Checklist ต่อกลุ่ม

- [ ] สเปกจาก user: สมาชิก, active_on, ข้อความ/severity ต่อกรณี, hold, เปิดหรือปิดไว้
- [ ] signal ครบ + ค่าตรงหน้างาน
- [ ] backup export → สคริปต์ → dry-run → import (rev)
- [ ] clip ชื่ออุปกรณ์ + clip เหตุการณ์ใน AudioLibrary
- [ ] `/api/cb/rules/test` ทุกกรณี (`unresolved` ว่าง)
- [ ] test mode SCADA: ดังถูกข้อความ/ค่า/เสียง · ล้างแล้วไม่มี alarm ตาม
- [ ] อัปเดต handoff ของวันนั้น + memory ถ้ามีกติกาใหม่
