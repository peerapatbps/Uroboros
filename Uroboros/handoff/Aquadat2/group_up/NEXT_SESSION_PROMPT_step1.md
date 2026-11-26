ทำขั้นที่ 1 ของ connector box: Config registry (ตาราง `cb_*`) + import/export `cb_config.json` + validate ด้วย JSON Schema

อ่านก่อนเริ่ม:
- `Uroboros/handoff/Aquadat2/07_trigger_event_log_design.md` — design v2 (หัวข้อ 2 ไฟล์, 3 API, 4 registry + FK, 6 กลุ่มอุปกรณ์, 7 ชุดกฎเริ่มต้น)
- `Uroboros/handoff/Aquadat2/group_up/AQ2_Model_Selection_Paper.docx` — เหตุผลที่เลือก fifo2 (อ่านคร่าว ๆ พอ)
- แบบอย่างโค้ดเดิม: `AlarmModel.cs` (`IAlarmDataSource`, `alarm_rules.json`), `AlarmIo.cs` (`IAlarmSink`), ตาราง SQLite แบบ `CREATE TABLE IF NOT EXISTS` ใน `MetricHistory.cs` / `AdminConfig.cs`

ขอบเขตขั้นนี้ (ยังไม่ทำ detector, checker, case, ตาราง `ev_*`):
1. สร้างตาราง registry ใน SQLite DB เดิมของ Uroboros ตามหัวข้อ 4.1: `cb_slot_type`, `cb_source`, `cb_equipment`, `cb_signal`, `cb_group`, `cb_group_member`, `cb_detector`, `cb_ruleset`, `cb_rule`, `cb_param`, `cb_sink` พร้อม FK จริง (`PRAGMA foreign_keys = ON`) และ `code` ที่ unique ในแต่ละตาราง
2. โมเดล C# + repository อ่าน/เขียน registry
3. `cb_config.json`: export ทั้งชุดจาก DB และ import ทั้งชุดเข้า DB
   - ใน JSON อ้างอิงกันด้วย `code` (ไม่ใช้ id ตัวเลข) แล้ว map เป็น FK ตอน import
   - import ทำใน transaction เดียว: validate schema + ตรวจ FK ครบก่อน ถ้าไม่ผ่านให้ rollback ทั้งชุด และคืนรายการ error ที่ชี้ได้ว่าผิดที่ไหน
   - มีโหมด dry-run (ตรวจอย่างเดียว ไม่เขียน)
4. `Uroboros/config/cb_schema/<slot_type>.schema.json` สำหรับ slot type เริ่มต้น: `aq2_latest`, `aq2_series`, `http`, `sqlite`, `const` (value) · `sigma`, `abs` (tolerance) · `fifo2` (detector) · `log_only`, `bellbeast` (sink) และใช้ validate `params_json` ตอน import
5. `Uroboros/config/cb_config.json` ตัวอย่างที่ import ผ่าน: param `RW1_flow` (สาย A/B, sp จาก `http` URL placeholder), `RW2_flow`, `TPS_flow` (ไม่มี sp), กลุ่มปั๊มเคมี A/B/C ตัวอย่าง 1 กลุ่ม, ruleset `DEFAULT` กฎ C0–C8 ตามหัวข้อ 7, detector `FIFO2_STD` (k=3, window=29, for_polls=2), sink `LOG_ONLY`
6. API ขั้นต่ำ: `GET /api/cb/config`, `POST /api/cb/config/import` (`?dry=1`) · CRUD รายตารางทำทีหลังได้
7. xunit test ใน `Uroboros.Tests`: round-trip (import → export → เทียบเท่ากัน), FK หาย → rollback และ error ชี้ถูกที่, schema ผิด → reject, dry-run ไม่เขียน DB

ข้อกำหนด:
- connector box: ห้าม hard code tag, setpoint, กฎ, severity, ข้อความ · ทุกอย่างมาจาก registry
- เครื่องโรงงานใช้ locale ไทย → ใช้ `CultureInfo.InvariantCulture` ทุกครั้งที่ parse/format วันที่และตัวเลข
- ไม่มีกฎ % คงที่
- อยู่บน branch `Sapphire` · ยังไม่ commit จนกว่าผมจะสั่ง
- `dotnet build` และ `dotnet test` ต้องผ่านก่อนรายงาน

เสร็จแล้วสรุปให้: ไฟล์ที่เพิ่ม/แก้, ผล test, และสิ่งที่ตัดสินใจเองระหว่างทาง (เช่น การ map code → id)
