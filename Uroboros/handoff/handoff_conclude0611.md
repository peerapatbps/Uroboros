# สรุปงาน Uroboros + BellBeast (02-Oct-2026 → 04-Nov-2026)

> ไฟล์นี้รวมเนื้อหาจาก handoff ทุกไฟล์ในโฟลเดอร์ `handoff/` (รวม `on_change/`) เพื่อใช้แทนไฟล์เดิมทั้งหมด และใช้อ้างอิงทำรายงาน
> ไฟล์ต้นทาง: `handoff0210.md`, `handoff0310.md`, `on_change/RCV38_0310.md`, `on_change/PTC_0310.md`, `ALARM_ONSITE_TEST.md`, `handoff1210.md`, `handoff1510.md`, `handoff2710.md`, `handoff3010.md`, `handoff0411.md`
> เขียนเมื่อ 06-Nov-2026

---

## สารบัญ

0. [ภาพรวมระบบ และ timeline](#0-ภาพรวมระบบ-และ-timeline)
1. [ลบ OpenClaw](#1-ลบ-openclaw-02-oct)
2. [Start all loops (Startup Sequencer) + แก้ Resume + autostart](#2-start-all-loops-startup-sequencer--แก้-resume--autostart-02-oct)
3. [MHxView responsive (desktop / iPad / iPhone)](#3-mhxview-responsive-02-oct)
4. [MHxView Settings → Config tab](#4-mhxview-settings--config-tab-02-oct)
5. [LAB card status dots](#5-lab-card-status-dots-03-oct)
6. [RCV38 card ERR (smartmap เปลี่ยน format)](#6-rcv38-card-err-03-oct)
7. [การ์ด PTC / DPS ย้ายไปใช้ SmartMap qry.php + bug 17 ข้อ](#7-การ์ด-ptc--dps-ย้ายไปใช้-smartmap-qryphp-03-oct)
8. [Alarm engine (เช็กลิสต์ทดสอบหน้างาน)](#8-alarm-engine-06-oct)
9. [CHEM Receive Report + Export F-29](#9-chem-receive-report--export-f-29-12-oct)
10. [BellBeast UI batch (Admin tabs, IoT Room, LAB, Index)](#10-bellbeast-ui-batch-12-oct)
11. [Clarifier card + /api/clarifier/summary](#11-clarifier-card-15-oct)
12. [Online-Turbid card + MHxView 10 slots + RW LOAD](#12-online-turbid-card--10-slots-15-oct)
13. [CDS remark parser (เลขหลอดคลอรีน supplier ใหม่)](#13-cds-remark-parser-27-oct)
14. [Task fail callback (นอก site ต้องขึ้น FAIL)](#14-task-fail-callback-30-oct)
15. [PTC newgraph parser (JSON key มี quote)](#15-ptc-newgraph-parser-04-nov)
16. [ขั้นตอน deploy ที่ใช้ได้ผล](#16-ขั้นตอน-deploy-ที่ใช้ได้ผล)
17. [บทเรียน / ข้อควรระวัง (รวมทุก session)](#17-บทเรียน--ข้อควรระวัง)
18. [งานค้างทั้งหมด](#18-งานค้างทั้งหมด)

---

## 0. ภาพรวมระบบ และ timeline

### Repo / path / port

| อะไร | path | port / branch |
|---|---|---|
| **Uroboros** (engine/backend, HttpListener) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | :8888 / `master` |
| **BellBeast** (ASP.NET Razor Pages, UI + proxy) | `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast` | :443 (plain HTTP) / `feat/responsive-dashboard` → ต่อมา `feat/alarm-monitor` |
| Deploy | `C:\Users\peera\OneDrive\Desktop\Fullscale_V2\` (`Uroboros_proj`, `BellBeast_proj`, `Wayfarer_proj`, `DEPLOY_LabVenture`) | — |
| Backup ก่อน deploy | `Fullscale_V2\_backup\...` | — |
| Sidecar (ผู้ผลิตตาราง `SIDECAR_*`) | `C:\Users\peera\OneDrive\Desktop\Sidecar_prj\TruckSidecar` | — |
| MCP server `uroboros` (Claude Code) | `C:\mcp-uroboros\index.js` → ใช้ `/api/claw/*` | — |
| แบบฟอร์ม F-29 ต้นฉบับ | `BellBeast\F-MS-HACCP-กผจ-29 REV04.xlsx` | — |

Script เปิด/ปิดทั้ง stack: `Fullscale_V2\START_FULLSCALE_LOCALHOST.cmd` / `STOP_FULLSCALE.cmd` (ต้อง UAC)

### Timeline

| วันที่ | งาน | repo | สถานะ (ตาม handoff) |
|---|---|---|---|
| 02-Oct | ลบ OpenClaw | ทั้งคู่ | BellBeast commit `5ac7815` |
| 02-Oct | Start all loops / Resume fix / autostart / operator table | ทั้งคู่ | deploy แล้ว; Uroboros commit ใน `757296b` |
| 02-Oct | MHxView responsive | BellBeast | commit `faf29cc`, push แล้ว |
| 02-Oct | Config tab | BellBeast | commit `f4da5c6`, push แล้ว |
| 03-Oct | LAB status dots | ทั้งคู่ | ทดสอบใน scratch แล้ว |
| 03-Oct | RCV38 ERR | Uroboros | deploy + ผู้ใช้ยืนยัน OK |
| 03-Oct | PTC / DPS qry.php + bug #1–17 | BellBeast | deploy แล้ว, ยังไม่ยืนยันบน production |
| ~06-Oct | Alarm engine (223 tests) | Uroboros | ยังไม่ทดสอบหน้างาน; commit ใน `757296b` |
| 12-Oct | CHEM report + F-29, UI batch | ทั้งคู่ | deploy แล้ว |
| 15-Oct | Clarifier, Online-Turbid, 10 slots | ทั้งคู่ | deploy + verify บน live (Online-Turbid) |
| 27-Oct | CDS remark parser | Uroboros | commit `03d0d80`, deploy แล้ว |
| 30-Oct | Task fail callback | Uroboros | deploy แล้ว, **ยังไม่ commit** |
| 04-Nov | PTC newgraph quoted JSON | Uroboros | deploy + ยืนยันบน live; commit `f084276` |

> สถานะ git ปัจจุบัน (06-Nov): commit ล่าสุดของ Uroboros คือ `f084276` (PTC), `757296b` (alarm engine, chem lab backend, startup sequencer, API ใหม่), `03d0d80` (remark). ไฟล์ของงาน Task fail (30-Oct) และงาน CalendarGuard / AlarmTestOverlay / LabVentureDailyTask ยังเป็น uncommitted

---

## 1. ลบ OpenClaw (02-Oct)

**ความเป็นมา**
- ผู้ใช้พบว่า `task_settings` "หาย task" และต้องการเอา OpenClaw (chat/trigger) ออกจากระบบ

**ข้อเท็จจริงที่พบ**
- `task_settings` อยู่ใน `engine_admin.db` ข้าง exe (`AppContext.BaseDirectory`). ไฟล์ใน `bin/Release` เป็นของเก่า; ตัวจริงคือ `Fullscale_V2\Uroboros_proj\engine_admin.db`
- `TaskConfigService.InitializeAsync` (`Uroboros/AdminConfig.cs`) seed แถวที่ขาด / ลบแถวที่ไม่รู้จัก ทุกครั้งที่ start
- ใน production DB เปิดอยู่แค่ `wayfarer.pm.collect`; `Aquadat.ping` / `Operator.refresh` ปิด; `DB_upload` / `MDB_upload` / `DB_download` interval = 10,000,000 ms (ต้องถามผู้ใช้ว่าตั้งใจหรือไม่)

**สิ่งที่แก้**
- Uroboros: ลบ `OpenClawTriggerTask.cs`, เอา `openclaw.trigger` ออกจาก registry/catalog
- BellBeast: ลบ OpenClaw chat services, `Pages/Chat*.cshtml`, `_ChatShell.cshtml`, `wwwroot/js/chat.js`, `App_Data/backend-config.chat2.json`; แก้ `Program.cs`, `backend-config.json`, `_Layout.cshtml`, `README.md`
- **เก็บไว้:** `ClawHandlers.cs` / `/api/claw/*` เพราะ MCP server `uroboros` (`get_current_metrics`, `get_plant_schema`) ใช้อยู่

---

## 2. Start all loops (Startup Sequencer) + แก้ Resume + autostart (02-Oct)

**ความเป็นมาของปัญหา**
- Uroboros boot ในสถานะ paused (`new StageGate(startPaused: true)`)
- `/admin/resume` แค่สลับ flag แต่ `TriggerLoop` เลื่อน `NextRunUtc` ไปข้างหน้าตลอดช่วง pause → หลัง resume ทุก task ต้องรอครบ 1 interval ก่อนรัน
- การ toggle enabled ปิด→เปิด "ดูเหมือนได้ผล" เพราะเขียน `updated_at_unixms = now` ซึ่ง TriggerLoop ถือเป็น hint ให้รันทันที
- `Aquadat.refresh` / `Operator.refresh` ไม่ทำอะไรจนกว่า `Aquadat.ping` จะตั้ง `StageManager.Current = 1`
- `/api/operator/data` ตอบ 500 `no such table: AQ_readings_operator_v1`

**วัตถุประสงค์**
- มีปุ่ม "Start all loops" ที่รัน task ที่ enabled ทีละตัวตามลำดับ (ping ก่อน) แล้ว resume engine
- Resume ต้องรัน task ทันที ไม่ต้องรอ interval
- เปิดเครื่องแล้ว engine start เองได้

**Workflow ก่อน → หลัง**

| | ก่อน | หลัง |
|---|---|---|
| Boot | paused, ต้องกด resume เอง แล้วรอครบ interval | ตั้ง `UROBOROS_AUTOSTART_SEQUENCE=1` → หลัง `UROBOROS_AUTOSTART_DELAY_MS` (default 15000) รัน sequence เอง |
| Resume | flip flag อย่างเดียว | kick ทุก task ภายใน ~1 s (`Aquadat.ping` ก่อน, เว้น 250 ms ต่อ task) |
| Start all | ไม่มี | `POST /admin/sequence/start` → รันทีละ task → `gate.Resume(kick:false)` |
| UI | ไม่มี | MHxView ⚙️ → tab **Engine**: PIN + ▶ Start all loops / ■ Stop + progress |

**รายละเอียดที่แก้ (Uroboros)**
- `StartupSequencer.cs` (ใหม่): รัน enabled task ทีละตัว, `Aquadat.ping` ก่อนแล้วตามลำดับ catalog; timeout ต่อ task = `timeout_override_ms` → spec timeout + 5 s → 120 s; task fail/timeout ไม่หยุด run; Cancel = engine ยัง paused; รันได้ครั้งละ 1 (409)
- `Program.cs`: `StageGate.Resume(bool kick)`, `ResumeEpoch`, `LastResumeKick`; `Scheduler.RunNowAsync` + `TrackedTask` + `RunOutcome` (ok/fail/timeout/canceled); routes `POST /admin/sequence/start|cancel`, `GET /admin/sequence/status`; `/admin/resume` kick (409 ระหว่าง sequence); `/admin/pause` ยกเลิก sequence ด้วย
- `DbDownloadTask`: resume gate เฉพาะถ้าก่อนหน้าไม่ได้ paused; หลังสลับ `data.db` เรียก `AQtable.ResetInitialization()` + `Initialize()`
- `OperatorQueryTask` + `AquadatFast.cs`: `EnsureOperatorTable` ทุกรอบ; `ReadOperatorDataAsync` UNION เฉพาะตารางที่มีจริง (แก้ 500)
- `TriggerLoopcs.cs`: เมื่อ `ResumeEpoch` เปลี่ยน re-seed ทุก job
- Tests: `StartupSequencerTests.cs` (8), `OperatorTableTests.cs` (3) → 171/171 ผ่าน

**รายละเอียดที่แก้ (BellBeast)**
- `Services/EnginePinGuard.cs`: ตรวจ PIN แบบ PBKDF2-SHA256 (`EngineControl:PinPbkdf2` = `pbkdf2$<iter>$<saltHex>$<hashHex>`), ผิด 5 ครั้ง ล็อก 5 นาที/IP
- `Services/EngineAdminService.cs` + `Program.cs`: `POST /api/engine/sequence/start|cancel` (ต้อง PIN; 401 / 429 / 503 / 502), `GET /api/engine/sequence/status`
- `MHxView.cshtml`: modal ⚙️ แบ่ง tab **Layout | Engine**, จุดเหลืองบน ⚙️ เมื่อ engine paused

**Deploy script (`Fullscale_V2`, ไม่อยู่ใน git)**
- `START_FULLSCALE_LOCALHOST.cmd`: `HIDDEN_MODE=0|1` (ตอนนั้น 0 = แสดงหน้าต่าง; production ควรเป็น 1). แก้บั๊ก "หน้าต่างกระพริบแล้วหาย" — quote ของ path หลุดเมื่อมี argument ต่อท้าย → ps1 ไม่รัน
- `START_FULLSCALE_LOCALHOST.ps1`: param `-HiddenMode`, ตั้ง env autostart, start Uroboros/BellBeast/LabVenture, health check หลัง 5 s, log ไป `Fullscale_V2\START_FULLSCALE.log`

**ผลทดสอบ**: boot autostart รัน ping ก่อน → ทีละ task → resume (epoch 1); resume kick ทุก task ใน ~1 s; PIN 401/202/409 ถูก

**ข้อสังเกต**: sequence รันเฉพาะ `enabled = 1` (task ที่ไม่มีแถว = enabled) — ถ้า production ปิดเกือบหมด sequence จะ "ไม่ทำอะไร"

---

## 3. MHxView responsive (02-Oct)

**วัตถุประสงค์**: ให้หน้า MHxView แสดงได้ทั้ง desktop / iPad / iPhone

**ต้นเหตุที่พบ**: container query ใน `site.css` ของการ์ด CHEM/Event/LAB/PTC/CL **ไม่เคยทำงาน** เพราะ specificity เท่ากับ `<style>` inline ของแต่ละ block ที่โหลดทีหลัง

**การออกแบบ / สิ่งที่แก้** (commit `faf29cc`)
- `.bb-slots`: จำนวนคอลัมน์ตามความกว้าง grid (2 คอลัมน์เมื่อการ์ด ≥ 560px), rows `minmax(--card-h, auto)` แทนการล็อก 450px
- กัน Chart.js ขยาย row วนซ้ำ ด้วยกล่องกราฟสูงคงที่ / canvas `position:absolute`
- rule ใหม่ใช้ prefix `.bb-slot section.xxx-block`; ลบ `@media` ใน block; `@container` ต้องอยู่ใน `site.css` เพราะ Razor parse ไม่ได้
- CL Detector scale เป็นภาพเดียว: aspect-ratio 414:290, ขนาดทุกอย่าง `calc(N * var(--u))`, `--u = 100cqi/414`
- CHEM card ใช้ flex-wrap; `site.css` ใช้ `asp-append-version`; top nav เลื่อนแนวนอนได้เมื่อ ≤ 768px

**ผลทดสอบ**: script ตรวจการซ้อน/ตัดขอบที่ 1920/1600/1366/1180/1024/820/600/390 → 0 ปัญหาทั้ง 8 การ์ด, ไม่มี horizontal scroll. **ยังไม่ได้ทดสอบกับข้อมูลจริงและบน iPad/iPhone จริง** (container query ต้อง iOS ≥ 16)

---

## 4. MHxView Settings → Config tab (02-Oct)

**วัตถุประสงค์**: แก้ไฟล์ config ของ Fullscale จากหน้าเว็บได้ และตรวจ path ข้ามโปรเจกต์อัตโนมัติ

**ขอบเขต** (commit `f4da5c6`) — แก้ได้ 5 ไฟล์:
BellBeast `App_Data\backend-config.json` + `appsettings.json`, Uroboros `config_\config.ini` + `appsettings.json`, Wayfarer `appsettings.json`

**การตัดสินใจของผู้ใช้**
- ใช้ registry + editor + consistency check, **ไม่มี master file** (เพราะ Uroboros เขียน token/timestamp ใน `config.ini` และ Wayfarer เขียน `PmSite:Password` ตอน runtime)
- secret แสดงตามจริง ไม่ mask → ต้องใช้ PIN เดียวกับ Engine tab
- `Production:mdb_file_location` เป็น key เลิกใช้ → ไม่ตรวจ แต่ยังอยู่ใน `config.ini`

**รายละเอียด**
- โค้ด: `Services/ConfigEditorService.cs`, `/api/config/*`, `wwwroot/js/MHxConfigEditor.js`, `wwwroot/css/MHxConfigEditor.css`, tests `ConfigEditorTests.cs` (36/36 ผ่าน)
- "Cross-project paths": resolve path ทุกตัวตามโฟลเดอร์ของแอปเจ้าของ, เตือนเมื่อไฟล์ไม่มี / `wayfarer.db` ไม่ตรงกัน, ปุ่ม "Use suggestion"; ตรวจ port ของ `backendBaseUrl` เทียบ `UROBOROS_HTTP_PREFIX`
- Save: ตรวจ sha (409 `file_changed`) → validate (JSON strict) → backup `Fullscale_V2\_backup\config\<Project>\<file>.<stamp>.bak` (เก็บ 20) → เขียนแบบ atomic, คง BOM/CRLF
- Fullscale root หาเองโดยเดินขึ้นจาก ContentRoot หรือ override ด้วย `ConfigEditor:FullscaleRoot`

**ผลที่พบ**: `mdb_file_location` ชี้ไฟล์ที่ไม่มี (`Desktop\data.mdb`) — เป็น key เลิกใช้แล้ว

---

## 5. LAB card status dots (03-Oct)

**ความเป็นมา**: จุดสถานะหน้า `CW1 T … TW4 CL` ในการ์ด LAB (มุมขวาบน) หายไป

**ต้นเหตุ**
- `LabSummaryModule.QueryStatusLatest` ดูเฉพาะ slot 4 ชั่วโมงปัจจุบันของวันนี้ (01,05,09,13,17,21) — ตอน 09:40 หา 09:00 ที่ยังไม่ import → ทั้ง 16 จุดเป็น null
- `LABview.js` จัด null เป็น `"off"` แต่ `_BlockLAB.cshtml` ไม่มี CSS `.status-dot.off` → จุดมองไม่เห็น

**กฎของผู้ใช้**
- เขียว = in control, แดง = out of control (ตรงกับที่กราฟ zone4 แรเงา, ใช้ `getStatusRules` เดิม)
- ใช้ค่าล่าสุดที่ไม่ null ตามรอบ: CW/FW ทุก 4 ชม., TW ทุก 2 ชม.
- ดำ = ไม่มีข้อมูล (หลังหาย้อนหลังแล้ว)

**สิ่งที่แก้**
- Uroboros `LabSummaryModule.cs`: `QueryStatusItems` หาย้อนหลังสูงสุด 6 slot, เพิ่ม `ts_local`; ช่วง 00:xx ใช้ slot ของเมื่อวาน; tests `LabStatusTests.cs` (175/175 ผ่าน)
- BellBeast: `.status-dot.off` (สีดำ), tooltip `"<ts_local>  <value>"` หรือ `"no data"`

**ผลทดสอบ**: exe เดิม reproduce ได้; build ใหม่ → ข้อมูลถึง 07:00 = TW เขียว, CW/FW ดำ; หลัง import 09:00 = เขียวทั้ง 16

**ค้าง**: ยืนยัน slot TW (ใช้ 11:00 แต่ผู้ใช้เขียน "12AM"); dead code `renderStatusGrid`/`dotClass` ใน `_BlockLAB.cshtml`

---

## 6. RCV38 card ERR (03-Oct)

**ความเป็นมา**: การ์ด "RCV38 (ข้ามแม่น้ำ)" ใน TPS block ขึ้น `ERR` และกราฟว่าง

**Data flow**
```
smartmap rcv_set.php?rtu=RCV38&rtu_f=p (HTML + ข้อมูล 4 วัน)
  → task rcv38.refresh → SingleValueDb.RefreshRcvSeriesAsync
  → data.db ตาราง OneValueSeries (source=rcv38, key=p)
  → TpsHandlers.ReadRcv38SeriesAsync (6 ชม.ล่าสุด, bucket 6 นาที)
  → BellBeast TPS_summary.js (≥ 2 จุด = วาดกราฟ, ไม่งั้น ERR)
```

**ต้นเหตุ**
- smartmap เปลี่ยน format เป็น JSON: `const INITIAL_DATASETS = [{..."data":[{"x":"2022-01-01 00:00:59","y":0,"_real_x":"2026-10-03 00:00:59"}]}]` (เดิม `x:'..', y:'..'`)
- regex เดิม match 0 จุด และยังมีปัญหาซ้อน:
  1. `DELETE` ข้อมูลเก่า **ก่อน** fetch/parse → ทุกรอบลบหมดแล้วไม่มีอะไรใส่
  2. คืน `affected=0` ไม่ throw → log `OK` เงียบ
  3. `x` เป็นวันที่ปลอม 2022-01-01 → ต้องใช้ `_real_x`

**สิ่งที่แก้ (`HtmlHookModule.cs`)**
- ลำดับใหม่: fetch → parse → 0 จุดให้ throw → DELETE + INSERT ใน transaction เดียว (fail = ข้อมูลเก่ายังอยู่)
- `ParseRcvInitialDatasets` (ใช้ `_real_x`, fallback `x`) + `ParseRcvLegacyPoints` (format เก่า)
- ลบ class `RcvSeriesRefresher` (dead code)
- Tests `RcvSeriesParseTests.cs` → 177/177 ผ่าน

**ผล**: parse ข้อมูลจริงได้ 4,935 จุด / 4 วัน; deploy แล้ว **ผู้ใช้ยืนยันว่า OK**

**ความหมายสัญญาณ**: `rtu_f=p` ของ RCV38 = **valve % Open** (ไม่ใช่แรงดัน) ตั้งใจแบบนี้ตั้งแต่แอป VB เดิม — ห้ามเปลี่ยน
**ค้าง**: กราฟยังไม่มีหน่วย `%` ใน tooltip/title (ผู้ใช้ยังไม่ตัดสินใจ)

---

## 7. การ์ด PTC / DPS ย้ายไปใช้ SmartMap qry.php (03-Oct)

> ทำใน repo BellBeast

**ความเป็นมา**: การ์ด PTC ไม่มีจุดแรงดัน เพราะ `/api/smartmap` (proxy `rtu_query2.php`) คืน `{}` หลังต้นทางเปลี่ยน format; ต่อมาพบบั๊กเรื่อง dropdown, เส้น upper/lower และค่าค้างหลังเที่ยงคืน

**Endpoint ต้นทาง**: `POST http://172.16.193.162/smartmap/newgraph/qry.php?rtu=UZ5411&rtu_f=p&d1=<date>` → `{ jason_data: [ {x:"2022-01-01 HH:mm:ss", y}, ... ] }` (วันที่ปลอม เวลาถูก, แถวสุดท้ายเป็น `{}`, timestamp ซ้ำได้). สำหรับ UZ5411 `p` = **แรงดัน** (ความหมายของ `p` ขึ้นกับ RTU)

**Workflow ก่อน → หลัง**

| หัวข้อ | ก่อน | หลัง |
|---|---|---|
| แหล่ง PV | `GET /api/smartmap` → `rtu_query2.php` (snapshot ทุก RTU) → `{}` | `GET /api/smartmap/latest?keys=...` → server เรียก `qry.php` ต่อ key, คืนเฉพาะจุดล่าสุด `{ "UZ5411": { t, y } }` |
| เวลาแกน x | `Date.now()` ตอน browser poll | เวลาจริง (time-of-day จาก x + วันนี้ UTC+7) |
| Payload | – | ~50 bytes/รอบ (series ~24 KB/key parse ทิ้งที่ server) |
| สถานะ PTC | bell อย่างเดียว | badge "In control / Out of control" |
| สถานะ DPS | bell อย่างเดียว | จุดสี 8px (เขียว / แดงกระพริบ) + tooltip |
| เจ้าของกราฟ PTC | `BBTrend.js` และ `PTCview.js` คุม canvas เดียวกัน | PTC = `PTCview.js`, DPS = `BBTrend.js` |
| เปลี่ยน dropdown | จุดเก่าค้าง, upper/lower ไม่ reload | ล้างทันที → โหลดใหม่ → วางจุด + badge |

**Bug → Fix**

| # | อาการ | ต้นเหตุ | การแก้ |
|---|---|---|---|
| 1 | PTC ไม่มีจุดแรงดัน | `rtu_query2.php` เปลี่ยนเป็น JSON, regex ไม่ match | ใช้ `qry.php` ผ่าน `/api/smartmap/latest`; regex เดิมรับทั้ง 2 แบบ |
| 2 | วันที่ผิด (2022-01-01) | ต้นทางส่งวันที่ปลอม | ตัด time-of-day ต่อกับวันนี้ |
| 3 | endpoint ใหม่คืน `{}` | เครื่อง th-TH → ปี พ.ศ. 2569 | `InvariantCulture` |
| 4 | แถว `{}` ท้าย array / เวลาซ้ำ | ลักษณะข้อมูล | ข้ามแถวว่าง, เลือกจุดล่าสุด |
| 5 | จุดซ้ำสะสม | ข้อมูล 1 นาทีแต่ poll 5–10 s | x ซ้ำ/ย้อน → อัปเดตค่า ไม่เพิ่มจุด |
| 6 | browser ใช้ JS เก่า | `?v=1` ไม่เปลี่ยน | bump `?v=` |
| 7 | badge DPS ทับคำ "Trend" | การ์ดแคบ ~190px | จุดสี 8px + tooltip |
| 8 | PTC: Latest กับจุด plot ไม่ตรงกัน | dataset ของ key เก่าค้าง; แกน y ไม่รวมจุด PV | dataset เดียวต่อ chart, reset ตอนเปลี่ยน dropdown; ขยายแกน y |
| 9 | PTC: upper/lower ไม่ reload, แกน y รีเซ็ตทุก 2 s | `BBTrend.js` คุมกราฟ PTC ด้วย (flag ร่วม) | แยกเจ้าของกราฟ |
| 10 | Race: response key เก่ามาทับ key ใหม่ | ไม่มี request token | `_bbReqSeq` + `_bbSeriesKey` |
| 11 | Latest ถูกเขียนทับเป็นค่า upper/lower | element เดียวกัน | overlay เป็นเจ้าของ Latest |
| 12 | poller PTC อาจไม่ refresh | timer ผูก scope slot ล่าสุด | poller ทั้ง document |
| 13 | DPS: ปัญหาเดียวกับ #8/#10 | `updateFrame()` ตั้ง y จาก upper/lower | `fitYToExtraDatasets()` + seq/seriesKey |
| 14 | PTC: เส้น upper/lower หายหลังเปิดหน้า 30–60 นาที | ตัด window ตอน fetch เท่านั้น, fetch ใหม่ทุก 3 ชม. | เก็บ raw ใน `canvas._bbRaw`, ตัด window ใหม่ทุก 2 s (`sliceWindow`) |
| 15 | PTC: เส้นหลุดกรอบ y ตอนค่ากระโดด | จุดห่าง 1 ชม. | `sliceWindow` คืน `yBase` รวมค่า interpolate ที่ขอบ |
| 16 | DPS: หลังเที่ยงคืนเส้นค้างค่า 23:59 ทั้งวัน | fetch ครั้งเดียว, วันที่ผูกตอน build | build ใหม่เมื่อวัน/ช่วง 06:00 เปลี่ยน; ข้ามวัน refetch 1 ครั้ง, fail ใช้ชุดเดิม + retry 60 s |
| 17 | JS เก่าหลัง publish | `?v=3` คงที่ | `asp-append-version="true"` |

**ไฟล์ที่แก้ (BellBeast)**: `Program.cs`, `wwwroot/js/ptc_smartmap_overlay.js`, `dps_smartmap_overlay.js`, `PTCview.js`, `BBTrend.js`, `_BlockPTC_oneshot.cshtml`, `_BlockDPS.cshtml`, `MHxView.cshtml`

**ตัดสินใจแล้ว**: แกน y ของ DPS ตั้งใจให้ซูมตาม band upper–lower ณ ตอนนี้ (ผู้ใช้ยืนยัน)

**ผลทดสอบ**: ทดสอบกับข้อมูลจริงบน test server + Node sim (PTC เส้นตาม window, DPS ข้ามวันได้ค่าใหม่). **ยังไม่ยืนยันบน production**

---

## 8. Alarm engine (~06-Oct)

> แผน: `C:\Users\peera\.claude\plans\grill-me-grill-me-hashed-hopper.md` — unit/integration test 223 ตัวผ่าน แต่ **ยังไม่เคยรันกับ engine / BellBeast / RTU จริง**

**หลักการออกแบบ** (จาก memory)
- โหมด FSNL → SYNC (warmup), anomaly แบบ sigma (k ≥ 2), ส่ง payload แบบ level-based, การ ack ทำที่ฝั่ง device, ไม่มี rule แบบ fixed-%

**Task ใหม่**

| task | interval | หน้าที่ |
|---|---|---|
| `metric.history.sample` | 30 s | `metrics_current` (data.db) → `history.db` |
| `Alarm.warmup` | 30 s | คุม `alarm_mode` FSNL → SYNC |
| `alarm.eval` | 30 s | eval rule + ส่ง payload |
| `eventclass.sync` | 120 s | ดึง Event Class จาก LabVenture (`LABVENTURE_URL`, default `http://localhost:8889`) |

**ลำดับทดสอบหน้างาน**
1. **history**: ~1 นาทีหลังรัน `history.db` ต้องมีแถวทุก 30 s (`select stream,param,count(*),max(ts) from metric_history group by 1,2`)
2. **dry-run**: ตั้ง `ALARM_EMIT_DRYRUN=1` → ดู `GET /api/alarm/state` และไฟล์ `alarm_last_payload.json`
3. **FSNL → SYNC**: หลัง `warmup_minutes` (15) และมี window ที่ ready ≥ 1 param → log `[WARMUP] mode=...`; ถ้าค้างดู `rules[].state`
4. **threshold**: rule ใน `alarm_rules.json` มาเป็น `enabled:false` + ค่า placeholder — ตั้งค่าจริงก่อนเปิด (AirP1/2, SVwater_flow, cl_S*/cl_D* ของ CHEM1/2); ไฟล์ reload เองไม่ต้อง restart
5. **anomaly**: ดู `z` ของ flow ช่วงเดินปกติ → ปรับ `k` / `sigma_floor` (ตอนนี้ k=2.0, sigma_floor=50 เป็น placeholder)
6. **ส่งจริง**: เอา `ALARM_EMIT_DRYRUN` ออก → BellBeast room ต้องเห็น device `uroboros-alarm` มี `alarm_mode` + `alarms[]` (หรือใช้ `ALARM_EMIT_PATH`)
7. **lab**: Event Class ต้องมี `source_metric` = `{ "kind": "lab_sample", "configparam_id": N }` หรือ `"lab:N"`
8. **monitor**: `GET /api/alarm/monitor`, `GET /api/metrics/history?stream=RWP1&param=rwp1_flowp1&n=120`

**ค่า default** (`alarm_rules.json` → `mode`): `warmup_minutes 15`, `min_fresh_ratio 0.9`, `stale_sec 300`, `interval_sec 30`, `clear_grace_sec 120`; anomaly window 30 sample, k=2.0 (ต้อง > ~1.73 ไม่งั้น ramp ตอน startup จะ alarm)

**จุดที่ยังต้องเช็คหน้างาน**: รูปแบบ response ของ LabVenture `/labventure/api/eventclass`; BellBeast room รับ JSON ซ้อนได้ไหม; clip id `s_*` ต้อง map กับคลังเสียง; หน่วย flow เป็น m³/h; เวลา lab ตีความเป็นเวลาท้องถิ่น

---

## 9. CHEM Receive Report + Export F-29 (12-Oct)

**วัตถุประสงค์**: รายงานรับสารเคมีที่แสดงถัง / ระดับ / ยอดรวม A+B และ C+D และ export เป็นแบบฟอร์ม F-29

**Workflow**: `WDATA.TICKET1` join `SIDECAR_UNLOAD.TICKET1` → fill จาก `SIDECAR_FILL` → แบ่งตันเข้าแต่ละถัง (แบบเดียวกับ `TruckSidecar/Interpolation.cs`) → ฝั่ง A/B = เฟส 1-2, C/D = เฟส 3-4 → แสดงบนหน้า / export xlsx

**สิ่งที่แก้**
- Uroboros ใหม่: `ChemReportData.cs`, `ChemF29Export.cs` (ClosedXML, 1 sheet ต่อวัน × สาร, เติมเฉพาะคอลัมน์ H,I,J,O), template `templates/F-29_REV04.xlsx`
- `Listener_CHEM.cs`: `/api/chem_report` คืน `Fills[]` + `summary`; `/api/chem_report/export` รับ `format:"xlsx"`; ชื่อไฟล์ใช้ InvariantCulture (เคยออกปี พ.ศ.); `ResolveMediaChemDb()` เลือก `media\chem.db` ถ้าใหม่กว่า snapshot; รองรับ chem.db เก่าที่ไม่มี `TICKET1`
- BellBeast `CHEM_report.cshtml`: เต็มจอ, กล่องค้นหาข้าง banner, วันที่ d-MMM-yyyy, ตาราง 14 คอลัมน์ไม่มี scroll แนวนอน, chips A+B / C+D, ปุ่ม Export F-29, ตัวอักษร 1.1x
- Tests `ChemReportDataTests.cs` → 257 ผ่าน

**ปัญหาที่พบ + แก้**: `config.ini` `download_mdb_file_location` ชี้ไป `bin\Debug\...\media` → report อ่าน chem.db เก่าเดือนเมษา (ไม่มี TICKET1) → เคลียร์ค่า

**ผล 12-Oct-2026**: 6 เที่ยว 87,550 kg, A+B 34.311 t / C+D 53.239 t

---

## 10. BellBeast UI batch (12-Oct)

| งาน | รายละเอียด |
|---|---|
| Admin sub-tabs | `_AdminTabs.cshtml` (Tasks / IoT Room / Alarm Monitor / Audio Library / Fleet) ใส่ทั้ง 5 หน้า, เอา 4 ลิงก์ออกจาก top nav; URL เดิม, `/IotRoom` และ `/AlarmMonitor` ยัง AllowAnonymous |
| /IotRoom | row1 ข้อความ 80% / IoT Room + รายชื่ออุปกรณ์ 20%, row2 ช่องพิมพ์; scroll แนวตั้งได้ |
| LAB card | TW Turbid ใช้เกณฑ์เดียวกับ FW Turbid (`"TW T": max 1`) — มีผลกับแถบสี/ป้าย OK/BAD เท่านั้น ไม่กระทบกล่อง stat 16 จุด/กระดิ่ง (ผู้ใช้ยืนยัน) |
| /Index | checkbox "ทั้งหมด" (เฉพาะหน้าปัจจุบัน, tri-state), "รายการที่เลือก" หน้าละ 10 + Prev/Next |

**ค้าง**: "เลือกทั้งหมด" ข้ามทุกหน้า (รอผู้ใช้); ถ้าจะให้ `/IotRoom`, `/AlarmMonitor` ต้อง login ต้องเช็คอุปกรณ์ที่เปิดแบบ anonymous ก่อน

---

## 11. Clarifier card (15-Oct)

**วัตถุประสงค์**: การ์ดใหม่บน MHxView แสดงภาระน้ำดิบ (RW) และคุณภาพน้ำหลังตกตะกอน (CW1–4) แยกถังย่อย A/B

**สิ่งที่แก้ (BellBeast)**
- ใหม่: `_BlockClarifier.cshtml`, `wwwroot/js/ClarifierView.js` (logic ทั้งหมด, `initWithin`, หลาย instance, settings ใน localStorage `bb_clarifier_settings_v1`)
- ลงทะเบียน key `CLARIFIER` ใน `_SlotRenderer.cshtml`, `MHxView.cshtml`, `MHxView.cshtml.cs` (ไฟล์ codepage ไทยเก่า — แก้แบบ byte-level)
- `GET /api/clarifier/summary` proxy ไป Uroboros; upstream ไม่ตอบ → ใช้ MOCK (ข้อมูล 14-10-2569) + pill "MOCK"

**Layout ปัจจุบัน**
- Row 1: RW LOAD (Turb + Δ, sparkline, TSS/Temp/pH/Alk) | CW TURB TREND
- เอา PACl vs JAR และ JAR TEST ออกตามคำขอ (Uroboros ยังส่ง `dose`/`jar` มา)
- Row 2: CW1–4 แยกถัง A/B (สารเคมีวัด flow รวมแล้วแบ่งด้วยลูกลอย manual → Alk/pH ต่างกันได้): ตาราง `Turb / pH / Alk / ใช้ Alk` × `A | B | A−B`; A−B เหลืองเมื่อ Turb > 1 NTU, pH > 0.1, Alk > 5 mg/L (pH/Alk **ยังไม่ยืนยันกับหน้างาน**)
- สูง 462px ที่ 1920px (เท่าการ์ดอื่น)
- กฎสถานะ: ERR = CW รวมล่าสุด > 5; WARN = ≥ 4.5 หรือ A/B ใดเคย > 5 ในวัน; NC นับจาก CW รวม > 5

**สิ่งที่แก้ (Uroboros)**
- ใหม่ `ClarifierSummaryModule.cs`: อ่าน `lab_import_daily` ของวันล่าสุดที่มี CW turbidity (`?date=` ได้, 404 ถ้าไม่มี); tests `ClarifierSummaryTests.cs` → 270 ผ่าน; e2e กับไฟล์ LAB จริงค่าตรงทุกตัว
- `lab_mapping.json` (ไม่อยู่ใน git) เพิ่ม block `CLARIFIER`: 99901 RW TSS, 99902/99903 jar time, 99911–14 dose Alum, 99921–24 dose PACl, 99941–44 Pre-Cl₂ (แก้ทั้ง dev และ live)

**เหตุการณ์ที่เคลียร์แล้ว**: `FAIL Sheet not found for day: 14` — ไม่ใช่จาก deploy; `DailyLabImporter` อ่าน "เมื่อวาน + วันนี้" เสมอ และไฟล์ Excel มีแค่ sheet 15

**ผล**: live แสดง `LAB 09:00 · 15-10-2569` (ไม่ใช่ MOCK)

---

## 12. Online-Turbid card + 10 slots (15-Oct)

**สิ่งที่แก้**
- **การ์ด ONLINE TURBID** (`_BlockOnlineTurbid.cshtml`, `OnlineTurbidView.js`): 2 แถว × 4 mini chart (เส้นขาว = ค่า, เส้นแดง = ParaMax/ParaMin); toggle `CW-TW` (CW1–4 / TW1–4) และ `CW-AB` (CWnA / CWnB); POST `/api/online_lab` ครั้งเดียวได้ทั้ง 2 โหมด; badge OK / HIGH / LOW / "-"; 🔔 + ⚙️ (refresh 5/10/15 นาที, alert default ปิด, กระดิ่งตรวจทั้ง 12 series)
- **Uroboros** `OnlineLabHandlers.cs`: allowlist TW1–4 เพิ่ม `NTU`, `NTU_ParaMax`, `NTU_ParaMin` (เดิมกรองเหลือแค่ `Post_Chlor*` → TW NTU ไม่ออก). ที่มาข้อมูล: `http://172.16.198.150/api/graph` → `HtmlHookModule.RefreshSourcesFromHtmlAsync2` → `data.db`
- **MHxView 10 slots**: `TPS, DPS, RPS, CHEM, ONLINETURBID, CLARIFIER, EVENT, LAB, CLDETECTOR, PTC`; layout 8 ช่องเดิมที่เซฟไว้ → แทรกช่องใหม่ที่ index 4–5 อัตโนมัติ
- **RW LOAD ขยาย**: ตัวเลขใหญ่ขึ้น, sparkline เติมพื้นที่ + x ticks + จุด

**ผล**: deploy + verify บน live (port 443) แล้ว

**ปัญหาที่พบ**
- **OnlineLab ingest ค้าง**: data.db ล่าสุด `2026-10-12 17:10` ทั้งที่ upstream มีข้อมูลวันนี้ → ต้องตรวจ task `onlinelab.query` (`OnlineLabV2Task`) — ยังไม่แก้
- **Fullscale ดับซ้ำ 4 ครั้ง**: event log พบ BellBeast bind :443 ซ้ำ (instance ซ้อน) — น่าจะเกิดจาก 2 session deploy ทับกัน; ถ้ายังดับเองต้องสืบต่อ
- สมมติฐานที่ยังไม่ยืนยัน: key `CWn` = ค่ารวมทั้งสองถัง

---

## 13. CDS remark parser (27-Oct)

**ความเป็นมา**: หมายเหตุ CDS ใน Aquadat มีเลขหลอดคลอรีนรูปแบบใหม่ของ supplier ใหม่ ซึ่ง parser เดิมจับไม่ได้

**Flow**: task AQUADAT → `RefreshCdsRemarksAsync(today)` → GraphQL `get_transaction_remark` สถานี 15, 62 → รวม remark ทั้งวัน → parse → `FillMissingUnload` → ลบตาราง `AQ_transaction_remark_detail` แล้ว insert ใหม่ → `EVENTHandlers.cs` นับแถวต่อ type ต่อสถานี

**ความรู้โดเมน**
- **Rec** = รับหลอดเต็มจาก supplier, **Ret** = ส่งหลอดเปล่าคืน, **Tiu** = ยกขึ้นไลน์ (ต่อจ่าย), **Unl** = ยกลงจากไลน์ (หลอดหมด); ปกติยกรอบละ 6 หลอดต่อ Line A/B, รับ/คืนรอบละ ~7
- "ยกคลอรีน" ไม่บอกทิศ — ดูจาก ขึ้น/ลง; เคสกำกวม (24/10, 9/10) ยืนยันโดยตามเลขหลอดข้ามวัน → กฎ "ดูบรรทัดถัดไป"
- ผู้ใช้สั่ง: ถ้ามีแต่ยกขึ้น ให้ใส่ Unl หลอก `ZZ100…` จำนวนเท่า Tiu (prefix `AquadatRemarkHelper.DummyUnloadPrefix`)

**สิ่งที่แก้**: `AquadatRemarkHelper.cs` (commit `03d0d80`), tests `AquadatRemarkParseTests.cs` 19 เคสจาก history จริง 1/9–27/10/2569 → 296 ผ่าน; deploy แล้ว

**ข้อจำกัดที่รู้**: เลข 3 หลักโดด ๆ ไม่มีตัวอักษรนำไม่ถูกจับ (จะชน "375 kg"); ยกลงไม่ครบไม่เติม dummy; `FetchLatestRemarkAsync` ชื่อไม่ตรงพฤติกรรม, login ซ้ำ 2 ครั้ง, `Initialize` ถูกเรียก 3 ครั้ง/รอบ (ไม่พัง)

**ค้าง**: ยังไม่ยืนยันกับ Aquadat จริง — ดู log `[AQUADAT] remark rows written = …`

---

## 14. Task fail callback (30-Oct)

**ความเป็นมา**: อยู่นอก site แล้วสั่ง start ทุก task จาก admin page แต่หลาย task ขึ้น **ok** หรือ running แล้วกลับเป็น **idle** แทนที่จะเป็น **fail**

**วัตถุประสงค์**: task ที่ทำงานไม่สำเร็จต้องแสดง FAIL พร้อมเหตุผลใน admin

**ต้นเหตุ** — `Scheduler.RunLoopAsync` นับ ok = `ExecuteAsync` ไม่ throw; admin อ่าน `TaskHealthTracker` (LastOk/LastFail):
1. task จับ exception เอง / log Warn แล้ว return → นับ ok
2. helper กลืน error คืนค่าว่าง (`HtmlHookClient.FetchChannelDataAsync`, `StationApi.FetchDocAsync`)
3. timeout/cancel ไม่เคย `MarkFail` → admin เห็น idle (chem1/2: spec timeout 15 s < HttpClient 20 s; PTC: 18 URL × 20 s > 5 นาที)

**Workflow ก่อน → หลัง**

| | ก่อน | หลัง |
|---|---|---|
| task กลืน error | ok | throw → fail พร้อมเหตุผล |
| spec timeout / ถูก cancel | idle | fail "timeout after N s" / "canceled" |
| inner timeout ที่ไม่มีใครสั่ง | ถือเป็น cancel | fail "inner timeout: …" |
| engine stop | — | ไม่ mark (ถูกต้อง) |

**สิ่งที่แก้**
- `Program.cs` Scheduler: แยก cancel 3 แบบตามตารางข้างบน
- tasks: RWS1/2, TPS, DPS, chem1/2 payload ว่าง → throw; Branch 0 saved → throw; PTC ok=0 → throw และ **ล้ม 3 ครั้งแรกติดกัน → หยุดเร็ว**; Aquadat.ping unreachable → throw; Aquadat.refresh / AquadatFWS.refresh / Operator.refresh stage 0 → throw "Aquadat unreachable (stage=0)." (stage 2 ยัง skip เป็น ok); ส่ง `ct` เข้า `ProcessMultiAsync` (เดิมไม่ส่ง → ค้าง); DB/MDB upload/download error → throw
- `HtmlHookModule.cs`: helper 2 ตัว throw `HttpRequestException` พร้อม url
- `AlarmIo.cs`: `AlarmPublisher.PublishAsync` คืน `bool`; alarm.eval / Alarm.warmup / eventclass.sync throw เมื่อล้ม
- Tests `SchedulerTests.cs` +3 → 302 ผ่าน

**สถานะ**: deploy แล้ว, **ยังไม่ commit**, ยังไม่ยืนยันบนเครื่องจริงนอก site
**ข้อสังเกต**: นอก site log จะมี FAIL ทุกรอบ (ถูกต้องแต่ noisy); ยังเหลือ swallow ที่ไม่ได้แตะ: `BranchFetchService` (รายสาขา), `IotHeartbeatAsync` (ตั้งใจ)

---

## 15. PTC newgraph parser (04-Nov)

**ความเป็นมา**: `ptc.query.once` FAIL 2026-11-04 07:58:30 → `PTC: nothing saved (ok=0, empty=18, fail=0)` (เห็นได้เพราะงาน Task fail callback ข้อ 14)

**ต้นเหตุ**
- `ptc.php?st=MH` ไม่มีลิงก์ gensvg แล้ว → fallback ไป newgraph 18 RTU (ถูกต้อง)
- หน้า newgraph เปลี่ยน point เป็น JSON key มี quote `{"x":"...","y":1.6,"_real_x":...}` (เดิม `{x:'...',y:1.6}`)
- `ExtractJsNumberProperty` / `ExtractJsStringProperty` ใน `PTC.cs` รับแค่ bare key → ทุก dataset ว่าง

**สิ่งที่แก้**: regex รับ `['"]?name['"]?`; แยก `ParseNewGraphHtml` เป็น pure function; tests `PtcParseNewGraphHtmlTests` → PTC 24/24 ผ่าน (commit `f084276`)

**ผล**: deploy แล้ว, ผู้ใช้รัน task **OK 08:07:58**; live `data.db` ตาราง `upper_lower` มี 437 แถว / 18 code
**ค้าง (optional)**: แยก log "หน้าโหลดได้แต่ parse ไม่ได้" ให้ชัดกว่า `no data`. หมายเหตุ: `P050P`, `UZ0106P` มีจุดไม่ตรงชั่วโมงจากต้นทาง — ปกติ

---

## 16. ขั้นตอน deploy ที่ใช้ได้ผล

### Uroboros → `Fullscale_V2\Uroboros_proj`
1. `dotnet publish Uroboros/Uroboros.csproj -c Release -o <scratchpad>\stage\uro`
2. `Get-Process -Name Uroboros` ต้องไม่รัน (process รันแบบ elevated → `Get-CimInstance` ไม่เห็น path; ถ้ารันอยู่ไฟล์จะ busy)
3. backup: `robocopy <live> Fullscale_V2\_backup\Uroboros_proj_before_<tag> /E /XD media token.json /XF *.db *.db-shm *.db-wal`
4. `robocopy <stage> <live> /E /XF appsettings.json` (exit 1–3 = สำเร็จ)
5. `cmp` ทุกไฟล์ใน stage กับ live

**ห้ามทับ**: `appsettings.json` (live ชี้ `..\Wayfarer_proj\Wayfarer.Worker.dll`; repo ผิด path), `data.db`, `history.db`, `engine_admin.db`, `token.json`, `media\`, `config_\`, `operator_configids.json` (live ต่างจาก source)

### BellBeast → `Fullscale_V2\BellBeast_proj`
1. `dotnet publish -c Release -o <scratch>`
2. backup `Fullscale_V2\_backup\BellBeast_proj_<tag>`
3. ให้ผู้ใช้ปิด BellBeast ก่อน (รันแบบ Administrator, agent kill ไม่ได้; dll ถูกล็อก → wwwroot copy ครึ่งเดียว)
4. `robocopy <scratch> <deploy> /E /XD App_Data /XF appsettings.json appsettings.Development.json web.config`

**ห้าม** publish ตรงด้วย `FolderProfile5` (`ExcludeApp_Data=false` ทับ DB/token ใน `App_Data`) และ `-p:PublishProfile=FolderProfile5` จาก CLI ไม่ใช้ PublishUrl

### ทดสอบแยกจาก production
- Uroboros: copy build ไป scratch, เปิดเฉพาะ task ที่อ่านอย่างเดียว; prefix ต้องเป็น `http://+:8888/` (`localhost:8888` ได้ 503 จาก HTTP.sys); process ที่ start ใน sandbox รับ request HTTP.sys ไม่ได้
- BellBeast: `--Kestrel:Endpoints:Http:Url=http://localhost:5077` (หรือ 5078/5099 ถ้าถูกจอง), build แยกต้อง copy `wwwroot` และรัน `BellBeast.exe` (x64) ไม่ใช่ `dotnet BellBeast.dll`
- Config tab: `--ConfigEditor:FullscaleRoot=<copy> --EngineControl:PinPbkdf2=<test hash>`

---

## 17. บทเรียน / ข้อควรระวัง

**เครื่อง / environment**
- เครื่องเป็น **th-TH (ปี พ.ศ.)** → `DateTime.Parse`, `ToString("yyyy...")` ได้ปี 2569 → ใช้ `CultureInfo.InvariantCulture` เสมอ (เกิดบั๊กจริงแล้ว 3 ครั้ง: LAB tests, CHEM export filename, smartmap endpoint)
- อ่าน live DB ด้วย `sqlite3 -readonly` เท่านั้น; อย่ารัน engine จริงเพื่อทดสอบ (task ไปแตะ Google Drive / Aquadat)
- `MHxView.cshtml.cs` เป็น codepage ไทยเก่า — ห้ามเปิด/เขียนด้วย UTF-8 editor ทั้งไฟล์
- ห้าม `sed -i` กับ `Program.cs` บน Git Bash (ลบ CRLF) → ใช้ Edit tool
- Bash + inline python/heredoc ขยาย `\r\n` / `\\` → ทำให้ JS พัง; รัน `node --check` หลังแก้ JS
- PowerShell 5.1 + ps1 ต้อง ASCII-only (no-BOM UTF-8); การ quote cmd → powershell → `Start-Process -Verb RunAs` เปราะบาง

**Frontend**
- ตรวจว่า CSS ทำงานจริงด้วย `getComputedStyle` (specificity เท่ากับ inline `<style>` ที่มาทีหลัง = ไม่ทำงาน)
- slot inject ด้วย `innerHTML` → inline `<script>` ไม่รัน; logic ต้องอยู่ใน `wwwroot/js/*.js` + `initWithin`
- Chart canvas ที่ยืดหดต้อง out-of-flow (`position:absolute`) ไม่งั้น row สูงขึ้นทุกครั้งที่ redraw
- `display:flex` ทับ attribute `hidden` → ต้องมี `[hidden]{display:none!important}`
- ใช้ `asp-append-version` แทน `?v=` คงที่
- หน้า admin / Index ต้อง login — ห้ามกรอกรหัสแทนผู้ใช้; ทดสอบด้วยการ mock `fetch`

**Backend / pattern ที่เจอซ้ำ**
- ต้นทาง smartmap เปลี่ยน format จาก JS literal (`x:'..'`) เป็น JSON (`"x":".."`) **ในหลาย endpoint** (RCV38, rtu_query2, PTC newgraph) — parser ควรรับทั้ง 2 แบบ และต้อง throw เมื่อ parse ได้ 0 แทนการเงียบ
- อย่า DELETE ข้อมูลเก่าก่อน fetch/parse สำเร็จ
- task ที่ล้มต้อง throw ไม่ใช่ log แล้ว return

**Git / deploy**
- ห้ามลบไฟล์ untracked โดยไม่อ่านก่อน; ใช้ `git rm` กับไฟล์ tracked
- working tree มักมีงานหลายเรื่องปนกัน → commit แยกตามเรื่อง, ห้าม `git add -A`
- publish ทุกครั้งเอาทั้ง working tree ขึ้นไป (รวมงานที่ยังไม่ commit)
- 2 session ห้าม deploy BellBeast พร้อมกัน (dll ตัวเดียวกัน, instance ซ้อนทำ :443 ล่ม)
- backup ก่อน deploy และ diff config ทุกครั้ง

---

## 18. งานค้างทั้งหมด

### ต้องยืนยันบนเครื่องจริง / หน้างาน
- [ ] Task fail callback: start Fullscale นอก site → "start all" → ทุก task ที่ต่อ network ขึ้น fail พร้อมเหตุผล (ข้อ 14)
- [ ] Alarm engine: ทดสอบตามเช็กลิสต์ข้อ 8 ทั้งหมด, ตั้ง threshold จริง + ปรับ k / sigma_floor
- [ ] CDS remark: ดู `[AQUADAT] remark rows written` กับข้อมูลจริง (ข้อ 13)
- [ ] PTC/DPS: Ctrl+F5 แล้วเปลี่ยน dropdown, เปิดค้างข้ามช่วงค่ากระโดด และข้ามเที่ยงคืน (ข้อ 7)
- [ ] MHxView responsive บน iPad / iPhone จริงกับข้อมูลจริง (ข้อ 3)
- [ ] Config tab ด้วย PIN จริงบน deploy (ข้อ 4)
- [ ] Clarifier: ไม่มี MOCK, layout A/B ขึ้น (ข้อ 11)

### ต้องถาม / รอผู้ใช้ตัดสินใจ
- [ ] task ไหนควร enabled ใน production `engine_admin.db` (ข้อ 1–2); ตั้ง `HIDDEN_MODE=1`
- [ ] slot TW ของ LAB dots = 11:00 ถูกไหม (ข้อ 5)
- [ ] หน่วย `%` บนกราฟ RCV38 (ข้อ 6)
- [ ] เกณฑ์ A−B ของ Clarifier (pH 0.1, Alk 5); หน่วย Jar PACl vs dose จริง (ข้อ 11)
- [ ] key `CWn` = CW รวม? alert ของ Online-Turbid default เปิดไหม (ข้อ 12)
- [ ] "เลือกทั้งหมด" ข้ามทุกหน้าใน /Index (ข้อ 10)
- [ ] `DailyLabImporter` warn แทน throw เมื่อ sheet เมื่อวานหาย (ข้อ 11)
- [ ] PTC refetch ตอนข้ามเที่ยงคืนเหมือน DPS (ข้อ 7)

### Bug / งานแก้ที่ยังไม่ได้ทำ
- [ ] **OnlineLab ingest ค้างตั้งแต่ 12-Oct 17:10** — ตรวจ task `onlinelab.query` (ข้อ 12)
- [ ] สืบสาเหตุ Fullscale ดับเอง ถ้ายังเกิดโดยไม่มีใคร deploy (ข้อ 12)
- [ ] เอา `mdb_file_location` (legacy) ออกจากโค้ด Uroboros และ `config.ini` (ข้อ 4)
- [ ] `/api/smartmap` timeout → 504 + log บรรทัดเดียว; ตรวจว่า `/api/smartmap` เดิมยังมีคนใช้ไหม
- [ ] ลบ dead code `renderStatusGrid` / `dotClass` ใน `_BlockLAB.cshtml`
- [ ] PTC log แยก "โหลดได้แต่ parse ไม่ได้" (ข้อ 15)

### Commit / push / security
- [ ] Uroboros: commit งาน Task fail callback (แยกจากงาน AlarmTestOverlay / CalendarGuard / LabVentureDailyTask ที่ค้างใน working tree); push `master` (ถามก่อน)
- [ ] BellBeast: commit งานที่ยังค้าง (LAB dots, PTC/DPS, CHEM report, UI batch, Clarifier, Online-Turbid) แยกตามเรื่อง; เปิด PR เข้า `master` เมื่อผู้ใช้สั่ง
- [ ] **Security**: `EngineControl.PinPbkdf2` ถูก push ขึ้น repo public (`peerapatbps/BellBeast`) — hash ของ PIN สั้นถูก brute-force ได้ → ควรเปลี่ยน PIN และย้ายไป env var `EngineControl__PinPbkdf2` / user-secrets; Config tab เปิด secret หลัง PIN 4 หลักบนหน้า anonymous — ควร security review ก่อนเปิดผ่าน Cloudflare tunnel
