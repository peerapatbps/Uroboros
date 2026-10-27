# Handoff 15-Oct-2026 — Clarifier card (MHxViewer) + /api/clarifier/summary, deploys to Fullscale_V2

## สถานะสั้น ๆ
- งาน Clarifier card **deploy ขึ้น `Fullscale_V2` แล้วทั้ง 2 ฝั่ง** (BellBeast_proj + Uroboros_proj + `config_\lab_mapping.json`)
- **ยังไม่ได้ commit** ทั้งสอง repo (working tree มีงานอื่นที่ไม่ได้ commit ปนอยู่ก่อนแล้ว — publish ทุกครั้งเอาทั้ง working tree ขึ้นไปด้วย)
- ตอนจบเซสชัน: ผู้ใช้ **ปิด Fullscale ทั้งหมด** ก่อน deploy BellBeast ครั้งสุดท้าย → ผู้ใช้ต้องรัน `Fullscale_V2\START_FULLSCALE_LOCALHOST.cmd` เอง (ยังไม่ได้ยืนยันว่าเปิดแล้ว/build ล่าสุดทำงานบน live)
- ก่อนปิด live data ไหลจริงแล้ว: card แสดง `LAB 09:00 · 15-10-2569` (ไม่ใช่ MOCK) ผ่าน Uroboros endpoint ใหม่

## Repo / path
| อะไร | path | branch |
|---|---|---|
| BellBeast (web :443) | `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast` | feat/alarm-monitor |
| Uroboros (backend :8888) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | master |
| Deploy | `Fullscale_V2\BellBeast_proj`, `Fullscale_V2\Uroboros_proj` | — |
| LAB sheet ตัวอย่าง (14-10-2569) | `C:\Users\peera\Downloads\LM25691014.xlsx` | — |

Plan (เหตุผลการเลือกพารามิเตอร์ + ข้อสังเกตจากข้อมูล 14 ต.ค.): `C:\Users\peera\.claude\plans\operator-unified-peacock.md`
(layout ในแผนเก่าแล้ว — ดู "Layout ปัจจุบัน" ด้านล่าง)

## งานที่ทำ (ดู diff จริงใน working tree)

### 1. BellBeast — Clarifier block
- ใหม่: `BellBeast/Pages/MHxViewer/_BlockClarifier.cshtml` (+ `.cshtml.cs` ว่าง), `BellBeast/wwwroot/js/ClarifierView.js` (logic ทั้งหมด, `window.ClarifierView.initWithin`, รองรับหลาย instance ต่อหน้า, settings ใน localStorage `bb_clarifier_settings_v1`)
- ลงทะเบียน key `CLARIFIER`: `_SlotRenderer.cshtml`, `MHxView.cshtml` (blocks list + `<script>` + init 2 จุด), `MHxView.cshtml.cs` whitelist (ไฟล์นี้ encoding legacy Thai codepage — แก้แบบ byte-level เท่านั้น)
- `Program.cs`: `GET /api/clarifier/summary` → `ProxyUroborosGetAsync(..., SummaryProxyService.DefaultClarifierPath)` (ค่าคงที่ใหม่ใน `Services/SummaryProxyService.cs`)
- `wwwroot/css/site.css`: container queries ของ `.clr-block` (≤860: phases 2×2, ≤460: top 1 คอลัมน์)
- Upstream ไม่ตอบ/404 → ใช้ MOCK (ข้อมูล 14-10-2569 ใน `getMockData()`) + pill "MOCK"
- Payload contract อยู่ที่หัวไฟล์ `ClarifierView.js`

**Layout ปัจจุบัน (หลังผู้ใช้สั่งแก้ 2 รอบ)**
- Row 1: RW LOAD (Turb + Δ จากรอบแรก, sparkline, TSS/Temp/pH/Alk) | CW TURB TREND (กราฟ flex เติมพื้นที่ที่เหลือ, canvas `position:absolute` กัน Chart.js ดัน row สูงขึ้น)
- **เอา PACl vs JAR และ JAR TEST ออกแล้ว** ตามคำขอ (Uroboros ยังส่ง `dose`/`jar` มา แค่ card ไม่แสดง)
- Row 2: การ์ด CW1–4 แยก **ถังย่อย A/B** (สารเคมีวัด flow รวม แล้วแบ่งเข้าแต่ละถังด้วยลูกลอย manual → Alk/pH ต่างกันได้):
  - ตาราง `Turb / pH / Alk / ใช้ Alk` × `A | B | A−B`; "ใช้ Alk" = RW Alk − Alk ถัง (proxy ปริมาณสารที่ถังได้)
  - A−B เหลืองเมื่อ Turb > 1 NTU, pH > 0.1, Alk > 5 mg/L (`AB_GAP_WARN`, `AB_PH_WARN`, `AB_ALK_WARN` — pH/Alk เป็นค่าที่ผมตั้งเอง **ยังไม่ได้ยืนยันกับหน้างาน**)
  - ล่าง: รวม | Removal, Res Cl₂ | OC rem., FW | Max (A/B สูงสุดของวัน + เวลา)
- ความสูง: ที่ 1920px slot = 462px เท่า LAB/TPS/DPS (เดิม 657px)
- กฎสถานะ: ERR = CW รวมล่าสุด > 5; WARN = ล่าสุด ≥ 4.5 หรือ A/B ใดเคย > 5 ในวัน; NC นับจาก **CW รวม** > 5 เท่านั้น (ตรงกับ "CW1 - CW4 Turbidity" No.NC ในรายงาน)

### 2. Uroboros — /api/clarifier/summary
- ใหม่: `Uroboros/ClarifierSummaryModule.cs` (อ่าน `data.db` → `lab_import_daily` ตาม configparam_id ของวันล่าสุดที่มี CW turbidity; `?date=yyyy-MM-dd` ได้; 404 ถ้าไม่มีข้อมูล; jar ใช้ PACl ถ้ามีผล ไม่งั้น Alum)
- route ใน `Uroboros/Program.cs` ถัดจาก `/api/lab/summary`
- Tests: `Uroboros.Tests/ClarifierSummaryTests.cs` — suite ทั้งหมด 270 ผ่าน; e2e จริง (DailyLabImporter + LM25691014 ใน scratch) ค่าตรง sheet ทุกตัว
- **`lab_mapping.json` (ไม่อยู่ใน git)** เพิ่ม block `CLARIFIER` cfg สังเคราะห์: 99901 RW TSS (M21), 99902/99903 jar time Alum/PACl (C23/J23), 99911–14 dose Alum (X4:AA4), 99921–24 dose PACl (X5:AA5), 99941–44 Pre-Cl₂ (X7:AA7). แก้ทั้ง dev `Uroboros/bin/Debug/net10.0/config_/` (มี `.before_clarifier.bak`) และ live `Fullscale_V2\Uroboros_proj\config_\`

### 3. Deploy บน Fullscale_V2 (ทำ 4 ครั้งวันนี้)
- วิธี: `dotnet publish -c Release -o <scratchpad>` → robocopy ทับ โดย **ไม่ทับ `App_Data` และ `appsettings.json`** (ทั้ง 2 ฝั่ง live appsettings ต่างจาก source โดยตั้งใจ — Uroboros ชี้ Wayfarer path ของเครื่องนี้)
- ต้องหยุด BellBeast ก่อน copy (dll lock; CSS ของ block compile อยู่ใน dll). process ของ Fullscale รันแบบ elevated → ไม่เห็น ExecutablePath
- Backups ใน `Fullscale_V2\_backup\`: `BellBeast_proj_before_clarifier_1510`, `_before_clarifier_layout_1510`, `_before_clarifier_ab_1510`, `Uroboros_proj_before_clarifier_1510` (มี `config_` เดิม)

## เหตุการณ์ที่เคลียร์แล้ว (ไม่ต้องแก้)
- `FAIL Sheet not found for day: 14` ตอน 08:39 — **ไม่ใช่จาก deploy**: `DailyLabImporter` อ่าน "เมื่อวาน + วันนี้" เสมอ (โค้ดเดิม commit `da53077`) และไฟล์ `Desktop\10DailyLab_Oct69.xlsx` ตอนนั้นมีแค่ sheet `15`. ผู้ใช้ยอมรับว่าเป็นที่ไฟล์ และให้ข้ามไป. ข้อเสนอที่ยังค้าง (ผู้ใช้ยังไม่ตอบ): ทำให้ sheet เมื่อวานหายแล้ว warn แทน throw

## ค้าง / ถัดไป
1. ยืนยันบน live หลังผู้ใช้ START: card ไม่มี MOCK, layout A/B ใหม่ขึ้น (อาจต้อง Ctrl+F5)
2. Commit ทั้งสอง repo (เลือกเฉพาะไฟล์ Clarifier — ระวังงานค้างอื่นใน working tree)
3. ยืนยันเกณฑ์ A−B (pH 0.1, Alk 5) กับหน้างาน
4. ยืนยันหน่วย Jar PACl vs dose จริง (Jar แนะนำ 4–6, หน้างานใช้ 15–19 mg/L) — ตอนนี้ไม่แสดงแล้ว แต่ข้อมูลยังส่งมา
5. ถ้าต้องการ: NC ให้นับเกณฑ์อื่น (เช่น CW Res Cl₂ ≤ 0.3); เพิ่ม flow รายถัง/ชั้นตะกอนจาก SCADA เพื่ออธิบายว่าทำไม CW4 แย่ทั้งที่ dose สูงสุด
6. ข้อเสนอ importer tolerant ต่อ sheet เมื่อวานที่หายไป (รอคำตอบผู้ใช้)

## ระวัง
- `MHxView.cshtml.cs` ห้ามเปิด/เขียนด้วย UTF-8 editor ทั้งไฟล์ (codepage Thai เก่า)
- slot ถูก inject ด้วย `innerHTML` → inline `<script>` ใน partial ไม่รัน; logic ต้องอยู่ใน `wwwroot/js/*.js` + `initWithin`
- Chart canvas ที่ยืด/หดตามพื้นที่ต้อง out-of-flow ไม่งั้น row สูงขึ้นทุกครั้งที่ redraw
- ผู้ใช้สื่อสารภาษาไทย; ข้อความบน card สำหรับ operator ใช้ภาษาไทยได้

## Suggested skills
- `code-review` — review diff ของ Clarifier (BellBeast + Uroboros) ก่อน commit
- `run` — เปิด BellBeast dev (`.claude/launch.json` → `bellbeast`, port 5077) ตั้ง slot `CLARIFIER` ผ่าน localStorage `bb.main.slots.v1`
- `dataviz` — ถ้าจะปรับกราฟ/สี/สถานะบน card อีก
- `handoff:handoff` — handoff ถัดไปให้ **append** ลงไฟล์เดิม ไม่เขียนทับ

---

# Session 2 (15-Oct-2026) — Online-Turbid card, 10-slot layout, RW LOAD ขยาย, deploys to Fullscale_V2

## สถานะสั้น ๆ
ทุกอย่างด้านล่าง **deploy ขึ้น Fullscale_V2 แล้ว และ verify บน live (port 443) แล้ว** แต่ **ยังไม่ commit ทั้งสอง repo**. OnlineLab data ใน Uroboros ค้างอยู่ที่ `2026-10-12 17:10` (ingest ไม่เดิน) — ยังไม่ได้แก้

## งานที่ทำ (ดู diff จริงใน working tree)

### 1. BellBeast — การ์ดใหม่ ONLINE TURBID (slot key `ONLINETURBID`)
- ใหม่: `BellBeast/Pages/MHxViewer/_BlockOnlineTurbid.cshtml`, `BellBeast/wwwroot/js/OnlineTurbidView.js` (`window.OnlineTurbidView.initWithin/destroyWithin`)
- wiring: `_SlotRenderer.cshtml` (case), `MHxView.cshtml` (blocks list label "Online-Turbid", `<script>`, initWithin ทั้ง 2 จุด), `MHxView.cshtml.cs` (whitelist — แก้ด้วย sed บรรทัดเดียว, ไฟล์ codepage เก่า), `wwwroot/css/site.css` (`section.otb-block` container query 2 คอลัมน์ ≤860px)
- โครงตาม DPS row4 (Post Chlorination): 2 แถว × 4 mini chart, เส้นขาว = ค่า, เส้นแดง = `_ParaMax/_ParaMin`
- header toggle (จำใน localStorage `otb_mode_v1`):
  - `CW-TW`: บน CW1–4 (source `CWn`, key `CWn`) / ล่าง TW1–4 (source `TWn`, key `NTU`)
  - `CW-AB`: บน `CWnA` / ล่าง `CWnB` (source `CWn`)
- POST `/api/online_lab` ครั้งเดียวดึงครบทั้ง 2 mode (hourWindow 4) → สลับ toggle วาดจาก cache
- badge: ค่าล่าสุด vs ParaMax/ParaMin ล่าสุด → OK / HIGH / LOW / "-" (no data)
- 🔔 + ⚙️ (pattern เดียวกับ ClarifierView): settings ใน localStorage `otb_settings_v1` = refresh 5/10/15 นาที, alertEnabled (**default ปิด** เหมือนการ์ดอื่น), แยกกลุ่ม CW / CW A-B / TW, mute. Bell ตรวจทั้ง 12 series ไม่ใช่แค่ mode ที่โชว์; คลิกกระดิ่ง = mute toggle; tooltip บอก series ที่หลุด
- สมมติฐานที่ยังไม่ยืนยัน: key `CWn` = ค่ารวมทั้งสองถัง

### 2. Uroboros — allowlist TW NTU
- `Uroboros/OnlineLabHandlers.cs` `AllowedKeysBySource` TW1–4 เพิ่ม `NTU`, `NTU_ParaMax`, `NTU_ParaMin` (เดิมกรองเหลือแค่ `Post_Chlor*` → TW NTU ไม่ออก). CW source ไม่อยู่ใน allowlist → key ผ่านหมดอยู่แล้ว
- ที่มาของ key: upstream `http://172.16.198.150/api/graph` → `HtmlHookModule.cs` `RefreshSourcesFromHtmlAsync2` เก็บ `<key>`, `<key>_ParaMax`, `<key>_ParaMin` ลง `data.db` (sources ใน `SingleValueDb.DefaultSources`)

### 3. BellBeast — MHxView 10 slots
- `MHxView.cshtml` `defaultSlots` = `TPS, DPS, RPS, CHEM, ONLINETURBID, CLARIFIER, EVENT, LAB, CLDETECTOR, PTC` (grid/editor/Reset ใช้ความยาวนี้เอง)
- `normalize()`: layout เซฟเก่า 8 ช่อง → แทรก ONLINETURBID/CLARIFIER ที่ index 4–5 (เดิม 5–8 เลื่อนเป็น 7–10); layout สั้นกว่านี้ ช่องที่ขาดใช้ default (ไม่ใช่ EMPTY); layout 10 ช่องที่เซฟเอง → คงลำดับเดิม (ต้อง Layout → Reset → Save ถ้าอยากได้ลำดับใหม่)

### 4. BellBeast — Clarifier RW LOAD ขยาย
- `_BlockClarifier.cshtml` CSS: `.clr-rw-main` flex:1, wrapper ใหม่ `.clr-rw-now`, `.clr-big` clamp(24px, 4.6cqi, 44px), spark flex:1 (canvas absolute), stats row เลข ≤20px + เส้นคั่น
- `ClarifierView.js` spark: แสดง x ticks + จุด (pointRadius 2.5)
- ที่ 1920×1080 ช่องว่างใต้ stats เหลือ 7px

### 5. Deploy Fullscale_V2 (5 ครั้งใน session นี้)
- วิธี: `dotnet publish -c Release -o <temp>` → cmp เทียบกับ live → copy **เฉพาะไฟล์ที่เปลี่ยน** (ไม่ทับ `appsettings.json`, `App_Data`, `*.db`) → `START_FULLSCALE_LOCALHOST.cmd` (UAC)
- Backups ใน `Fullscale_V2\_backup\`: `before_onlineturbid_1510` (BellBeast + Uroboros dll), `before_otb_bell_1510`, `before_10slots_1510`, `before_slot_reorder_1510`, `before_rwload_1510`

## ข้อสังเกต: Fullscale ดับซ้ำ 4 ครั้งใน session นี้
- ก่อน publish ทุกครั้ง พบทั้ง BellBeast + Uroboros ไม่รัน (443/8888 refused) ทั้งที่ start สำเร็จไปแล้ว
- Event log: `BellBeast.exe` 1026 ที่ 09:58, 10:16, 10:26 = **bind :443 ซ้ำ** (instance ซ้อน) ไม่ใช่ตัวหลัก crash; ตัวที่เสิร์ฟอยู่ไม่มี crash event → ถูก stop จากภายนอก
- น่าจะเป็น **Session 1 (Clarifier) deploy ทับกันพร้อมกัน** (ข้างบนเขียนว่าต้องหยุด BellBeast ก่อน copy, deploy 4 ครั้ง) — ถ้ายังดับเองหลังไม่มีใคร deploy ต้องสืบต่อ
- ⚠️ สอง session deploy คนละไฟล์ แต่ `BellBeast.dll` ตัวเดียวกัน → dll ตัวล่าสุดบน live ต้องมีทั้งงาน Clarifier และ Online-Turbid (publish จาก working tree เดียวกัน จึงรวมกันแล้ว ณ ตอนนี้) — ก่อน deploy ครั้งหน้าให้ build จาก working tree ปัจจุบันเสมอ

## ค้าง / ถัดไป
1. **OnlineLab ingest ค้าง**: data.db ล่าสุด `2026-10-12 17:10` แต่ upstream `/api/graph` มีข้อมูลวันนี้ → ดู task `onlinelab.query` (`OnlineLabV2Task` ใน `Uroboros/Program.cs`) ว่าถูก schedule/รันจริงไหม. ตอนนี้ HIGH/LOW/กระดิ่งของ Online-Turbid ตัดสินจากค่าเก่า
2. Commit ทั้งสอง repo — เลือกเฉพาะไฟล์ของงานนี้ (working tree มีงานอื่นค้างเยอะ)
3. ยืนยันกับผู้ใช้: key `CWn` = CW รวม? ต้องการ alert default เปิดไหม?
4. ถ้า Fullscale ยังดับเองโดยไม่มีใคร STOP/deploy → สืบ (Task Scheduler / STOP_FULLSCALE ถูกเรียกจากไหน)

## ระวัง (เพิ่มเติม)
- dev server ของอีก session ถือ `BellBeast/bin/Debug` + port 5077 → preview ของ session นี้ใช้ build แยก `dotnet build -o %TEMP%\bbbuild` + config `bellbeast-alt` (port 5078, รัน `BellBeast.exe` ตรง ๆ — `dotnet BellBeast.dll` ติด architecture mismatch) แล้วลบ config ออกหลังใช้
- preview ไม่ได้ login → `/api/*` redirect ไปหน้า Login; ทดสอบการ์ดด้วยการ mock `window.fetch` ใน page
- Uroboros `data.db` อยู่ข้าง exe (`Fullscale_V2\Uroboros_proj\data.db`) — publish ห้ามทับ

## Suggested skills
- `code-review` — review diff Online-Turbid + slot layout + RW LOAD ก่อน commit
- `run` — เปิด BellBeast (ถ้า 5077 ถูกจองให้ใช้แนวทาง `bellbeast-alt` ข้างบน)
- `dataviz` — ถ้าจะปรับกราฟ/สีของ mini chart
- `handoff:handoff` — handoff ถัดไปให้ **append** ต่อท้ายไฟล์นี้ ไม่เขียนทับ
