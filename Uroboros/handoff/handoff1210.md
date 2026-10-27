# Handoff 12-Oct-2026 — CHEM report + F-29, BellBeast UI batch, deploys to Fullscale_V2

## สถานะสั้น ๆ
- งานทั้งหมดในเซสชันนี้ **deploy ขึ้น `C:\Users\peera\OneDrive\Desktop\Fullscale_V2` แล้ว** (Uroboros_proj + BellBeast_proj)
- **ยังไม่ได้ commit** ทั้งสอง repo (และใน working tree มีงานอื่นที่ไม่ได้ commit ปนอยู่ก่อนแล้ว — ดู "ระวัง")
- ตอนจบเซสชัน: **BellBeast.exe รันอยู่ (port 443), Uroboros.exe ไม่ได้รัน** → หน้าที่ดึง backend (ChemReport, LAB card, Alarm Monitor, Proceed Query) จะว่างจนกว่าจะเปิด Uroboros (`Fullscale_V2\START_FULLSCALE_LOCALHOST.cmd` หรือเปิด Uroboros.exe ด้วย env `UROBOROS_HTTP_PREFIX=http://+:8888/`, `UROBOROS_AUTOSTART_SEQUENCE=1`, `UROBOROS_AUTOSTART_DELAY_MS=15000`)

## Repo / path
| อะไร | path | branch |
|---|---|---|
| Uroboros (backend :8888) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | master |
| BellBeast (web :443) | `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast` | feat/alarm-monitor |
| Deploy | `Fullscale_V2\Uroboros_proj`, `Fullscale_V2\BellBeast_proj` | — |
| Sidecar (ผู้ผลิตตาราง SIDECAR_*) | `C:\Users\peera\OneDrive\Desktop\Sidecar_prj\TruckSidecar` | — |
| แบบฟอร์ม F-29 ต้นฉบับ | `C:\Users\peera\OneDrive\Desktop\BellBeast\F-MS-HACCP-กผจ-29 REV04.xlsx` | — |

Plan ของงาน CHEM report: `C:\Users\peera\.claude\plans\c-users-peera-onedrive-desktop-fullscale-swirling-zephyr.md`

## งานที่ทำ (ดู diff จริงใน working tree)

### 1. CHEM Receive Report — ถัง/ระดับ/ยอด A+B, C+D + Export F-29 (Uroboros + BellBeast)
- Uroboros ใหม่: `Uroboros/ChemReportData.cs` (join `WDATA.TICKET1 = SIDECAR_UNLOAD.TICKET1`, fills จาก `SIDECAR_FILL`, ปันตันเข้าแต่ละถังแบบเดียวกับ `TruckSidecar/Interpolation.cs`, side A/B=AB เฟส1-2, C/D=CD เฟส3-4), `Uroboros/ChemF29Export.cs` (ClosedXML, 1 sheet ต่อวัน×สาร, แถวต่อของรถหลายถังไม่ merge — เติมเฉพาะ H,I,J,O), template `Uroboros/templates/F-29_REV04.xlsx` (+ CopyToOutput ใน csproj)
- `Listener_CHEM.cs`: `/api/chem_report` คืน `Fills[]`, `summary`; `/api/chem_report/export` รับ `format:"xlsx"`; ชื่อไฟล์ใช้ InvariantCulture (เครื่องเป็น th-TH → เคยออกปี พ.ศ.); `ResolveMediaChemDb()` = ถ้า `media\chem.db` ใหม่กว่า snapshot ตาม `chem.current.txt` ใช้ chem.db; รองรับ chem.db เก่าที่ไม่มี `WDATA.TICKET1`
- Tests: `Uroboros.Tests/ChemReportDataTests.cs` (มี opt-in `F29_LiveSample_OptIn` ใช้ env `CHEM_REPORT_SAMPLE_DB`, `CHEM_REPORT_SAMPLE_DAY`, `CHEM_REPORT_SAMPLE_OUT`) — suite 257 ผ่าน
- BellBeast `Pages/CHEM_report.cshtml`: เต็มจอ (`content-wide`) เว้นขอบ 10%, กล่องค้นหาอยู่ข้าง banner (สูงเท่ากัน, banner crop), วันที่แสดง d-MMM-yyyy, ตาราง 14 คอลัมน์ไม่มี scroll แนวนอน, chips A+B/C+D (ไม่แสดงจำนวนเที่ยว), ปุ่ม Export F-29, ตัวอักษร 1.1x (ทั้งกล่องค้นหาและ Result)
- ผลตรวจ 12-Oct-2026: 6 เที่ยว 87,550 kg, A+B 34.311 t / C+D 53.239 t

### 2. BellBeast UI อื่น ๆ
- **Admin sub-tabs**: `Pages/Shared/_AdminTabs.cshtml` (Tasks | IoT Room | Alarm Monitor | Audio Library | Fleet), ใส่ในทั้ง 5 หน้า; ลบ 4 ลิงก์ออกจาก top nav ใน `_Layout.cshtml`. URL เดิมไม่เปลี่ยน; `/IotRoom`, `/AlarmMonitor` ยัง AllowAnonymous (ไม่ได้เปลี่ยน auth)
- **/IotRoom**: 2 row — row1 ข้อความ 80% | (IoT Room + รายชื่ออุปกรณ์แนวตั้ง) 20%, row2 ช่องพิมพ์; หน้า scroll แนวตั้งเมื่อสูงเกินจอ
- **LAB card (MHxView)** `wwwroot/js/LABview.js`: TW Turbid ใช้เกณฑ์เดียวกับ FW Turbid (`"TW T": max 1`) — มีผลกับแถบสี+ป้าย OK/BAD ของการ์ดเท่านั้น, **ไม่**มีผลกับกล่อง stat 16 จุด/กระดิ่ง (ผู้ใช้ยืนยันว่าถูกแล้ว)
- **/Index** `Pages/Index.cshtml` + `wwwroot/js/site.js`: checkbox "ทั้งหมด" (เฉพาะแถวในหน้าผลลัพธ์ปัจจุบัน, tri-state), "รายการที่เลือก" หน้าละ 10 + Prev/Page/Next + จำนวนรวม

### 3. Deploy / config ที่เปลี่ยนบน Fullscale_V2
- ทุก deploy **ไม่ทับ `appsettings.json`** (Uroboros live ชี้ Wayfarer `..\Wayfarer_proj\Wayfarer.Worker.dll` ถูกต้อง; ของ source ผิด path)
- `Fullscale_V2\Uroboros_proj\config_\config.ini`: `download_mdb_file_location=` ถูกเคลียร์ (เดิมชี้ `Uroboros\bin\Debug\net10.0\media` → report อ่าน chem.db เก่าเดือนเมษา ไม่มี TICKET1). ผู้ใช้แก้ข้อมูลเองด้วยการรัน task ดึง chem.db
- Backups: `Fullscale_V2\_backup\{Uroboros_proj,BellBeast_proj}_before_chemreport_1210`, `BellBeast_proj_before_admintabs_1210`, `_before_iotlayout_1210`, `_before_index_lab_1210`, `Uroboros_proj_before_chemreport_1210\config_\config.ini.before_dbpath_fix`

## วิธี deploy ที่ใช้ (ได้ผล)
1. `dotnet publish <proj> -c Release -o <scratch>\stage\{uro,bb}`
2. backup ไฟล์ที่จะโดนทับไป `Fullscale_V2\_backup\...`
3. หยุด process (ถ้ารัน) → `robocopy <stage> <Fullscale_V2\X_proj> /E /XF appsettings.json` → `Start-Process ... -WindowStyle Hidden`
- หมายเหตุ: การ Stop-Process ตัวที่รันอยู่เคยโดน auto-mode classifier บล็อก ("Production Deploy") — ผ่านได้เมื่อผู้ใช้สั่ง "re-publish ไป fullscale" ตรง ๆ
- ทดสอบ BellBeast โดยไม่ชน 443: `.claude/launch.json` ใน BellBeast ใช้ `--Kestrel:Endpoints:Http:Url=http://localhost:5077`
- ทดสอบ Uroboros แยก: copy `bin\Debug\net10.0` ไป scratch + `config_\config.ini` `chem_db_path=media\chem.db`; prefix ต้องเป็น `http://+:8888/` (`localhost:8888` ได้ 503 จาก http.sys)

## ระวัง
- Working tree ทั้งสอง repo มีงานอื่นที่ยังไม่ commit (Uroboros: AquadatFast.cs, Program.cs, TpsHandlers.cs ฯลฯ; BellBeast: Fleet, MHxIotAlarm.js, DeviceFleetService ฯลฯ) — **ถูก deploy ติดไปด้วยแล้ว**. ตอน commit ให้แยก commit ตามเรื่อง
- เครื่องเป็น th-TH (Buddhist calendar): `DateTime.Parse`/`$"{d:yyyy}"` ได้ปี พ.ศ. → ใช้ InvariantCulture เสมอ
- หน้า admin/Index ต้อง login — ห้ามกรอกรหัสแทนผู้ใช้; ทดสอบด้วย harness + stub fetch แทน

## งานค้าง / ไอเดียที่เสนอแต่ยังไม่ได้ทำ
- commit งานเซสชันนี้ (แยก: CHEM report/F-29, admin tabs, IoT layout, LAB TW turbid, Index paging)
- "เลือกทั้งหมด" ข้ามทุกหน้าผลลัพธ์ (ตอนนี้แค่หน้าปัจจุบัน) — รอผู้ใช้ตัดสินใจ
- ถ้าจะให้ `/IotRoom`, `/AlarmMonitor` ต้อง login admin ต้องเช็กอุปกรณ์ที่เปิดหน้าแบบ anonymous ก่อน
- เพิ่ม TW1–4 T ในกล่อง stat LAB — ผู้ใช้บอกไม่ต้อง

## Suggested skills
- `code-review` หรือ `scrutinize` — รีวิว diff ก่อน commit (โดยเฉพาะ `ChemReportData.cs`, `ChemF29Export.cs`, `Listener_CHEM.cs`)
- `run` — เปิดแอปตรวจผลจริงหลังแก้
- `anthropic-skills:xlsx` — ถ้าต้องปรับแบบฟอร์ม F-29 ต่อ
- `handoff:handoff` — เขียน handoff รอบถัดไป (**append เท่านั้น ห้าม rewrite ไฟล์เดิม**)
