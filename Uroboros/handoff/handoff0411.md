# Handoff 04-Nov-2026 — PTC newgraph parser (quoted JSON keys), deploy to Fullscale_V2

## สถานะสั้น ๆ
- ปัญหา: `ptc.query.once` FAIL 2026-11-04 07:58:30 → `PTC: nothing saved (ok=0, empty=18, fail=0)`
- แก้แล้ว → PTC tests ผ่าน 24/24, **deploy ขึ้น `Fullscale_V2\Uroboros_proj` แล้ว**, ผู้ใช้รัน task ได้ **OK 08:07:58**
- ยืนยันใน live `data.db` (read-only): `upper_lower` มี 437 แถว / 18 code, `scraped_at = 2026-11-04 08:07`
- **ยังไม่ commit / ยังไม่ push** (ผู้ใช้ยังไม่ได้สั่ง)
- ตอนจบเซสชัน: Uroboros บน Fullscale_V2 **รันอยู่** (ผู้ใช้เปิดเองแล้ว)

## Repo / path
| อะไร | path | branch |
|---|---|---|
| Uroboros | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | master |
| Deploy | `Fullscale_V2\Uroboros_proj` (`FolderProfile2.pubxml`) | — |
| Backup ก่อน deploy | `Fullscale_V2\_backup\Uroboros_bin_before_ptcjson_0411` (Uroboros.dll/.pdb ของ 31-Oct) | — |

## ต้นเหตุ
- `ptc.php?st=MH` ไม่มีลิงก์ gensvg แล้ว → `PTC.FetchEmbedSrcListAsync` fallback เป็น newgraph 18 RTU (ถูกต้อง)
- หน้า newgraph (`/smartmap/newgraph/index.php?rtu=...`) เปลี่ยน point เป็น JSON key มี quote: `{"x":"2022-01-01 01:00:00","y":1.6,"_real_x":...}` (เดิม `{x:'...',y:1.6}`)
- `ExtractJsNumberProperty` / `ExtractJsStringProperty` ใน `Uroboros/PTC.cs` รับเฉพาะ bare key → อ่าน `y` ไม่ได้ → ทุก dataset ว่าง → empty=18 → `Program.cs` `PtcQueryOnceTask` throw เพราะ ok=0
- dataset-level key (`_ptcRole:'upper'`, `_trendType:'wd'`) ยังเป็น bare key; `const DATASETS = [` / `const ACTIVE_BASELINE_MODE = "wd"` ยังเหมือนเดิม

## สิ่งที่แก้ (ดู `git diff -- Uroboros/PTC.cs Uroboros.Tests/PtcTests.cs`)
- regex ทั้งสองตัวรับ key แบบ `['"]?name['"]?`
- แยก `internal static ParseNewGraphHtml(string html)` ออกจาก `ExtractUpperLowerFromNewGraphAsync` (pure, test ได้)
- `PtcTests.cs` เพิ่ม `PtcParseNewGraphHtmlTests` (quoted JSON + bare key)

## วิธี deploy ที่ใช้
1. `dotnet publish Uroboros/Uroboros.csproj -c Release -o <scratchpad>\stage\uro`
2. `Get-Process -Name Uroboros` ต้องไม่รัน
3. `cmp` stage กับ live → ต่างแค่ `Uroboros.dll`, `Uroboros.pdb`, `appsettings.json` (ตัวหลัง **ห้ามทับ**, path Wayfarer ต่างโดยตั้งใจ)
4. backup dll/pdb → copy → `cmp` ยืนยัน
- DLL build จาก working tree ทั้งหมด → รวมงานอื่นที่ยังไม่ commit (CalendarGuard, AlarmTestOverlay, LabVentureDailyTask, ฯลฯ ดู `git status`) ไม่ได้เช็คว่า deploy 31-Oct มีงานพวกนี้แล้วหรือยัง

## งานถัดไป
1. commit เฉพาะ `Uroboros/PTC.cs` + `Uroboros.Tests/PtcTests.cs` (ถามผู้ใช้ก่อน; working tree มีงานอื่นค้าง — อย่า `git add -A`)
2. ถ้าเลือก: ทำให้ PTC log แยก "หน้าโหลดได้แต่ parse ไม่ได้" ให้ชัดกว่า `no data` (ตอนนี้ format เปลี่ยนแล้วเงียบจนเป็น empty=18)
3. `P050P` (28 แถว) / `UZ0106P` (25 แถว) มีจุดไม่ตรงชั่วโมง (05:05, 16:06 ฯลฯ) มาจาก source — ปกติ ไม่ต้องแก้

## ระวัง
- เครื่องเป็น th-TH → InvariantCulture เสมอ
- อ่าน live DB ด้วย `sqlite3 -readonly` เท่านั้น
- memory: RCV38 = valve %Open, alarm engine design — ดู `MEMORY.md`

## Suggested skills
- `code-review` — review diff PTC ก่อน commit
- `run` — ทดสอบ Uroboros กับ copy ของ data.db (ไม่ใช่ live)
- `handoff:handoff` — ปิดเซสชันถัดไป
