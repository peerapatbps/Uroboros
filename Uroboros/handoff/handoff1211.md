# Handoff 12-Nov-2026: Aquadat.refresh FAIL "Input string was not in a correct format."

## สถานะ
- แก้ใน source แล้ว: build ผ่าน และเทสต์ผ่าน **333 ตัว** (รวมเทสต์ใหม่ 10 ตัว)
- **deploy ขึ้น `Fullscale_V2\Uroboros_proj` แล้ว** เมื่อ 12-Nov 10:27 โดยเทียบไฟล์ด้วย `cmp` ครบ 32 ไฟล์ ไม่พบไฟล์ต่าง และใน DLL มี `TryParseLogicalTs`
- **ยังไม่ได้ยืนยันกับการรันจริง:** ตอน deploy Uroboros ไม่ได้รันอยู่ และยังไม่ได้สตาร์ทใหม่
- **ยังไม่ได้ commit อะไรเลย** (working copy มีงานอื่นค้างอยู่ด้วย ดูหัวข้อ "ข้อควรระวัง")

## อาการ
Task `Aquadat.refresh` ขึ้น `FAIL 2026-11-12 09:05:27` พร้อมข้อความ `Input string was not in a correct format.`

ไม่มี stack trace ให้ดู เพราะ logger ของ Uroboros เขียนออกแค่ console และใน fullscale console ถูกซ่อนไว้

## สาเหตุ
อยู่ใน `Uroboros/AquadatFast.cs` ที่ `AquadatFastCli.AquadatFastQuery`

ใน `ProcessMultiAsync` ขั้น DB write (ประมาณบรรทัด 398–400) มีการเรียก `FilterDataDictionaryForLogicalDay(finalDataDictionary, latestFullDay)` เพื่อกรองเฉพาะแถวของ "วันนี้" ก่อนเขียนลง DB

ภายในฟังก์ชันนั้นเรียก `ParseLogicalTs(d, t)` ซึ่งเดิมเขียนไว้ว่า
```csharp
var d = DateTime.ParseExact(ymd, "yyyy-MM-dd", ...);
var t = TimeSpan.ParseExact(hhmm, @"hh\:mm", ...);   // เข้มงวด
```

ถ้า Aquadat ส่ง `trans_time` มาผิดรูปแม้แถวเดียว เช่น `8:00`, `08:00:00`, `--` หรือชั่วโมงเกิน 23 คำสั่ง `TimeSpan.ParseExact` จะ throw `FormatException` ที่ข้อความว่า "Input string was not in a correct format." ตรงกับที่เห็น แล้วทั้ง task ก็ล้ม

ขั้น pivot ที่อยู่ก่อนหน้า (บรรทัดประมาณ 323–326) ใช้ `NormalizeTimeHHmm` ซึ่งรับรูปแบบหลวมกว่าและข้ามแถวเสียได้ แถวที่ผิดรูปจึงผ่านมาจนถึงขั้น DB write ได้

**ระดับความมั่นใจ:** ข้อสรุปนี้ได้จากการอ่านโค้ด ไม่ได้มาจาก stack trace จริง จุดนี้เป็นจุดเดียวในเส้นทางนี้ที่ throw ข้อความนี้ได้ ส่วน parse ตัวอื่นในไฟล์นี้ใช้ `TryParse` หรือรับ input ที่เราสร้างเอง ยังไม่ได้ดูว่า Aquadat ส่งค่า `trans_time` อะไรมาจริงในรอบ 09:05

ฟังก์ชันนี้ใช้ร่วมกับ `Operator.refresh` และ `AquadatFWS.refresh` ด้วย ทั้งสองจึงล้มได้แบบเดียวกัน และได้ fix นี้ไปพร้อมกัน

## สิ่งที่แก้
- `AquadatFast.cs`: เปลี่ยน `ParseLogicalTs` เป็น `internal static bool TryParseLogicalTs(string ymd, string hhmm, out DateTime ts)`
  - date: ดึง `yyyy-MM-dd` ออกมาด้วย regex จึงรับค่าที่มีเวลาต่อท้ายได้ เช่น `2026-11-12 00:00:00` หรือ `...T...`
  - time: รับ `H:mm`, `HH:mm` และ `HH:mm:ss` ถ้าเป็น `24:00` จะนับเป็น 00:00 ของวันถัดไป ถ้าชั่วโมงเกิน 23 หรือนาทีเกิน 59 จะคืนค่า false
  - ใน `FilterDataDictionaryForLogicalDay` แถวที่ parse ไม่ได้จะถูก `continue` ข้ามไป ไม่ throw
- เทสต์ใหม่ `Uroboros.Tests/AquadatLogicalTsTests.cs` ครอบคลุมรูปแบบที่ต้องรับได้ และรูปแบบที่ต้องคืน false แทนการ throw

## การ deploy ครั้งนี้
ทำตามขั้นตอนใน `handoff_conclude0611.md` §16
- publish ไปที่ scratchpad stage ก่อน แล้วใช้ robocopy ลง live โดยไม่ทับ `appsettings.json`, `alarm_rules.json`, `operator_configids.json`, `token.json`, ไฟล์ `*.db*`, `media` และ `config_`
- backup ตัว live เดิมไว้ที่ `Fullscale_V2\_backup\Uroboros_proj_before_aqts1211`
- **`alarm_rules.json` ใช้ตัวเดิมของ live:** ตัวของ live (7 Nov, 8.9 KB, เลขอยู่ในรูป `3.0`) ใหม่กว่าใน repo (4 Nov, 19.5 KB) ใน repo มีแค่ chem rules เพิ่มเข้ามา (`chem1_cl_s1_high` และอื่นๆ) ซึ่ง `enabled:false` ทั้งหมด และมี `_note: TODO set real limit` ส่วนที่เหลือเหมือนกันทุกอย่าง ถ้าต้องการ chem rules ต้อง merge เข้า live เอง

## ข้อควรระวัง
- งานอื่นที่ยังไม่ได้ commit ขึ้น live ไปพร้อมกับ fix นี้ด้วย ได้แก่ alarm FSNL (`AlarmModel.cs`/`AlarmIo.cs`), `CalendarGuard.cs`, `LabVentureDailyTask.cs`, `AlarmTestOverlay.cs` และ `ST_Calendar.cs` ดูรายการทั้งหมดได้จาก `git status`
- ถ้า live มีปัญหา ให้ rollback ด้วยการ robocopy จาก `_backup\Uroboros_proj_before_aqts1211` กลับไปที่ `Uroboros_proj`

## ขั้นตอนถัดไป
1. สตาร์ทระบบด้วย `Fullscale_V2\START_FULLSCALE_LOCALHOST.cmd` (ต้องกด UAC)
2. รอให้ `Aquadat.ping` ตั้ง `StageManager.Current = 1` ก่อน ถ้ายังไม่ถึง stage นี้ task refresh จะไม่ทำอะไร หรือถ้า stage เป็น 0 จะ throw
3. เรียก `POST /admin/tasks/forcerun` ให้ `Aquadat.refresh` แล้วดูผลที่ `GET /admin/tasks/status` ทำแบบเดียวกันกับ `Operator.refresh` และ `AquadatFWS.refresh`
4. ถ้ายัง FAIL ด้วยข้อความเดิม แปลว่ามีจุดอื่นที่ throw ต้องเอา stack trace จาก console มาดู ไฟล์ที่น่าสงสัยถัดไปคือ `AquadatRemarkHelper.cs` (ขั้น remark ที่อยู่หลัง `ProcessMultiAsync`)
5. ข้อเสนอที่ยังไม่ได้ทำ: ให้ `TaskHealth` เก็บ `ex.ToString()` (stack) ไว้ด้วย หรือให้ logger เขียนลงไฟล์ จะได้ไม่ต้องเดาจากข้อความ error อย่างเดียว
6. commit งานแยกเป็นชุดๆ เมื่อผู้ใช้สั่ง

## Suggested skills
- `run`: ใช้ตอนสตาร์ท Uroboros เพื่อ forcerun และดูผล
- `code-review`: ใช้รีวิว diff ก่อน commit เพราะมีงานหลายชุดปนกันอยู่
- `scrutinize`: ใช้ถ้าต้องไล่จุด throw อื่นใน `AquadatRemarkHelper.cs` หรือ `AQtable`

---

# Handoff 12-Nov-2026 (บ่าย): MDB_download.refresh ค้าง snapshot เก่า (chem_20261105_073418.db)

## สถานะ
- **ผู้ใช้ยืนยันแล้วว่าเครื่อง deploy ทำงานได้** หลัง publish ด้วย fix นี้
- เทสต์ผ่าน 75 ตัว (filter `ChemDownloadSnapshotTests` และ `TaskRegistry`) ส่วนเทสต์ใหม่มี 6 ตัว รอบนี้ไม่ได้รันชุดเทสต์เต็ม
- publish แล้ว (hash ของ `Uroboros.dll` เป็น `1F84620A` ทั้งสองที่)
  - `Desktop\Fullscale_V2\Uroboros_proj` (live บนเครื่อง dev)
  - `Desktop\Uroboros_proj` (ชุดที่ copy มาจากเครื่อง deploy)
- **ยังไม่ได้ commit**

## อาการ
บนเครื่อง deploy snapshot ล่าสุดใน `media\` ยังเป็น `chem_20261105_073418.db` หลังจากนั้นไม่มี snapshot ใหม่ขึ้นมาเลย task ไม่ได้ FAIL แต่ skip ทุกรอบ

## สาเหตุ (ยืนยันจากไฟล์ที่ copy มาจากเครื่อง deploy)
- ใน `config_\config.ini` มีค่า `download_mdb_timestamp=2026-11-12 06:26` และไฟล์ ini ถูกแก้เมื่อ 12-Nov 06:33
- แต่ `media\chem.db.bak` และ `media\chem.current.txt` ยังเป็นของ 5-Nov 11:59 แปลว่า Uroboros ยังไม่ได้ download จริงเลย
  - Uroboros เขียน ini **หลังจาก** download และ activate snapshot สำเร็จแล้วเท่านั้น
- ข้อสรุปคือมีโปรแกรมอื่นเขียน key นี้ลง ini ไฟล์เดียวกัน คาดว่าเป็น app VB ตัวเก่า (ใน ini มี key แบบ legacy อย่าง `token` และ `mdb_file_location`) **ยังไม่ได้ยืนยันว่าเป็นโปรแกรมไหน**
- logic เดิมเทียบแค่ HH:mm ของ ini กับเวลา modifiedTime ของไฟล์บน Drive พอได้ `06:26 == 06:26` ก็ skip ตลอด และเพราะไม่ดูวันที่ ถ้าวันอื่นตรงเวลาเดียวกันพอดีก็จะ skip ผิดเหมือนกัน
- ตรวจแล้ว **ไม่ใช่**สาเหตุ:
  - credentials: `token.json\` ถูก refresh วันนี้ 12:23 แปลว่า auth กับ Drive ใช้ได้
  - `engine_admin.db`: `MDB_download.refresh` มี enabled=1, interval 600000 ms

## สิ่งที่แก้
- `Uroboros/MdbReaderSafe.cs` ส่วน `ChemDownloadModule.RunAsync`: เลิกใช้ ini ตัดสินว่าจะ skip ตอนนี้แปลง Drive modifiedTime เป็น stamp `yyyyMMdd_HHmmss` แล้วเรียก `CheckLocalSnapshot(startupPath, stamp)` ซึ่งคืนค่าหนึ่งในนี้
  - `Active` (`chem.current.txt` ชี้ไปที่ `chem_<stamp>.db` อยู่แล้ว) → skip
  - `PresentNotActive` → activate ไฟล์ที่มีอยู่โดยไม่ download ใหม่ ถ้าไฟล์ validate ไม่ผ่านจะลบทิ้งแล้ว download ใหม่
  - `Missing` (ไม่มีไฟล์ หรือไฟล์ 0 byte) → download
  - ini ยังถูกเขียนต่อ แต่ใช้เป็นข้อมูลอ้างอิงเท่านั้น
- เทสต์ใหม่: `Uroboros.Tests/ChemDownloadSnapshotTests.cs` 6 ตัว รวมกรณีที่จำลองสถานะของเครื่อง deploy และกรณีเวลาตรงกันแต่วันที่ต่างกัน

## การ deploy ครั้งนี้
- ใช้ `dotnet publish -c Release` ไปที่ scratchpad แล้ว robocopy โดยข้าม `appsettings.json`, `alarm_rules.json`, `config.ini` และ `config_\`
  - ตัวที่อยู่ใน live ใหม่กว่า repo และค่าต่างกัน: ใน `appsettings.json` path ของ Wayfarer ต่างกัน และ `alarm_rules.json` เป็นตามที่ระบุไว้ในส่วนบน
- ครั้งแรก copy ไป Fullscale_V2 ล้มเพราะ Uroboros รันอยู่และ lock ไฟล์ไว้ (`Uroboros.exe` และ `Uroboros.dll`) หลังจาก process หยุดแล้วจึง copy ซ้ำและผ่าน
- รอบนี้ **ไม่ได้ backup** live ก่อน copy ถ้าต้อง rollback ให้ใช้ `_backup\Uroboros_proj_before_aqts1211` ซึ่งเป็นชุดก่อนทั้ง fix Aquadat และ fix นี้
- `config.ini` ไม่ได้แก้ เพราะ code ใหม่ไม่ต้องใช้ค่าจาก ini

## ขั้นตอนถัดไป
1. หาว่าโปรแกรมไหนเขียน `download_mdb_timestamp` และ `token` ลง `config_\config.ini` บนเครื่อง deploy ตอนนี้ไม่กระทบ Uroboros แล้ว แต่ควรรู้ว่าตัวไหนเขียน
2. ฝั่ง upload (`MDB_upload.refresh`, [MdbReaderSafe.cs] `ChemUploadModule`) ยังใช้ ini key `timestamp` เดิมอยู่ ถ้ามีโปรแกรมอื่นเขียน ini ด้วยก็อาจเจอปัญหาแบบเดียวกัน ยังไม่ได้ตรวจ
3. `GoogleDriveHelper` (`GoogleDrive.cs:417-425`) เปิด `credentials.json` และ `token.json` ด้วย path แบบ relative กับ CWD ตอนนี้ยังใช้งานได้เพราะ START script ตั้ง `-WorkingDirectory` ไว้ ควรเปลี่ยนเป็น `AppContext.BaseDirectory` (ยังไม่ได้แก้)
4. commit งานแยกเป็นชุดๆ เมื่อผู้ใช้สั่ง โดยชุดนี้มี `MdbReaderSafe.cs` และ `ChemDownloadSnapshotTests.cs`

## Suggested skills
- `code-review`: ใช้รีวิว diff ของ `MdbReaderSafe.cs` ก่อน commit
- `scrutinize`: ใช้ถ้าจะตรวจฝั่ง upload หรือแก้ path ของ credentials
