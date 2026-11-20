# Handoff 27-Oct-2026 — CDS remark parser (supplier cylinder IDs), deploys to Fullscale_V2

## สถานะสั้น ๆ
- ตัวแยกหมายเหตุ CDS (`AquadatRemarkHelper`) รองรับเลขหลอดคลอรีนของ supplier ใหม่แล้ว — **commit แล้ว** และ **deploy ขึ้น `Fullscale_V2\Uroboros_proj` แล้ว**
- working tree **สะอาด** — งานค้างเก่าทั้งหมดถูก commit แยกเรื่องแล้ว (ดู commits ด้านล่าง), ยังไม่ได้ push
- ตอนจบเซสชัน: **Uroboros.exe ไม่ได้รัน** (ไม่ได้รันอยู่ตั้งแต่ก่อน deploy) → ผู้ใช้ต้องรัน `Fullscale_V2\START_FULLSCALE_LOCALHOST.cmd` เอง
- **ยังไม่ได้ยืนยันกับ Aquadat จริง** — ทดสอบด้วย unit test จากตัวอย่าง history เท่านั้น

## Repo / path
| อะไร | path | branch |
|---|---|---|
| Uroboros (backend :8888) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | master |
| Deploy | `Fullscale_V2\Uroboros_proj` | — |
| Backup ก่อน deploy | `Fullscale_V2\_backup\Uroboros_proj_before_remark_2710` (ไม่รวม *.db / media / token.json) | — |

## Commits
- `03d0d80` feat(remark): parse new supplier cylinder IDs in CDS remarks — รายละเอียดกฎทั้งหมดอยู่ใน commit message
- `757296b` feat: alarm engine, chem lab backend, startup sequencer and new APIs — งานค้างจากเซสชันก่อน ๆ (ไม่ได้แก้ในเซสชันนี้ แค่ commit)

โค้ด: `Uroboros/AquadatRemarkHelper.cs` · เทสต์: `Uroboros.Tests/AquadatRemarkParseTests.cs` (19 เคส, ตัวอย่างจริงจาก history 1/9–27/10/2569) · ทั้ง suite 296 ผ่าน

## Flow (สั้น ๆ)
task AQUADAT (`Program.cs` ~1303) → `RefreshCdsRemarksAsync(today)` → GraphQL `get_transaction_remark` สถานี 15, 62 → รวมทุก remark ของวันต่อสถานี → parse → `FillMissingUnload` → ลบทั้งตาราง `AQ_transaction_remark_detail` แล้ว insert ใหม่ → `EVENTHandlers.cs:200` นับแถวต่อ type ต่อสถานี

## ความรู้โดเมนที่ได้ (ไม่อยู่ในโค้ด)
- Rec = รับหลอดเต็มจาก supplier, Ret = ส่งหลอดเปล่าคืน, Tiu = ยกขึ้นไลน์ (ต่อจ่าย), Unl = ยกลงจากไลน์ (หลอดหมด) — ปกติยกรอบละ 6 หลอดต่อ Line A/B, รับ/คืนรอบละ ~7
- "ยกคลอรีน" = หัวข้อการสลับหลอดบนไลน์ ไม่ได้บอกทิศเอง; ทิศดูจาก ขึ้น/ลง
- เคสกำกวมมีแค่ 2 ครั้งใน history (24/10 = ลง, 9/10 08:00 = รับ) — ยืนยันโดยตามรอยเลขหลอดข้ามวัน → กลายเป็นกฎ "ดูบรรทัดถัดไป"
- "ส่ง tk071…" (18/10) = supplier มาส่ง (Rec) เพราะหลอดชุดนั้นถูกคืนไปแล้ว 16/10
- ผู้ใช้สั่ง: ถ้ามีแต่ยกขึ้น ให้ใส่ Unl หลอก `ZZ100…` จำนวนเท่า Tiu "เพื่อให้ script ยังทำงาน" (ไม่รู้ว่า script ปลายทางตัวไหน — ถ้าต้องกรองออกตอนแสดงผล ใช้ prefix `ZZ` / `AquadatRemarkHelper.DummyUnloadPrefix`)

## ข้อจำกัดที่รู้แล้ว (ยังไม่ได้แก้)
- เลข 3 หลักโดด ๆ ไม่มีตัวอักษรนำ (5/9 "รับ Cl2 7 หลอด 009 111 …") ไม่ถูกจับ — ถ้าจับจะชน "375 kg"
- ยกลงจริงแค่บางส่วน (น้อยกว่ายกขึ้น) → ไม่เติม dummy ให้ครบ (เติมเฉพาะตอน Unl ว่าง)
- `FetchLatestRemarkAsync` ชื่อไม่ตรงพฤติกรรมแล้ว (รวมทุกแถว), login ซ้ำ 2 ครั้ง/รอบ, `Initialize` ถูกเรียก 3 ครั้ง/รอบ — ไม่พัง แค่ซ้ำซ้อน

## งานถัดไปที่น่าจะเป็น
1. ผู้ใช้รัน Fullscale → ดู log `[AQUADAT] remark rows written = …` ว่าวันที่มี รับ/คืน/ยก จำนวนแถว > 0 และ query `SELECT type, value FROM AQ_transaction_remark_detail` ใน `Fullscale_V2\Uroboros_proj\data.db` (อ่านอย่างเดียว)
2. ถ้ามีรูปแบบหมายเหตุใหม่ที่ไม่ถูกจับ → เพิ่มเคสใน `AquadatRemarkParseTests.cs` ก่อน แล้วค่อยแก้ `ClassifyRemarkLine` / `CylinderIdRegex`
3. push `master` (ยังไม่ได้ push — ถามผู้ใช้ก่อน)

## วิธี deploy ที่ใช้ (ได้ผล — ตามแบบ handoff1210/1510)
1. `dotnet publish Uroboros/Uroboros.csproj -c Release -o <scratchpad>\stage\uro`
2. backup: `robocopy <live> Fullscale_V2\_backup\Uroboros_proj_before_<tag> /E /XD media token.json /XF *.db *.db-shm *.db-wal`
3. หยุด Uroboros ถ้ารัน → `robocopy <stage> <live> /E /XF appsettings.json` (exit 1–3 = สำเร็จ)
4. ตรวจ `cmp` ทุกไฟล์ใน stage กับ live
- publish output ไม่มี `operator_configids.json`, `config_\`, DB → ของ live ไม่ถูกแตะ; live `operator_configids.json` **ต่างจาก source โดยตั้งใจ/ยังไม่รู้** — อย่าทับ

## ระวัง
- เครื่องเป็น th-TH (ปี พ.ศ.) → ใช้ InvariantCulture เสมอ
- `appsettings.json` ของ live ต่างจาก source โดยตั้งใจ (path Wayfarer) — ห้ามทับ
- memory: RCV38 = valve %Open, alarm engine design — ดู `MEMORY.md`

## Suggested skills
- `run` — เปิด Uroboros เทียบผลกับ copy ของ data.db (อย่ารันกับ live โดยไม่ถาม)
- `code-review` — ถ้าจะแก้ parser ต่อ ให้ review diff ก่อน deploy
- `scrutinize` — ถ้าผู้ใช้ส่ง response ใหม่มาให้ตรวจว่ากฎยังครอบคลุม
- `handoff:handoff` — ปิดเซสชันถัดไป
