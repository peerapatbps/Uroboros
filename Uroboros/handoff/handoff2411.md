# Handoff 2026-11-24 — aquadat2 Read/Write/Remark ตาม SOP + E2E

**Branch:** `Ruby` · **สถานะ:** โค้ดเสร็จ, build ผ่าน, unit test 351/351, E2E อ่าน PROD ผ่าน 5/5 งาน · ⛔ **ยังไม่ commit**
**Reference หลัก:** [handoff/Aquadat2/SOP_Aquadat2_Read_Write_Remark.docx](Aquadat2/SOP_Aquadat2_Read_Write_Remark.docx)
ประวัติก่อนหน้า: [00_handoff_step4.md](Aquadat2/00_handoff_step4.md), [00_handoff_step5-remark.md](Aquadat2/00_handoff_step5-remark.md), [06_read_findings.md](Aquadat2/06_read_findings.md)
ดูโค้ดที่เปลี่ยนด้วย `git status` / `git diff` (ไม่ได้คัดลอกมาที่นี่)

---

## 1. ทำอะไรไปแล้ว (ดูรายละเอียดใน diff)

| ไฟล์ | สิ่งที่ทำ |
|---|---|
| **ใหม่** `Uroboros/Aquadat2TransReader.cs` | Read path ตาม SOP §2: `PMisStationList` → `PTransRemPatternList` → `PTransGetNestedheadersPattern` → แถวรูปแบบเดิม `{trans_type, configparam_id, plant_id, trans_dtm, trans_time, trans_value}` · probe `--probe-aq2-read [plant] [types] [yyyyMMdd] [--compare] [--e2e <db>]` |
| **ใหม่** `Uroboros/Aquadat2E2EProbe.cs` | `--probe-aq2-e2e [aquadat,fws,operator,csv,sync] [--send]` รัน task class ตัวจริง + debug print ต่องาน |
| `AquadatFast.cs` | `ProcessMultiAsync` มี branch aquadat2 เมื่อ `AQ2_READ=1` (default ยังใช้ aqFast เดิม) · `FetchOldRowsAsync` สำหรับ compare |
| `Aquadat2Collector.cs` | `Aquadat2Session.GetSharedAsync()` = login ครั้งเดียวต่อ process + backoff 15 นาทีเมื่อ login fail (`AQ2_LOGIN_BACKOFF_MIN`) · write ต้อง `success && statusCode=="C"` |
| `Aquadat2RemarkCollector.cs` | ตรวจ `success==true` ทุกหน้า |
| `Program.cs` | remark/sync ใช้ shared session · timeout Aquadat.refresh/FWS = 5 นาทีเมื่อ `AQ2_READ=1` · dispatch `--probe-aq2-read`, `--probe-aq2-e2e` · `SyncPendingAquadat2Async` เป็น `internal` (อยู่ใน class `AquadatPingTask`) |
| Tests | ใหม่ `Aquadat2TransReaderTests.cs` · แก้ `AquadatLogicalTsTests.cs` ให้ใช้ InvariantCulture (เดิมพังบนเครื่องปฏิทินไทย) |

กฎ SOP ที่ implement แล้ว: ช่อง 00:00 `className=yesterday` → ใช้เป็น (วันก่อน, 24:00) เฉพาะเมื่อไม่ได้ดึงวันก่อน, ตัดช่องว่าง, dedup (วัน,_id,_time), วันที่ ค.ศ., เว้นระยะ call (`AQ2_READ_DELAY_MS`=150), ข้าม pattern ที่ไม่มี cfg ที่ต้องใช้ (cache 6 ชม.), WriteDbOnly ดึงแค่วันสุดท้าย, pattern ที่ `transType` ว่างรับประเภทหลักของสถานี (เจอจริงที่สถานี 19/20)

Env วินิจฉัย: `AQ2_READ_DIAG=1` (list ทุก pattern), `AQ2_READ_FORMULA=1` (รวม formula pattern), `AQ2_COMPARE_DUMP=<dir>` (dump CSV old/new)

## 2. ผล E2E (2026-11-24, รันใน copy ของ bin ที่ scratchpad, sync = dry-run)

| งาน | ผล | สรุป |
|---|---|---|
| Aquadat.refresh | PASS 53s | 59 pattern → narrow_v2 663 แถว (CDS/RWS/TPS/FWS) + remark detail 12 แถว |
| AquadatFWS.refresh | PASS 8s | FWS_v2 78 แถว (13 pattern ถูกข้ามด้วย cache) |
| Operator.refresh | PASS 35s | operator_v1 1,538 แถว 5 ประเภท (ต้อง copy `operator_configids.json` ไปไว้ข้าง exe — ไม่ได้ถูก copy ไป bin อัตโนมัติ) |
| /api/process CSV | PASS 3s | 48 แถวข้อมูล + meta header |
| Sync (write) | PASS dry-run | pending 0, session OK — **ยังไม่เคยยิง PROD** |

Compare กับ API เดิม: RWS 23 พ.ย. match 1,322 / diff 87 (กระจุก cfg 3,6,7,9,13,45,49,50,55,56 — ระบบเดิมมีค่ารายชั่วโมงแบบ SCADA, aquadat2 มีค่ารายสองชั่วโมงของ operator; 24:00 ตรง) · DPS+QWS match 825 / diff 0 / onlyOld 368

## 3. งานค้าง (focus ของ session ถัดไป)

1. **⚠️ ช่องโหว่ DPS/QWS ใน Aquadat.refresh** — narrow_v2 ไม่มีแถว DPS/QWS จาก aquadat2
   - สถานะปั๊ม DPS (cfg 816/829/842/857) และ flow/pressure รายชั่วโมง DPS/TPS อยู่ใน **formula pattern** เท่านั้น (258, 254) ซึ่ง SOP ให้ตัด และค่าที่ได้ไม่ตรงระบบเดิม (เช่น cfg 830)
   - QWS แล็บ (887, 888, 1044, 1067…) ยังขาด — อาจยังไม่ได้บันทึกของวันนั้น หรืออยู่ที่อื่น
   - ต้องถามผู้ดูแล aquadat2 ว่าค่าเหล่านี้อ่านจาก endpoint ไหน ก่อนเปิด `AQ2_READ=1` ใน production
2. **AQ2_MAX_TRIES default** — ถ้าไม่ตั้ง env โค้ดจะวนรหัส rotation สูงสุด 9 ครั้งต่อ AD (เสี่ยง lockout, ขัด SOP) · user ถูกถามว่าจะตั้ง default = 1 หรือไม่ — **ยังไม่ได้คำตอบ** (หมายเหตุ: user บอกว่าได้แก้ feature login ไปแล้วเอง — ตรวจ `Aquadat2LoginProbe.cs` ก่อนแก้)
3. **PROD write test** — `--probe-aq2-e2e sync --send` แก้ข้อมูลจริง ต้องขอ user อนุมัติก่อน และใช้ค่าที่แก้คืนได้
4. CSV: ช่อง 00:00 ของวันแรกในช่วงเป็น 0 — น่าจะเหมือนพฤติกรรมเดิม ยังไม่ได้เทียบ
5. `LabVentureDailyTask.cs:172` ยังใช้ token จาก aquadat เดิม (`LoginToAPI`) ส่งให้ service ภายนอก — ยังไม่ได้ย้าย
6. **Commit** ทั้งหมดบน `Ruby` (ยังไม่ได้ commit; ไฟล์ untracked เดิมจาก session ก่อนก็ยังอยู่ เช่น `Aquadat2ReadGuessProbe.cs`, `handoff/Aquadat2/kit/`)

## 4. วิธีรันซ้ำ

```powershell
dotnet build Uroboros.Tests/Uroboros.Tests.csproj; dotnet test Uroboros.Tests/Uroboros.Tests.csproj --no-build
# E2E: copy bin ไปโฟลเดอร์แยกก่อนเสมอ (task จะล้าง/เขียน data.db ในโฟลเดอร์ exe) + copy operator_configids.json
$env:AQ2_MAX_TRIES=1; .\Uroboros.exe --probe-aq2-e2e
.\Uroboros.exe --probe-aq2-read MS RWS 20261123 --compare
```

## 5. ข้อควรระวัง
- Credential อยู่ใน `media/aquadat2.ini` [LOGIN] (บัญชี `water.mwa\<user>`) — **ห้ามพิมพ์/commit รหัส**; ตั้ง `AQ2_MAX_TRIES=1` ทุกครั้งที่ทดสอบ
- ทุก endpoint เป็นเส้นทางภายในของหน้าเว็บ ไม่ใช่ API ทางการ (SOP บทที่ 3)
- เครื่องตั้งปฏิทินไทย: parse/format วันที่ต้องใช้ InvariantCulture

## 6. Suggested skills
- **`code-review`** (medium) — review diff บน `Ruby` ก่อน commit (branch ใน ProcessMultiAsync, shared session lifecycle, pattern cache)
- **`run`** — ถ้าจะรัน engine เต็มเพื่อดู Aquadat.refresh ตามรอบจริง
- **`grill-me`** — ใช้คุยกับ user เรื่องการตัดสินใจ formula pattern / DPS-QWS ก่อนลงมือ
- **`handoff:handoff`** — อัปเดตเอกสารนี้เมื่อจบ session
