# Handoff 30-Oct-2026 — Task fail callback (นอก site ต้องเห็น FAIL ไม่ใช่ OK/idle), deploys to Fullscale_V2

## สถานะสั้น ๆ
- ปัญหา: อยู่นอก site, admin page สั่ง start ทุก task (`POST /admin/sequence/start` → `StartupSequencer`) แต่หลาย task ขึ้น **ok** หรือ running แล้วกลับเป็น **idle** แทนที่จะ **fail**
- แก้แล้วทั้งหมด → build ผ่าน, **302 tests ผ่าน**, **deploy ขึ้น `Fullscale_V2\Uroboros_proj` แล้ว** (เทียบไฟล์ครบ, DLL มี string ใหม่)
- **ยังไม่ commit** (ผู้ใช้ยังไม่ได้สั่ง) — ยังไม่ได้ push
- ตอนจบเซสชัน: รัน `STOP_FULLSCALE` ไปแล้ว → **ทั้ง stack หยุดอยู่** (BellBeast, Uroboros, Wayfarer, LabVenture). ผู้ใช้ตอบ "เรียบร้อย" แล้ว — ไม่แน่ใจว่า start กลับหรือยัง ให้เช็ค `Get-Process Uroboros` ก่อน deploy ครั้งต่อไป
- **ยังไม่ได้ยืนยันบนเครื่องจริงนอก site** ว่าทุก task ขึ้น fail (ยืนยันแค่ unit test + string ใน DLL)

## Repo / path
| อะไร | path | branch |
|---|---|---|
| Uroboros (backend :8888) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | master |
| Deploy | `Fullscale_V2\Uroboros_proj` (publish profile `FolderProfile2.pubxml` ชี้ที่นี่) | — |
| Backup ก่อนเซสชันนี้ | `Fullscale_V2\_backup\Uroboros_bin_before_taskfail_3010` (เฉพาะ binaries + json ที่ publish ออกมา) | — |

## วิธี deploy ที่ใช้ (ทำซ้ำได้)
1. `dotnet publish Uroboros/Uroboros.csproj -c Release -o <scratchpad>\uroboros_publish`
2. เช็ค Uroboros ไม่ได้รัน (process รันแบบ elevated → `Get-CimInstance` มองไม่เห็น path; ใช้ `Get-Process -Name Uroboros`) — ถ้ารันอยู่ไฟล์จะ "Device or resource busy"
3. copy ทุกไฟล์ **ยกเว้น `appsettings.json`** — ตัวที่ deploy มี path Wayfarer เฉพาะ site (`..\Wayfarer_proj\Wayfarer.Worker.dll`) ต่างจาก repo (`..\Wayfarer_proj\Wayfarer.Worker\Wayfarer.Worker.dll`) **ห้ามทับ**
4. `alarm_rules.json` ตรงกับ repo (cmp แล้ว) — data.db / history.db / token / media ไม่แตะ
5. `STOP_FULLSCALE.cmd` หยุดทั้ง stack + ขอ UAC — ต้องขออนุญาตผู้ใช้ก่อนรัน

## ต้นเหตุ (หลัก)
`Scheduler.RunLoopAsync` (`Program.cs` ~ช่วง 290–370) นับ **ok = ExecuteAsync ไม่ throw** และ admin `/admin/tasks/status` อ่าน `TaskHealthTracker` (LastOk/LastFail). ปัญหา 3 แบบ:
1. task จับ exception เอง / log Warn แล้ว return → นับ ok
2. helper กลืน error คืนค่าว่าง (`HtmlHookClient.FetchChannelDataAsync`, `StationApi.FetchDocAsync`)
3. **timeout/cancel ไม่เคย `MarkFail`** → admin เห็น idle (chem1/2: spec timeout 15s < HttpClient 20s; PTC: 18 URL × 20s > 5 นาที, และ HttpClient timeout = `TaskCanceledException` ถูก rethrow เป็น cancel)

## สิ่งที่แก้ (ดู `git diff` เป็นหลัก)
- `Program.cs` Scheduler: แยก cancel 3 แบบ — engine stop (ไม่ mark), spec timeout/ถูก Cancel (`MarkFail` "timeout after N s"/"canceled"), inner timeout ที่ไม่มีใครสั่ง (`fail` "inner timeout: …")
- `Program.cs` tasks: RWS1/2, TPS, DPS, chem1/2 payload ว่าง → throw; Branch ไม่กลืน + 0 saved → throw; PTC ไม่กลืน, ok=0 → throw, **ล้ม 3 ครั้งแรกติด → หยุดเร็ว**; Aquadat.ping unreachable → throw (หลัง stage/heartbeat ทำงานแล้ว); Aquadat.refresh / AquadatFWS.refresh / Operator.refresh: **stage 0 → throw "Aquadat unreachable (stage=0)."**, stage 2 → Aquadat/Operator ยัง skip เป็น ok; ส่ง `ct` เข้า `ProcessMultiAsync` ทั้ง 3 ตัว (เดิมไม่ส่ง → timeout หยุดไม่ได้ → ค้าง); DB_upload/download, MDB_upload/download error → throw (Up-to-date/skip ยัง ok)
- `HtmlHookModule.cs`: `FetchChannelDataAsync`, `StationApi.FetchDocAsync` → throw `HttpRequestException` พร้อม url (ยกเว้น cancel จริง)
- `AlarmIo.cs`: `AlarmPublisher.PublishAsync` คืน `bool`; alarm.eval / Alarm.warmup throw ถ้า publish ล้ม; eventclass.sync throw (แต่ cache ยังเก็บของเก่า)
- `Uroboros.Tests/SchedulerTests.cs`: +3 tests (spec timeout / inner timeout / throw vs ok → health)

## ไฟล์ที่ dirty แต่ **ไม่ใช่งานเซสชันนี้** (ค้างจากผู้ใช้ — อย่าเผลอรวม/ทิ้ง)
`Uroboros/AlarmModel.cs`, `Uroboros/MetricsSchemaHandlers.cs`, `Uroboros/AlarmTestOverlay.cs`, `Uroboros.Tests/AlarmTestOverlayTests.cs`, บรรทัด `OverlayAlarmDataSource` ใน `AlarmIo.cs`, `handoff/handoff2710.md` → ตอน commit ให้แยก commit / ถามผู้ใช้

## ข้อควรระวัง
- นอก site log จะมี FAIL ทุกรอบ interval (เช่น Aquadat.ping ทุก 60s) — ถูกต้องตามเจตนา แต่ noisy
- ห้ามใช้ `sed -i` กับ `Program.cs` บน Git Bash — มันลบ CRLF (เกิดแล้วครั้งหนึ่ง แก้คืนด้วย `sed -i 's/$/\r/'`). ใช้ Edit tool
- Task ที่ไม่ได้แก้เพราะ throw ถูกต้องอยู่แล้ว: LAB.import, metric.history.sample, rcv38, onlinelab, Wayfarer
- ยังเหลือ swallow ที่ไม่ได้แตะ: `BranchFetchService` กลืน error รายสาขา (นับจาก savedCount แทน), `IotHeartbeatAsync` (warning เท่านั้น — ตั้งใจ)

## งานถัดไปที่น่าจะเป็น
1. ผู้ใช้ start Fullscale นอก site → admin "start all" → ยืนยันว่าทุก task ที่ต่อ network ขึ้น fail พร้อมเหตุผล (chem ~15s "timeout after 15 s", PTC ~1 นาที "PTC: source unreachable")
2. commit งานนี้ (แยกจากไฟล์ alarm-overlay ที่ค้าง) — ถามผู้ใช้ก่อน, ยังไม่ push
3. ถ้ายังมี task ไหนกลับเป็น idle/ok → ดู log `[TASK] …` ของ task นั้น แล้วไล่ helper ที่มันเรียกหา `catch { return … }`

## Suggested skills
- `code-review` — รีวิว diff ก่อน commit (Program.cs เปลี่ยนเยอะ)
- `run` — ถ้าต้อง launch Uroboros ทดสอบจริง
- `handoff:handoff` — ปิดเซสชันถัดไป
