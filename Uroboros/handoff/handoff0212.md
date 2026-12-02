# Handoff 02/12/2569: Uroboros ↔ LabVenture `Ruby` 755ac42 (apiGate, chem lab, ที่พักข้อมูล stage 0, car_files, ปฏิทิน)

ทำใน Uroboros branch `Sapphire` (ยังไม่ commit — commit เฉพาะเมื่อผู้ใช้สั่ง)
โจทย์เดิมมี 5 ข้อ ทำข้อ 1 เสร็จ ข้อ 2 ตรวจแล้วไม่ต้องแก้ ข้อ 3–5 วิเคราะห์แล้วแต่ยังไม่ได้แก้โค้ด

อ่านประกอบ (ไม่คัดลอกมาซ้ำ):
- `LabVenture\CLAUDE.md` หัวข้อ AquaDAT 1 + 2 together · API access (deny-by-default) · Chem lab · CAR access + attachments
- `LabVenture\handoff\handoff0112.md` หัวข้อ "ต้องปรับฝั่ง Uroboros / deploy"
- `LabVenture\handoff\chem_lab_backend_spec.md`, `LabVenture\server\services\apiGate.js` (`ALLOW`)

## สถานะไฟล์ (ยังไม่ commit)
- **ของ session นี้:**
  - ใหม่: `Uroboros/LabVentureClient.cs` มี 2 class
    - `LabVentureClient`: `BaseUrl` (env `LABVENTURE_URL`), `ServiceKey` (env `LABVENTURE_SERVICE_KEY`), `NewRequest()` เติม header `X-BB-Service-Key`
    - `LabVentureStorage`: `CarFilesDir()` (env `LV_CAR_FILES_DIR`, ไม่ตั้งใช้ `<Uroboros_proj>\..\DEPLOY_LabVenture\server\car_files`), `Probe()`, `ProbeCached()` — **ยังไม่มีใครเรียก**
  - แก้: `Uroboros/LabVentureDailyTask.cs`
    - เพิ่ม `SavedRequest`, `AutoRunRequest`, `LastRequest` (internal, ใช้ใน test)
    - ทุก call ส่ง service key, ถ้าได้ 401 ข้อความ log บอกสาเหตุ
    - param `baseUrl` ของ `FromLastAsync` ไม่ได้ใช้แล้ว ลบได้
  - แก้: `Uroboros/AlarmIo.cs`: `EventClassSyncTask.BuildRequest()` + ใช้ `SendAsync` และเช็ค status
  - ใหม่: `Uroboros.Tests/LabVentureServiceKeyTests.cs` (2 test)
- **ไฟล์ที่ M อยู่ก่อนเริ่ม session (งาน CB เดิม ไม่เกี่ยวกับงานนี้ ห้ามปน commit):** `CbPumpStateAlarmTests.cs`, `CbAlarmFeed.cs`, `CbChecker.cs`, `CbRegistry.cs`, `CbRunner.cs`, `Program.cs`, `cb_config.schema.json`, `handoff/Aquadat2/group_up/tools/cb_group_names.py`
- `dotnet test Uroboros.Tests`: **520/520 ผ่าน**

## 1. การเรียก LabVenture (เสร็จ)
| call | ก่อน | หลัง |
|---|---|---|
| `GET /labventure/api/daily-report/saved` | **401** (ไม่อยู่ใน ALLOW ทำให้ task daily report ไม่เคยได้รัน) | ส่ง key แล้วผ่าน |
| `POST …/daily-report/auto-run`, `GET …/auto-run/last` | ผ่าน ALLOW (route ตรวจ `X-Auto-Key` เอง) | เหมือนเดิม + ส่ง key ด้วย |
| `GET /labventure/api/eventclass` | ผ่านเฉพาะยิงจาก loopback :8889 | ผ่านได้จากที่อื่นด้วย key |
| alarm sink / IoT heartbeat | ยิงไป BellBeast :443 ไม่ได้ไป LabVenture | — |

LabVenture → Uroboros (`/api/chemlab`, `/api/operator/record` ผ่าน BellBeast, `/api/stage`) เป็นขาเข้า ไม่โดน apiGate

## 2. Chem lab (ตรวจแล้ว ไม่ต้องแก้)
- route 32 ตัวตรงกับ mock ทั้งหมด
- รัน differential 100 ขั้นผ่าน `chemLabMock.js` และ `ChemLabService` ผลตรงกันทุก field
  - harness อยู่ที่ `C:\Users\peera\AppData\Local\Temp\claude\660a27d582f6b0a2\c9064c09-b792-476a-9d93-c870598b0bcd\scratchpad\chemdiff\` (scratchpad ของ session ก่อน อาจถูกลบไปแล้ว)
  - วิธีรัน: `node run_mock.js <mockPath> <dir>` → `cd runner && dotnet run -- <dir>` → `node compare.js <dir>`
- จุดที่ต่างจุดเดียว: write ที่ไม่มี actor — mock ได้ 500 (ผูกค่า null ไม่ได้) ส่วน Uroboros ได้ 400 ซึ่งถูกตาม spec → **เป็นงานฝั่ง LabVenture**
- `ChemLabHandlers.LabDbPath` = `chemlab.db` ✓
- **ยังไม่ได้เพิ่ม `ChemLabServiceTests`** (โจทย์สั่งให้ เพิ่ม/อัปเดต) — ที่ควรเพิ่ม:
  1. แยก actor/ts resolution ใน `ChemLabHandlers.HandleAsync` (บรรทัด ~1599–1614) เป็น pure function แล้ว test
     - actor = object `{name, role, bypass}` ใน body
     - fallback ไปใช้ header `X-LabVenture-Actor` (encodeURIComponent)
  2. test ว่าไม่มีตาราง `LAB_*` ถูกสร้างใน chem.db หลังจาก write
  3. test ว่า `reason` ของการย้อนขั้นตอนถูกบันทึกลง `LAB_AUDIT.reason`

## 3. ที่พักข้อมูล stage 0 (ยังไม่แก้)
- ✓ เขียนตาม `configparam_id` + เวลารอบ AquaDAT 1 (`trans_dtm`/`trans_time` จาก LabVenture `routes/operator.js` `/record`)
- ✓ LabVenture ส่งให้ Uroboros เฉพาะงาน v1 ส่วน v2 ยิงตรง
- ✓ LabVenture debounce 2 poll เองแล้ว (`services/stageMonitor.js` `STABLE_POLLS=2`)
- **ต้องทำ:**
  1. **debounce ใน `AquadatPingTask`** (`Program.cs` ~2030–2068)
     - ตอนนี้ ping ล้มครั้งเดียวก็เปลี่ยน 1→0 ทันที
     - แนวทาง: debouncer แบบ **static** (factory สร้าง instance ใหม่ทุกครั้ง) seed ค่าเริ่มจาก `StageManager.Current != 0` และต้องได้ค่าเดียวกัน 2 ครั้งติดจึงเปลี่ยน
     - ping ทุก 60s
     - เพิ่ม test (เช่น `StageGateTests` หรือไฟล์ใหม่)
  2. **`DbDownloadTask`** (`Program.cs` ~1693) `File.Replace` data.db โดยไม่เช็คแถว pending (`synced=0` ใน `AQ_readings_operator_v1` / `AQ_readings_narrow_v2`) ทำให้ข้อมูลช่วง offline หายได้
     - ให้ skip ถ้า `StageManager.Current != 1` หรือ `AQtable.CountPendingAsync(data.db) > 0`
  3. **ต้องให้ผู้ใช้ตัดสินใจ:** `AQ2_WRITE=1|2` (commit `7772f3f`) ส่งคิว v1 ไป v2 ซึ่งขัดกับกฎ "v2 ไม่ queue"
     - `=1` แย่ที่สุด เพราะข้อมูลไม่ไป v1 เลย
     - V4 ตั้งไว้ `0` แล้ว ห้ามเปลี่ยน
  4. (เล็ก) `WritePendingToAquadatAsync` (`AquadatFast.cs` ~2317)
     - format ค่าตัวเลขด้วย InvariantCulture
     - escape `ValueText` เป็น string literal (`JsonSerializer.Serialize`)

## 4. car_files (ยังไม่แก้)
- Uroboros ไม่มีงาน backup/swap `labventure.db`
- `Fullscale_V4\START_FULLSCALE_LOCALHOST.ps1` ส่วน `_deploy_pending` แค่เพิ่ม/ทับไฟล์ ไม่ลบอะไร → `car_files` ปลอดภัย
- **ต้องทำ:**
  - ใน `/health` (`Program.cs` ~2494) เพิ่ม `labventure_car_files = LabVentureStorage.ProbeCached(TimeSpan.FromSeconds(60))`
  - เพิ่ม test ของ `Probe` ด้วย temp dir

## 5. ปฏิทิน (ยังไม่แก้)
- วันที่ที่ส่งให้ LabVenture ใช้ InvariantCulture อยู่แล้ว
- `CalendarGuard.Ensure` รันตอนเริ่ม Main
- **ต้องทำ:** แก้ `AlarmModel.cs:977` ให้ใช้ `string.Create(CultureInfo.InvariantCulture, …)`

## งานฝั่ง LabVenture (ห้ามแก้ถ้าผู้ใช้ไม่สั่ง)
- `chemLabMock.js` `putBottles` ตอนไม่มี actor ได้ 500 ควรเป็น 400 ให้เหมือน Uroboros
- (ไม่บังคับ) เพิ่ม `GET /labventure/api/daily-report/saved` ใน `ALLOW` คู่กับ X-Auto-Key จะได้ไม่ต้องพึ่ง service key

## Deploy V4/V3 (ห้ามใส่ค่าจริงในไฟล์ใดๆ, ห้ามแตะ `Fullscale_V3` ถ้าไม่ได้สั่ง)
- **service key:** ตั้ง env `LABVENTURE_SERVICE_KEY` ของ Uroboros ให้เท่ากับ `BELLBEAST_SERVICE_KEY` ใน `DEPLOY_LabVenture\server\.env`
  - ทางที่ดี: ให้ START script อ่านจาก `.env` แบบเดียวกับ `DAILY_AUTO_KEY` (บรรทัด ~142–149)
  - ยังไม่ได้แก้ START script ของ V4
- คง `AQ2_WRITE=0`
- แนะนำตั้ง `LV_CAR_FILES_DIR` ให้ชี้นอกโฟลเดอร์ deploy ทั้งใน `.env` ของ LabVenture และใน env ของ Uroboros (เพื่อ health)
- ห้ามวาง `labventure.db` ใน `_deploy_pending` โดยไม่มี `car_files` ไปด้วย
- ขั้น publish ดู memory "Fullscale deploy via START" (stage ใน `_deploy_pending` แล้วผู้ใช้รัน `START_FULLSCALE_LOCALHOST.cmd`)

## ข้อห้าม
- ห้าม commit/แสดง key
- ทดสอบ LabVenture ต้องรันด้วย `LINE_CHANNEL_ACCESS_TOKEN= LINE_GROUP_ID=` และ `LV_DB_PATH` / `LV_CAR_FILES_DIR` ชี้ไป scratchpad

## Suggested skills
- `scrutinize` หรือ `code-review`: รีวิว diff ก่อน commit (แยกไฟล์ของงานนี้ออกจากงาน CB ที่ค้างอยู่)
- `security-review`: ตรวจว่าไม่มี key หลุดใน log/test ก่อน commit
- `handoff:handoff`: ตอนจบ session ให้เขียนต่อท้ายไฟล์นี้

---

## อัปเดต 02/12: ข้อ 3 ทำแล้ว (debounce + DB_download guard)

BellBeast `handoff0212.md` (proxy อัปโหลด 32 MiB, KpiQuery, commit `a8d0011`) ไม่กระทบข้อนี้ — BellBeast แค่ส่งต่อ stage ที่ Uroboros ส่งใน IoT heartbeat

- **debounce:** `ReachabilityDebouncer` (ใน `StageManager.cs`, static `StageManager.Ping`)
  - ping ต้องได้ค่าเดียวกัน 2 ครั้งติด (≈ 2 นาที เพราะ ping ทุก 60s) จึงเปลี่ยน stage
  - ค่าเริ่มมาจาก stage ที่โหลดจาก `stage.json` (0 = ติดต่อไม่ได้, 1/2 = ติดต่อได้)
  - `AquadatPingTask` (`Program.cs`) ใช้ค่าที่ผ่าน debounce แล้วตัดสิน 1→0 / 0→1/2 / retry ตอน stage 2
  - log `stable=` + `change pending n/2`
  - heartbeat `aquadat_reachable` และการ throw ของ task ยังใช้ค่า ping จริงตามเดิม
  - ฝั่ง LabVenture debounce อีก 2 poll (30s) ดังนั้นตอนเน็ตหลุดจะใช้เวลาประมาณ 3 นาทีกว่าจะเปลี่ยนไปเขียนผ่าน Uroboros ระหว่างนั้นคิว v1 ของ LabVenture รับไว้ ข้อมูลไม่หาย
- **DB_download guard:** `DbDownloadTask.BlockReasonAsync`
  - ข้าม (log Warn, task ไม่ fail) ถ้า stage ≠ 1 หรือมีแถว `synced=0` ในตาราง `AQ_readings_narrow_v2` / `AQ_readings_operator_v1`
  - นับ pending ไม่ได้ → ข้าม
  - ไม่มีตาราง/ไม่มีไฟล์ → ให้ผ่าน
  - เช็ค 2 รอบ: ก่อน download และหลัง pause/drain ก่อน `File.Replace`
  - แถวปกติได้ `synced` = 1 (default) อยู่แล้ว guard จึงไม่ block งานปกติ
- test ใหม่: `Uroboros.Tests/StageDebounceAndDbGuardTests.cs` (6 ตัว) · `dotnet test` **526/526 ผ่าน**
- ไฟล์ที่แก้เพิ่ม: `Uroboros/StageManager.cs`, `Uroboros/Program.cs` (ส่วน ping + DbDownloadTask — ไฟล์นี้มีงาน CB ค้างอยู่ด้วย ต้องแยก hunk ตอน commit)
- ยังไม่ commit · ยังไม่ publish

### ที่เหลือ
- ข้อ 3: ยังรอผู้ใช้ตัดสินเรื่อง `AQ2_WRITE=1|2` และยังไม่ได้แก้ format ตัวเลข/escape ใน `WritePendingToAquadatAsync`
- ข้อ 2: ยังไม่ได้เพิ่ม `ChemLabServiceTests`
- ข้อ 4: `/health` + car_files
- ข้อ 5: `AlarmModel.cs:977`
- deploy: ตั้ง `LABVENTURE_SERVICE_KEY` ให้ Uroboros (START script V4)

## อัปเดต 02/12: ข้อ 4 ทำแล้ว (`/health` + car_files)

- `GET /health` (Uroboros :8888) เพิ่ม `labventure_car_files`
  - field: `{path, exists, files, bytes, disk_root, disk_free_bytes, disk_total_bytes, error}`
  - ใช้ `LabVentureStorage.ProbeCached` (cache 60s) เดินโฟลเดอร์แบบอ่านอย่างเดียว ไม่สร้าง/ย้าย/ลบอะไร
  - ถ้า error จะใส่ใน field `error` แต่ `/health` ยังตอบ 200
- path ที่ดู:
  - env `LV_CAR_FILES_DIR` ของ process Uroboros (ชื่อเดียวกับฝั่ง LabVenture)
  - ไม่ตั้ง → `<Uroboros_proj>\..\DEPLOY_LabVenture\server\car_files` (โครง Fullscale)
  - ถ้าตั้ง `LV_CAR_FILES_DIR` ใน `.env` ของ LabVenture ให้ชี้นอก deploy ต้องตั้งค่าเดียวกันให้ Uroboros ด้วย (เพิ่มใน START script) ไม่งั้น health จะดูผิดโฟลเดอร์ (`exists:false`)
- test ใหม่: `Uroboros.Tests/LabVentureStorageTests.cs` (3 ตัว) · `dotnet test` **529/529 ผ่าน**
- ไฟล์ที่แก้: `Uroboros/Program.cs` (ส่วน `/health`)
- ยังไม่ commit · ยังไม่ publish

### ที่เหลือ
- ข้อ 2: `ChemLabServiceTests`
- ข้อ 3: รอผู้ใช้ตัดสินเรื่อง `AQ2_WRITE`, ยังไม่ได้แก้ format/escape ใน `WritePendingToAquadatAsync`
- ข้อ 5: `AlarmModel.cs:977`
- START script V4: ตั้ง `LABVENTURE_SERVICE_KEY` และ `LV_CAR_FILES_DIR` (ถ้ามี) ให้ Uroboros

## อัปเดต 02/12: ข้อ 5 ทำแล้ว (ปฏิทิน / InvariantCulture)

- ตรวจทุกจุดที่ส่งวันที่ให้ LabVenture:
  - daily-report (`date`, `StartedAt`) ใช้ Invariant อยู่แล้ว
  - `/api/stage` `serverTsUtc` ใช้ System.Text.Json ISO
  - chemlab fallback ts ใช้ Invariant
  - `operator/record` parse ด้วย Invariant
  - log ที่ใช้ `{x:HH:mm:ss}` เป็นแค่ console ไม่ได้ส่งออก
- แก้ `AlarmModel.cs` (`AlarmEvaluator.SampleReason`): เหตุผล `sample yyyy-MM-dd HH:mm` (ไปถึง LabVenture ผ่าน `/api/alarm/state`) ใช้ InvariantCulture แทน culture ของเครื่อง
- แก้ `AquadatFast.cs` (`AQtable.PendingInputPart`, ใช้ใน `WritePendingToAquadatAsync`) ซึ่งเป็นงานค้างจากข้อ 3
  - ตัวเลขใช้ Invariant (`"R"`)
  - date / time / trans_type / value_text เป็น JSON string literal (escape `"` และ `\`)
  - ค่าที่ส่งยังเหมือนเดิมทุกตัว ถ้าข้อมูลไม่มีอักขระพิเศษ
- `CalendarGuard.Ensure` ยังรันตอนเริ่ม Main เหมือนเดิม จุดที่แก้นี้กันกรณีไม่มี guard (test / tool / thread ที่ตั้ง culture เอง)
- test ใหม่: `Uroboros.Tests/CultureInvariantOutputTests.cs` (3 ตัว ทดสอบภายใต้ th-TH พ.ศ. และ de-DE) · `dotnet test` **532/532 ผ่าน**
- ยังไม่ commit · ยังไม่ publish

### ที่เหลือทั้งหมด
- ข้อ 2: `ChemLabServiceTests` (actor/ts resolution, LAB_* ไม่อยู่ใน chem.db, reason ลง LAB_AUDIT)
- ข้อ 3: ผู้ใช้ตัดสินเรื่อง `AQ2_WRITE=1|2`
- START script V4: ตั้ง `LABVENTURE_SERVICE_KEY` (และ `LV_CAR_FILES_DIR` ถ้ามี) ให้ Uroboros
- commit: แยก hunk ของงานนี้ออกจากงาน CB ที่ค้างใน `Program.cs`

## อัปเดต 02/12: ข้อ 2 เพิ่ม `ChemLabServiceTests` แล้ว

- `Listener_CHEMLAB.cs`: แยกการหา actor/ts ออกจาก `HandleAsync` เป็น `ChemLabHandlers.ResolveActorTs(body, actorHeader, tsHeader, utcNow)` (internal)
  - พฤติกรรมเดิม: body `actor.name` / `ts` มาก่อน → header `X-LabVenture-Actor` (decode) / `X-LabVenture-Ts` → เวลาไทยตอนนี้ (ISO, Invariant)
  - เพิ่ม: actor ว่าง → null
- test ใหม่ 4 ตัวใน `Uroboros.Tests/ChemLabServiceTests.cs`
  - `Undo_Reasons_AreKeptInAudit_WithActorAndProxyTs`: reason ของการแก้ผล / ลบผล / ย้อน final ลง `LAB_AUDIT.reason` · reason ไม่บังคับ · `user`/`ts` มาจาก proxy
  - `LabTables_OnlyInChemlabDb_NeverInChemDb`: ไม่มี `LAB_*` ใน chem.db · `LabDbPath` = `chemlab.db` ข้าง exe
  - `ResolveActorTs_BodyActorObject_FromProxy`: body actor object ชนะ header
  - `ResolveActorTs_HeaderFallback_ForGet_AndClockLast`: GET ใช้ header (ชื่อไทย encode) · ไม่มี actor → null · fallback ts เป็นเวลาไทย ค.ศ. แม้ culture เป็น th-TH
- `dotnet test` **536/536 ผ่าน** · ยังไม่ commit · ยังไม่ publish

### ที่เหลือทั้งหมด
- ข้อ 3: ผู้ใช้ตัดสินเรื่อง `AQ2_WRITE=1|2`
- START script V4: ตั้ง `LABVENTURE_SERVICE_KEY` (และ `LV_CAR_FILES_DIR` ถ้ามี) ให้ Uroboros
- commit: แยก hunk ของงานนี้ออกจากงาน CB ที่ค้างใน `Program.cs`
- ฝั่ง LabVenture (ห้ามแก้ถ้าไม่สั่ง): mock `putBottles` ที่ไม่มี actor ได้ 500 ควรเป็น 400

## อัปเดต 02/12: ผู้ใช้ตัดสินแล้ว + commit

- **`AQ2_WRITE` = TODO ตอน full deploy AquaDAT 2** (ผู้ใช้ตัดสิน 02/12)
  - ตอนนี้ AquaDAT 2 ยังไม่ใช้งานจริง และ deploy ตั้ง `AQ2_WRITE=0` จึงยังไม่มีอะไรไปเข้าคิว
  - เมื่อ AquaDAT 2 full deploy ค่อยแก้ `SyncPendingAsync` / `SyncPendingAquadat2Async` (`Program.cs`) ให้ตรงกับกฎ "v2 เขียนตรงจาก LabVenture ไม่ queue"
    - ห้ามส่งคิว v1 ไป v2 ซ้ำ
    - `=1` ต้องไม่ทำให้ v1 ไม่ได้ข้อมูล
- **mock ตอบ 500 แทน 400 (write ไม่มีผู้บันทึก): ไม่ต้องแก้**
  - ผู้ใช้ประเมินว่า request แบบนี้มาจาก script ที่ยิง brute-force ไม่ใช่การใช้งานจริง (proxy ของ LabVenture ส่ง actor เสมอหลัง login)
  - Uroboros ตอบ 400 อยู่แล้ว
  - ข้อควรระวังที่ยังอยู่ (spec §1): Uroboros :8888 ไม่มี auth ใครเข้าถึง port ได้ก็ปลอม actor ได้ → ควรกันที่ firewall/วง LAN
- commit แล้ว (ดู `git log`) เฉพาะงาน session นี้ — งาน CB ที่ค้าง (`Cb*`, `cb_config.schema.json`, hunk `AquadatQueryTask` ใน `Program.cs`, `cb_group_names.py`) ยังไม่ commit

### ที่เหลือ
- START script V4: ตั้ง `LABVENTURE_SERVICE_KEY` (และ `LV_CAR_FILES_DIR` ถ้ามี) ให้ Uroboros แล้ว publish ผ่าน `_deploy_pending`
- TODO `AQ2_WRITE` ตอน AquaDAT 2 full deploy
