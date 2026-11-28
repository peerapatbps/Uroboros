# Handoff 27/11/2026 — cb.runner "OK" ทั้งที่อยู่นอกไซต์

Branch `Sapphire` · ยังไม่ได้ push · ต่อจาก [Aquadat2/group_up/handoff2611.md](Aquadat2/group_up/handoff2611.md) (connector box step 1–8 + config draft)

## เกิดอะไรขึ้น

- task `cb.runner` ขึ้น OK ตอน 2026-11-27 10:42:54 ทั้งที่อยู่นอกไซต์และต่อ endpoint (AQ2 `latest.php` / `series.php`) ไม่ได้
- **ต้นเหตุ:** scheduler (`Program.cs` ~บรรทัด 318) เรียก `MarkOk` ทุกครั้งที่ `ExecuteAsync` จบโดยไม่ throw แต่ `CbRunner` จับ error ทุกชนิดไว้ (read / seed / check / case timeout) แล้วแค่ log เป็น `Warn` ผลคือ tick ที่อ่านค่าไม่ได้เลยก็ยังได้ OK
- **แก้แล้วใน commit `e757b4a`** (`fix(cb): fail cb.runner when no signal can be read`) ดู diff ด้วย `git show e757b4a`
  - เพิ่ม `CbTickResult.IsTotalReadFailure` = `Params > 0 && Read == 0 && ReadErrors > 0`
  - ถ้าเงื่อนไขนี้จริง `CbRunnerTask.ExecuteAsync` จะ throw ทำให้ task status ขึ้น FAIL พร้อม `LastError`
  - อ่านไม่ได้แค่บางตัว → ยัง OK + warn เหมือนเดิม
  - registry ว่าง (`params=0`) → ยัง OK
  - test ใหม่ `Source_Unreachable_Is_A_Total_Read_Failure` ใน `Uroboros.Tests/CbRunnerTests.cs` (CbRunnerTests ผ่าน 9/9)

## ยังไม่ได้ทำ / ควรเช็ค

1. **เช็คในแอปจริง:** รัน Uroboros นอกไซต์ → `GET /admin/tasks/status` ควรเห็น `cb.runner` มี `LastFailAtUtc` และ `LastError` ขึ้นต้นด้วย `no signal could be read`
2. **ยังไม่รู้ว่า 10:42:54 เป็นกรณีไหน:** อ่านไม่ได้เลย (`read=0`) หรือยังไม่ได้ import config (`params=0`) ให้ดูบรรทัด `[CB] params=…` ใน log ของแอป (ใน repo ไม่มีไฟล์ log)
3. **ข้อสังเกต:** `LatestSource` มี `Stale(now)` ที่คืน snapshot ที่ cache ไว้เมื่อ HTTP fail ถ้าช่วง grace ยาว tick หลังหลุดเน็ตอาจยังนับ `read>0` (ค่าเก่า) จนกว่า stale จะหมดอายุ ยังไม่ได้ verify ดู `CbInput.cs` ~บรรทัด 285–310
4. **ไม่ได้แตะ:** ไฟล์ `.docx` 2 ไฟล์ที่ยัง untracked ใน `handoff/Aquadat2/group_up/` (ของผู้ใช้)

## หลักการที่ต้องยึด (จาก memory)

- connector box ต้องไม่มี hardcoded SP/rule ทุกอย่างมาจาก `cb_*` config/API
- alarm engine ใช้ FSNL/SYNC + sigma anomaly ไม่ใช้ rule แบบ fixed-%

## Suggested skills

- `run` — เปิดแอปเพื่อยืนยันว่า task status ขึ้น FAIL จริง (ข้อ 1)
- `code-review` (low/medium) — รีวิว `e757b4a` ก่อน push / เปิด PR
- `scrutinize` — ถ้าจะไล่ตรวจพฤติกรรม stale snapshot (ข้อ 3)

---

# ส่วนที่ 2 — AQ2_WRITE 0/1/2 · LabVenture v2 ไม่เข้าคิว · merge car-workflow · deploy + push (27/11/2026)

> อัปเดตส่วนที่ 1: `e757b4a` **push แล้ว** (อยู่ใน `origin/Fullscale_v3` ของ Uroboros)

## 0. สถานะ

| repo | branch ในเครื่อง → GitHub | tip | deploy ไป `Fullscale_V3` |
|---|---|---|---|
| Uroboros | `Sapphire` → `origin/Fullscale_v3` | `7772f3f` | ✅ `Uroboros_proj` (dll/exe/pdb เท่านั้น) |
| BellBeast | `Sapphire` → `origin/Fullscale_v3` | `2c70438` | ✅ deploy อยู่แล้ว (ตรวจแล้ว ไม่ได้แตะ) |
| LabVenture | `Ruby` → `origin/Fullscale_v3` (branch ใหม่) | `a445aa4` | ✅ `DEPLOY_LabVenture` (server + `client/dist`) |

- **ชื่อ branch บน GitHub ของ 3 repo คือ `Fullscale_v3`** ส่วนชื่อในเครื่องคือ `Sapphire` / `Ruby` (ผู้ใช้จำชื่อไม่ได้; ใช้ชื่อตามที่ Uroboros/BellBeast ใช้อยู่แล้ว) ยังไม่มี PR เข้า `master`
- **ยังไม่ได้รันของจริง:** Uroboros และ LabVenture (port 8889) ไม่ได้รันอยู่ตอน deploy ผู้ใช้ต้องเปิดเองด้วย `Fullscale_V3\START_FULLSCALE_LOCALHOST.cmd` (สิทธิ์ admin; **ห้ามใช้ `stop.bat`** เพราะฆ่า node ทุกตัว)
- สิ่งที่ทำไปแล้วดูจาก commit ได้: `git show 7772f3f` (Uroboros), `git log 79e6e1e..a445aa4` (LabVenture: `b548b1f`, `9b70e4d`, `a445aa4`)

## 1. Requirement ที่ผู้ใช้กำหนด (ช่วงทดสอบคู่ขนานบน production)

1. การอ่านข้อมูลใช้ **AquaDAT 1** เป็นหลัก
2. AquaDAT 2 อยู่ในช่วง **parallel test run** (feb ทดสอบบน production)
3. **backup** (ข้อมูลช่วง stage 0 ที่ Uroboros เก็บไว้) ส่งไป AquaDAT 1 อย่างเดียว ถ้า LabVenture login 2 ระบบก็ยิงไปทั้ง 2 ที่ แต่ถ้า v2 ล้ม **ไม่ส่งซ้ำ** ยึด v1 เป็นหลัก

## 2. สิ่งที่ตั้งค่า / ตัดสินใจไว้

- **`START_FULLSCALE_LOCALHOST.ps1`** (อยู่นอก git): `AQ2_READ=0`, `AQ2_WRITE=0` ตามข้อ 1 และ 3
- **`AQ2_WRITE`** (Uroboros `SyncPendingAsync`): `0`/ไม่ตั้ง = v1 อย่างเดียว · `1` = v2 อย่างเดียว · `2` = ทั้งคู่ โดย v1 เป็นตัวตัดสิน `synced` และ stage ส่วน v2 ได้สำเนาแบบ best-effort ล้มแล้วไม่ retry ตอนนี้ใช้ `0`
- **`AQ2_READ=0`** ไม่ได้คุม remark (CDS): ส่วนนั้นอ่านจาก aquadat2 เสมอ ถ้าต้องการให้เป็น v1 ต้องแก้โค้ด (ผู้ใช้ยังไม่ได้ขอ)
- **LabVenture:** ใน `server/services/aqWrite.js` กำหนด `QUEUE_TARGETS = {'v1'}` v2 ที่ล้มจะแค่ log และตอบ `systems.v2.queued=false` / "ไม่ส่งซ้ำ" ส่วนแถวคิว v2 ที่ค้างอยู่จะถูกตั้งเป็น `dead` ตอน `queueWorker.start()`
- **การรวม merge `car-workflow`** (รายละเอียดอยู่ใน message ของ `9b70e4d`):
  - OP บันทึก: v1 ยิงตรงเฉพาะ stage 1 กับ token จริง (ล้ม → คิว v1) ส่วน stage 0/2/bypass ส่งไปพักที่ Uroboros และ v2 ยิงตรงเสมอ
  - ปุ่ม "ใช้ต่อในนามคนเดิม" (`/api/auth/saved`, `/resume`) ใช้กับ cookie v1 เท่านั้น
- **ข้อเท็จจริงของโรงงานที่ผู้ใช้ยืนยัน:** OC วัดวันละครั้งที่ **09:00** เท่านั้น · **RW.TSS บันทึกที่ 05:00** (ช่อง M21)

## 3. วิธี deploy ที่ใช้ (ทำซ้ำได้)

- **Uroboros:**
  1. `dotnet publish Uroboros/Uroboros.csproj -c Release -o <scratch>`
  2. เทียบไฟล์กับ `Uroboros_proj` แล้ว copy เฉพาะ `Uroboros.dll/.exe/.pdb`
  3. **ห้ามทับ** `appsettings.json` และ `alarm_rules.json` (config เฉพาะเครื่อง deploy)
- **LabVenture server:** copy เฉพาะไฟล์ที่ไฟล์ใน deploy ตรงกับเวอร์ชันที่รู้ที่มาใน git (แปลงเป็น CRLF ด้วย) แล้ว **คงไว้** ไฟล์ที่แก้บนเครื่อง deploy:
  - `server/config/app_settings.json` (ข้อความตัววิ่ง)
  - `server/scenarios/scenario_flood.json` (ค่าเกณฑ์ที่แก้ผ่าน UI)
  - `server/package-lock.json` (deploy มี `jszip` เพิ่ม)
  - `.env`, `labventure.db`, `config/mgmt_upload.json` (gitignored มี credential — deploy **ยังไม่มีไฟล์นี้** ต้องตั้งที่หน้า Config ถ้าจะใช้ส่งรายงานขึ้นระบบผู้บริหาร)
- **LabVenture client:** ตอนนี้ Ruby มี `car-workflow` แล้ว จึง build จาก repo ตรง ๆ ได้เลย (`npx vite build --outDir <scratch>` แล้ว `robocopy /MIR` ไป `client/dist`) **ไม่ต้องใช้วิธี `git archive 9fce6fd` + 3-way merge ตาม handoff2511 อีกแล้ว**
- **Smoke test:** ใช้สำเนาของ deploy ที่ port 3996 โดยตั้ง `AQUADAT_*`, `BELLBEAST_STAGE_URL` ให้ชี้ไปที่ `127.0.0.1:9` และตั้ง LINE เป็นค่าว่าง แอปอยู่ที่ path `/labventure/` (ที่ `/` ได้ 404 เป็นเรื่องปกติ)
  - ⚠ อย่า `require()` route ของ LabVenture จากโฟลเดอร์ deploy เพื่อเช็ค syntax เพราะจะไปเริ่ม timer ให้ใช้ `node --check` แทน
- **Backup ทุกรอบ** อยู่ใน `Fullscale_V3\_backup\`: `Uroboros_proj_20261127_111324`, `labventure_before_v2_noqueue_20261127_111935`, `labventure_before_merge_cw_20261127_114153`, `labventure_before_tss_cellmap_20261127_115101`

## 4. งานค้าง (เรียงตามความสำคัญ)

1. **ตรวจหลังผู้ใช้เปิด Fullscale:**
   - `START_FULLSCALE.log` ต้องมีบรรทัด `AQ2_READ=0  AQ2_WRITE=0`
   - LabVenture `:8889/labventure/` ต้องขึ้น
   - ถ้ามีแถวคิว v2 ค้าง log จะขึ้น `[queueWorker] N AquaDAT 2 queue rows → dead`
   - ดาวน์โหลด DailyLab ของวันที่มี TSS แล้วช่อง M21 ต้องมีค่า
2. **ทดสอบกับระบบจริง** (handoff2511 ข้อ 2–3 ยังไม่ได้ทำ): WAF ของ aquadat2 จาก Node, login 2 กล่อง, OP/Sci บันทึก 1 ช่องที่แก้คืนได้
   - ทุก test ของ LabVenture ใช้ mock: `npm run test:aq2` (20), `npm run e2e:aq2` (49), `node scripts/e2e_excel_test.js` (35)
3. **ทางเลือก:** เปิด PR `Fullscale_v3` → `master` ของทั้ง 3 repo (ผู้ใช้ยังไม่ได้ขอ)
4. **เล็กน้อย:** `RW.OC` ใน `server/config/excel_cell_map.json` ยังมี `"21:00": "I15"` ที่ไม่มีอะไรใช้แล้ว (OC = 09:00 เท่านั้น) ยังไม่ได้ลบ
5. **ยกมาจาก handoff2511:** progress dots ยังไม่แยกโหมด v1/v2 · ยังอ่าน v2 ด้วย patternID (วิธีชั่วคราว รอ API doc จาก feb) · ยังไม่มี endpoint เขียนหมายเหตุของ v2
6. **ไม่ได้แตะ:** ไฟล์ `.docx` 2 ไฟล์ที่ untracked ใน `Uroboros/handoff/Aquadat2/group_up/` · BellBeast `.claude/launch.json` ที่แก้อยู่ในเครื่อง

## 5. อ้างอิง

- LabVenture: `handoff/handoff2511.md` (dual AquaDAT, 25–26 พ.ย.) · `handoff/handoff2211.md` (car-workflow case 4) · `CLAUDE.md` หัวข้อ "AquaDAT 1 + 2 together" (อัปเดตนโยบายคิวแล้ว)
- memory: `aq2-fifo2-trigger-design`, `connector-box-code-style`, `alarm-engine-design` (ดู `MEMORY.md`)
- เครื่อง deploy ใช้ปฏิทิน พ.ศ. / locale th-TH ให้ใช้ ISO และ InvariantCulture · ตอบผู้ใช้เป็นภาษาไทย

## Suggested skills (ส่วนที่ 2)

- `run` — เปิด LabVenture กับ mock (`.claude/launch.json` "LabVenture mock AQ1+AQ2 3997") เพื่อดูหน้า login 2 กล่อง / ข้อความ "ไม่ส่งซ้ำ" หรือรัน Uroboros จากสำเนา `data.db`
- `anthropic-skills:built-in-browser` — ตรวจ `:8889/labventure/` หลังผู้ใช้เปิดระบบ (งานค้างข้อ 1)
- `code-review` (medium) — รีวิว merge `9b70e4d` (auth.js / operator.js / stageMonitor.js) ก่อนเปิด PR
- `handoff:handoff` — ใช้ปิด session ถัดไป
