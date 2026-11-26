# Report on Change — Aquadat → Aquadat2 (ไม่รวมส่วน Read Data)

**วันที่:** 2026-11-23 · **Branch:** `Ruby` (ยังไม่ merge เข้า `master`) · **Repo:** Uroboros
**ขอบเขต:** การเปลี่ยนแปลงฝั่ง **Login/Token**, **การเขียนค่ากลับ (Transaction Write)** และ **การดึง Remark**
**ไม่รวม:** การอ่านข้อมูล raw data จาก aquadat2 (`/apidata` — `PDim01RawDataList`, tag list, master CSV, rebuild `aqtable.db`) ซึ่งยังรอเอกสาร API จาก MWA และ production ยังใช้ `aqFast` ตัวเดิมอยู่

แหล่งที่มา: handoff `00_handoff_step1.md`, `00_handoff_step2-3.md`, `00_handoff_step4.md`, `00_handoff_step5-remark.md`, `01_login_flow.md`, `03_trans_update.md` และ git log ของ branch `Ruby`

---

## 1. สรุปผู้บริหาร

MWA กำลังย้ายระบบจาก **aquadat** (`aquadat.mwa.co.th:12007`, login แบบ JSON `Enroll` + เขียนผ่าน GraphQL) ไปเป็น **aquadat2** (`https://aquadat2.mwa.co.th`, React SPA + ASP.NET Core, login ผ่าน **ADFS SAML** ด้วยบัญชี AD) Uroboros จึงต้องปรับให้คุยกับ aquadat2 ด้วย **HTTP ล้วน** (ไม่ใช้ browser/Playwright)

| ส่วนงาน | สถานะ | เปิดใช้ใน production แล้วหรือยัง |
|---|---|---|
| Login ADFS SAML → JWT | ✅ เสร็จ ทดสอบกับ PROD ผ่าน | ใช้แล้ว (โดยการดึง Remark) |
| Refresh token อัตโนมัติ | ✅ เขียนเสร็จ | ยังไม่เคยเกิดขึ้นจริง (token อายุ 12 ชม. ไม่หมดระหว่างทดสอบ) |
| Transaction Write (GraphQL → REST) | ✅ เขียนเสร็จ, payload เดียวกันเขียน PROD สำเร็จ 1 รายการ | ❌ **ยังปิดอยู่** ต้องตั้ง `AQ2_WRITE=1` ถึงจะสลับ |
| ดึง Remark (CDS) | ✅ เสร็จ ทดสอบกับ PROD ผ่าน | ✅ **ใช้แล้ว** ใน task `Aquadat.refresh` |
| Read Data | — | อยู่นอกขอบเขตรายงานนี้ |

---

## 2. Login / Authentication

### 2.1 Flow ใหม่ (ADFS SAML, 6 ขั้น)
1. `GET /api/Authen/Saml/login` → `303` ไป ADFS (`madfed.mwa.co.th/adfs/ls/`) และได้ cookie `Saml2.<RelayState>`
2. `GET` หน้า ADFS → ได้ฟอร์ม `#loginForm`
3. `POST` username/password (`AuthMethod=FormsAuthentication`) → ได้หน้า auto-post ที่มี `SAMLResponse`
4. `POST /Saml2/Acs` → **`200`** + `Set-Cookie: AuthCookie` และ **one-time token อยู่ใน body** (ไม่ใช่ redirect)
5. `POST /api/Authen/Saml/loginbypass {token}` → `data.{token, refreshToken, tokenExpire, tokenTimeoutMins, adFlag, ...}`
6. เรียก API ทุกตัวด้วย `Authorization: Bearer <data.token>`

### 2.2 เปรียบเทียบเก่า → ใหม่
| | OLD (aquadat) | NEW (aquadat2) |
|---|---|---|
| วิธีได้ token | `POST /api/aquaDATService/Enroll {username,password}` → `results.token` | ADFS SAML → `POST /api/Authen/Saml/loginbypass` → `data.token` |
| ชนิด token | opaque string | **JWT HS256** (claims: `nameid`, `role`, `RefreshToken`, `Organization`, `Position`, `ADFlag`, `nbf/iat/exp`) |
| อายุ token | จัดการฝั่ง server | **12 ชม.** (`exp − nbf = 43200 s`) |
| การส่ง token | Bearer (write) / `?token=` (read) | **Bearer ทุก call** |
| Refresh | ไม่มี | `POST /api/Authen/verify-refresh-token {token: refreshToken}` เมื่อเจอ HTTP 401 หรือ `messageCode` 401/402/407 |
| Username | บัญชีภายในระบบ | ต้องเป็นรูป **`water.mwa\<samaccount>`** (ไม่มี domain จะถูก ADFS ปฏิเสธ) |
| Password | ตัวเลขซ้ำ 8 หลัก (มี rotation 11111111…99999999) | **รหัสผ่าน AD จริง** ชุด rotation ใช้ไม่ได้แล้ว |

### 2.3 สิ่งที่ต้องระวัง
- aquadat2 ผูกกับ AD **ทุกครั้งที่ login ผิดจะนับรวมใน AD lockout** จึงตั้ง `AQ2_MAX_TRIES=1` และ `AQ2_TRY_DELAY_MS` (default 1500) เพื่อไม่ให้ลองซ้ำ
- claim `ADFlag` ใน JWT เป็น `"False"` แม้จะ login ผ่าน AD ถ้าต้องการรู้ว่าเป็น session AD ให้ใช้ `data.adFlag` จาก `loginbypass`
- `/api/Authen/*` เป็น **POST** ทั้งหมด (`GET getAppModule` ได้ 405)

### 2.4 Credential
- อ่านจาก `media/aquadat2.ini` `[LOGIN] USERNAME / PASSWORD`; env `AQ2_USER` / `AQ2_PASS` ใช้แทนได้; `AQ2_BASE` ใช้เปลี่ยน host
- `.gitignore` ตัด `media/aquadat2.ini` และ `*.ini` ออกแล้ว ไม่มี credential จริงอยู่ใน repo
- เมื่อ login สำเร็จจะเขียน password ที่ใช้ได้กลับลง ini (store-and-update)

### 2.5 โค้ด
- `Aquadat2LoginProbe.cs` — `LoginAsync` / `LoginWithRefreshAsync` (flow ข้างบน)
- `Aquadat2Session` (ใน `Aquadat2Collector.cs`) — login ครั้งเดียว ถือ JWT + refresh token; `PostJsonAsync` refresh แล้วลองใหม่ 1 ครั้งเมื่อเจอ 401/402/407

---

## 3. Transaction Write (เขียนค่ากลับขึ้น aquadat)

แทน `AquadatFast.AQtable.WritePendingToAquadatAsync` ซึ่งส่งค่าที่แก้ไขในเครื่องกลับขึ้นระบบ

### 3.1 Endpoint ใหม่
```
POST https://aquadat2.mwa.co.th/apibackend/api/Trans/PTransJsonUpdate
Authorization: Bearer <JWT>
Content-Type: application/json
```
Request:
```json
{ "transUpdateItems": [
    { "date": "2026-11-20T11:32:07", "time": "08:00", "value": "3",
      "configparam_id": 1, "trans_type": "rws", "flag_value": "0" } ],
  "apiPlantId": 0 }
```
Response (ยืนยันจาก PROD, 200):
```json
{ "data": { "statusCode": "C", "statusMessage": "บันทึกสำเร็จ [1] รายการ", "returnId": "1" },
  "success": true, "message": "successfully", "messageCode": 0 }
```

### 3.2 เปรียบเทียบเก่า → ใหม่
| | OLD | NEW |
|---|---|---|
| Endpoint | `POST https://aquadat.mwa.co.th/graphql` | `POST /apibackend/api/Trans/PTransJsonUpdate` |
| รูปแบบ | GraphQL mutation **string** `update_transaction_datavalues(input_data:[…])` | REST **JSON** `{transUpdateItems:[…], apiPlantId}` |
| ชื่อ array | `input_data` | `transUpdateItems` (+ `apiPlantId` ระดับบนสุด, 0 = ให้ server หาเอง) |
| `date` | `"yyyy-MM-dd"` | ISO `"yyyy-MM-ddTHH:mm:ss"` (slot ยังใช้ `time` เป็นตัวระบุ) |
| ฟิลด์ต่อรายการ | date, time, value, configparam_id, trans_type, flag_value | **ชุดเดิมทุกตัว** |
| Response | `data.update_transaction_datavalues.{return_status, return_message}` / `errors[]` | `data.{statusCode, statusMessage, returnId}` + `success, message, messageCode` |
| เงื่อนไข fail | `return_status == false` | `success == false` หรือ `statusCode != "C"` |
| Error HTTP | `errors[].message` | RFC9110 `{type,title,status,errors,traceId}` |

**ผลกระทบ:** ฟิลด์ต่อรายการและ header เหมือนเดิม `PendingRow` จึงใช้ต่อได้โดยไม่ต้องแก้ ส่วนที่เปลี่ยนจริงมีแค่ transport (GraphQL → REST), การ login และการอ่าน response

### 3.3 การเปิดใช้ (Cutover switch)
- โค้ดใหม่: `Aquadat2WriteCollector.WritePendingAsync` (`Aquadat2Collector.cs`)
- Sync loop `Program.SyncPendingAsync` (`Program.cs:2168`) **ยังใช้ GraphQL เดิมเป็น default**
- ตั้ง env **`AQ2_WRITE=1`** → สลับไปใช้ `SyncPendingAquadat2Async` (ADFS SAML + REST)
- ทดสอบแล้ว: probe `--probe-aq2-trans --send` เขียน PROD สำเร็จ 1 รายการ (`configparam_id=1`, `value=3`, `08:00`, `rws`) **ถ้าไม่ต้องการค่านี้ ให้แก้คืนผ่านหน้าเว็บ**
- `WritePendingAsync` เองยังไม่เคยยิงขึ้น PROD

---

## 4. Remark (Grab Remark ใน `Aquadat.refresh`)

ย้ายการดึง CDS remark จาก GraphQL `get_transaction_remark` เดิมมาใช้ aquadat2 REST โดย**ไม่แตะ logic การ parse และการเขียน DB**

### 4.1 Endpoint ใหม่
`POST /apibackend/api/REM/PREM0101TransRemarkList` (Bearer JWT)
```json
{"gridCriteria":{"pageSize":100,"page":1,"sortBy":"","sortDir":"","totalItems":0,"totalPage":0},
 "transRemarkId":0,"userId":"","plantId":2,"stationId":0,
 "transRemarkDate":"2026-11-13T14:07:08","transRemarkDateEnd":"2026-11-20T14:07:08",
 "remarkType":"","keyword":""}
```
- `stationId:0` = ทุกสถานีของ plant แล้วกรองฝั่ง client
- ข้อมูลอยู่ใน `items[]` และแบ่งหน้าตาม `gridCriteria.totalPage`

### 4.2 Field mapping
| OLD (GraphQL) | NEW (REST) |
|---|---|
| `trans_remark_id` | `transRemarkId` |
| `plant_id` | `plantId` |
| `station_id` | `stationId` |
| `station_name_th` | `stationNameTh` |
| `description` | `description` (ชื่อเดิม, ยังคั่นบรรทัดด้วย `\|`) |

ฟิลด์ใหม่ที่มีแต่ยังไม่ได้ใช้: `transType`, `transRemarkDate` (`MM/dd/yyyy HH:mm:ss`), `remarkTypeDesc`, `fileDataList` (รูปแนบ)

### 4.3 พฤติกรรม
- กรองเฉพาะ **stationId 15 และ 62** ให้ตรงกับระบบเดิม (ไม่ได้กรองด้วย `transType=="cds"`)
- API คืนข้อมูลจากใหม่ไปเก่า จึงเรียงแต่ละสถานีตาม `transRemarkDate` **จากเก่าไปใหม่**ก่อนรวม เพื่อให้ heuristic `ClassifyBareLiftLine` (ดูบรรทัดถัดไป) ยังถูกต้อง
- เรียก `ParseRemarkDescription` + `FillMissingUnload` ตัวเดิม แล้ว `remark.ReplaceAllAsync(...)` เขียน DB ตามเดิม
- ถ้า login aquadat2 ไม่ผ่าน จะ log แล้วข้ามขั้น remark โดยไม่ทำให้ทั้ง task ล้ม

### 4.4 ไฟล์ที่เปลี่ยน
- **ใหม่** `Aquadat2RemarkCollector.cs` — `BuildListBody`, `FetchRowsAsync`, `FetchCdsRemarksAsync` + probe
- **แก้** `Program.cs` — ขั้นที่ 3 ของ refresh task เปิด `Aquadat2Session` แล้วเรียก `FetchCdsRemarksAsync`
- **ไม่แก้** `AquadatRemarkHelper.cs` — method GraphQL เดิมยังอยู่เป็น fallback

### 4.5 การทดสอบ
- `dotnet build` ไม่มี error
- Unit test remark parse ผ่าน 19/19
- Live `--probe-aq2-remark-cds 20261119`: login ผ่าน → 15 rows (plant 2) → สถานี 15 (8 remarks) + 62 (1) → parse ถูกต้อง เรียงตามเวลาถูกต้อง
- Rec/Ret/Unl/Tiu ออกมาว่าง ซึ่งถูกต้อง เพราะวันนั้นมีแต่บันทึก dose/flow ไม่มีการยกถังคลอรีน และใน 60 วันย้อนหลังของ plant 2 ไม่พบเหตุการณ์ยกถัง จึงยังไม่ได้ยืนยัน end-to-end กรณีมีข้อมูลถังจริง (การดึงรหัสถังยืนยันได้จาก unit test แทน)

---

## 5. Probe / เครื่องมือทดสอบที่เพิ่มมา (ไม่ boot engine)
| คำสั่ง | ทำอะไร | แก้ PROD? |
|---|---|---|
| `--probe-aq2` | ทดสอบ login 6 ขั้น | ไม่ |
| `--probe-aq2-trans` | แสดง JWT claims + payload ที่จะส่ง (dry run) | ไม่ |
| `--probe-aq2-trans --send` | POST `PTransJsonUpdate` จริง 1 รายการ | **แก้** |
| `--probe-aq2-remark` | dump remark ดิบ | ไม่ |
| `--probe-aq2-remark-cds [yyyyMMdd]` | ดึง + parse remark CDS แบบเต็ม (ไม่เขียน DB) | ไม่ |

```powershell
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2
```

---

## 6. Commits ที่เกี่ยวข้อง (branch `Ruby`)
| Commit | เนื้อหา |
|---|---|
| `ec63451`, `62fcefd`, `c341058` | Login probe ADFS SAML, ดึง token จาก ACS body, rotation password |
| `60d0f0d` | Probe transaction write + เทียบกับ GraphQL เดิม |
| `569b834` | `Aquadat2Session` (login + refresh), `Aquadat2WriteCollector` (gated ด้วย `AQ2_WRITE`) |
| `e7bb1fc` | ย้าย Remark ไป `PREM0101TransRemarkList` |

(ไม่นับ `2f9e0a1` และส่วน read ingest ใน `569b834` เพราะเป็นงาน Read Data)

---

## 7. ความเสี่ยงและงานที่เหลือ
- [ ] **Transaction write:** ทดสอบเขียน PROD 1 รายการด้วยค่าที่แก้คืนได้ผ่าน `WritePendingAsync` แล้วค่อยตั้ง `AQ2_WRITE=1`
- [ ] **ค่าทดสอบบน PROD:** `configparam_id=1`, `08:00`, `rws`, value `3` (วันที่ 2026-11-20) ถ้าไม่ต้องการให้แก้คืน
- [ ] **Refresh token:** ยังไม่เคยถูกเรียกจริง ควรเฝ้าดูในการรันยาวเกิน 12 ชม. ครั้งแรก
- [ ] **Remark:** ยืนยัน end-to-end ในวันที่มีเหตุการณ์ยกถังคลอรีนจริง (หรือเช็กว่ายังบันทึกที่สถานี 15/62 อยู่หรือไม่)
- [ ] **Remark:** ลบ method GraphQL เดิมใน `AquadatRemarkHelper.cs` เมื่อมั่นใจ path ใหม่แล้ว
- [ ] **AD lockout:** ถ้า password AD เปลี่ยน ต้องอัปเดต `media/aquadat2.ini` ทันที; `AQ2_MAX_TRIES=1` กันไม่ให้ลองซ้ำจนบัญชีถูกล็อก
- [ ] **Code review** (`code-review medium`) ก่อน merge `Ruby` → `master`
- [ ] เมื่อ MWA ปิด aquadat v1 แล้ว: ลบ path GraphQL write และ `Enroll` login ออก
