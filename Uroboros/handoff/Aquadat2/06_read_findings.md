# Aquadat2 — ผลทดสอบที่ไซต์: การอ่าน transaction (ตอบ 05_read_hypotheses)

**วันที่:** 2026-11-24 (onsite, PROD, อ่านอย่างเดียว) · **เครื่องมือ:** kit `01_login` → `02_R_recon` → `07_X_requests` (step X ใหม่: ยิง route+JSON จากไฟล์)

## สรุปสั้น
- **"ยกของเดิมมา" ถูก:** หน้ากรอกข้อมูลของ aquadat2 คือ **แอปแยก "MWA AquaDAT 2.0 : Data Entry"** ที่ฝังเป็น iframe ใต้ `/aquadatdata/`
  - `/aquadatdata/env-config.js` ยังชี้ `VITE_URI_GQL: "http://aquadat.mwa.co.th:12005/graphql"` คือ GraphQL ตัวเก่า (เหลือใช้แค่ mutation `update_trans_pattern_copy`)
  - `VITE_URI_API: "https://aquadat2.mwa.co.th/apibackend"` เป็น REST ตัวใหม่
  - SPA ตัวนอกส่ง `{stationId, transType, transDate, dayshiftId, patternId, token, system:"aquadat2"}` ให้ iframe ผ่าน `postMessage` ส่วน iframe เอา token ไปเก็บใน `sessionStorage` แล้วใส่ Bearer เอง
  - นี่คือเหตุผลที่ `PTransJsonUpdate` ไม่อยู่ใน bundle ของ SPA ตัวนอก แต่อยู่ใน bundle ของ Data Entry
- **token:** JWT จาก ADFS login ใช้ได้ทันที (Bearer) ทุก call ด้านล่างตอบ 200
- **ชื่อที่เดาไว้ (H2 `PTransJsonList`…) ผิด** ชื่อจริงอ่านได้จาก bundle ของ Data Entry:

| route (`POST /apibackend…`) | ใช้ทำอะไร | body ที่ยืนยันแล้ว (200) |
|---|---|---|
| `/api/Trans/PTransGetNestedheadersPattern` | **ค่ารายชั่วโมงของ 1 pattern × 1 วัน** (grid หน้ากรอก) | `{"patternId":"20","transDate":"2026-11-23","dayshiftId":"0","shapeId":"","includeDatasPattern":true}` (รับทั้ง `yyyy-MM-dd` และ ISO) |
| `/api/Mis/PMisTransNestedDatas` | **ค่าช่วงวัน หลาย equipment/param** (หน้าค้นหา MIS) | `{"stationIdList":"13","equipmentIdList":"1,2,3","paramIdList":"46,72","transDtmFrom":"2026-11-21","transDtmTo":"2026-11-23"}` (list = string คั่นด้วยจุลภาค) |
| `/api/Trans/PLogsTransList` | ประวัติการแก้ค่า 1 ช่อง | `{"configparamId":1,"transDate":"2026-11-20","transTime":"08:00","limit":100}` |
| `/api/Trans/PTransRemPatternList` | รายชื่อ pattern ของสถานี (`equipmentIdList`, `paramIdList`) | `{"stationId":13,"patternId":0}` |
| `/api/Trans/PTransHeaderList` | header/สถานะอนุมัติของวัน | `{"userId":"","transType":"rws","plantId":2,"transDate":"2026-11-23","stationId":13,"transHeaderId":0}` |
| `/api/Trans/PTransDayList` | สถานะรายวันทั้งเดือน | `{"transDate":"2026-11-23","stationId":13}` |
| `/api/Mis/PMisStationList` / `PMisEquipmentList` / `PMisConfigParamList` | lookup | `{"plantIds":[2]}` / `+ "stationIds":[13]` / `+ "equipmentIds":[]` |

## รูปข้อมูล
### `PTransGetNestedheadersPattern`: ใกล้ของเดิมที่สุด
`data[0].datasPattern[0].varData` เป็น string JSON-array ของแถว แต่ละ cell:
```json
{"value":"4.40","_eid":1,"_id":1,"_time":"00:00","created_user":"75","created_dtm":"22/11/2569 17:38:48","className":"yesterday"}
```
- **`_id` = configparam_id, `_time` = trans_time, `value` = trans_value** และวันที่มาจาก `transDate` ใน request ตรงกับแถวเก่า `{configparam_id, trans_dtm, trans_time, trans_value}` ทุกตัว
- cell แรกของแต่ละแถวเป็น `{"value":"00:00","bgColor":"time_series"}` ให้ข้าม
- `className:"yesterday"` ที่ `00:00` น่าจะเป็นค่าเที่ยงคืน (24:00 ของวันก่อน) **ยังต้องเช็ค** เทียบกับการจัดการ 24:00 ใน `AquadatFast`
- `created_dtm` เป็น **พ.ศ.** (`22/11/2569`) ถ้าจะใช้ต้อง parse ด้วย ThaiBuddhistCalendar
- ข้อจำกัด: ได้ทีละ pattern × วัน ถ้าจะได้ทั้งสถานีต้องวนทุก pattern จาก `PTransRemPatternList`

### `PMisTransNestedDatas`: ได้ช่วงวัน แต่เป็น grid
- `columns` (string JSON) ให้ `configparam_id` ต่อคอลัมน์ ส่วน `varData` เป็นแถว `[date(พ.ศ. dd/MM/yyyy), time, v1, v2, …]`
- ทดสอบสถานี 13 ครบ 14 equipment × 27 param × 3 วัน: ได้ใน call เดียว (300 KB, 86 คอลัมน์ configparam, 73 แถว)
- **เปราะ:** ความกว้างแถวไม่เท่ากัน (88/93/184 cell) จึง map ตามตำแหน่งตรงๆ ไม่ได้ และ `stationIdList:"13,14"` คืน JSON ที่ parse ไม่ผ่าน

## ข้อสรุป → แผน port `FetchAPIData`
1. **แนะนำ:** ใช้ `PTransGetNestedheadersPattern` ต่อ (สถานี × pattern × วัน) แล้วแตก `varData` เป็นแถว `{configparam_id=_id, trans_dtm=transDate, trans_time=_time, trans_value=value}` จะได้ shape เดิม ส่วน pivot/CSV/DB ของ `AquadatFast` ใช้ต่อได้ เลือก pattern ที่ `isFormula:false` และตัดซ้ำด้วย `(_id,_time)`
2. ทางเลือก: `PMisTransNestedDatas` ช่วงวันต่อสถานี ต้องเขียน parser grid ให้ทนกับแถวที่กว้างไม่เท่ากันก่อน
3. ที่ยังต้องทำ:
   - [ ] เช็คความหมาย `00:00` + `yesterday` เทียบ 24:00 เดิม
   - [ ] เทียบค่ากับ `aqFast` เดิม 1 วัน 1 สถานี (ค่าต้องตรงกัน)
   - [ ] หา mapping stationtype_code (RWS/TPS/CDS…) → stationId ของแต่ละ plant (มีใน `aqtable.db` / `PMisStationList`)
   - [ ] จำนวน call ต่อวัน: นับ pattern ต่อสถานี (สถานี 13 มี 10 pattern)

## อื่นๆ
- **ค่าทดสอบ write เมื่อ 2026-11-20** (`configparam_id=1`, 08:00, value 3): `PLogsTransList` แสดงว่าถูกลบออกแล้ว (`3 → null` เวลา 13:47) ไม่ต้องแก้คืน
- swagger ของ `/apibackend` และ `/apidata` ตอบ 403 ส่วน `/aquadatdata/swagger` ได้ SPA fallback html (ไม่มีจริง)
- Bug ใน kit ที่แก้ระหว่างทดสอบ:
  - `00_check_env` ไม่สร้าง `bin\media` ก่อน copy ini
  - recon หยุดหลังไฟล์แรก เพราะเช็ค `seen.Count < 200` แทนจำนวนที่ดึงจริง
- bundle ดิบ: SPA ตัวนอก 316 ไฟล์ และ Data Entry `index-D6p11GBk.js` (3.3 MB) อยู่ใน scratchpad ไม่ได้เก็บใน repo

## รอบ 2 (2026-11-24 บ่าย): ทดสอบแบบเจาะจงจาก "ผู้พัฒนาคนเดิม" แทนการเดาชื่อแบบกว้าง
หลักคิด: ของเดิมคือ `GET :12007/api/aquaDATService/Data` ของผู้พัฒนา aquadat1 ถ้าผู้พัฒนาคนเดิมยกมา จะต้องอยู่ในส่วนที่เขาทำ และ prefix ที่ระบบใหม่เปิดจริง

- **prefix จริงของ PROD** (`/env-config.js`): `/apibackend` (AQDGEN), `/apidata` (AQDDATA), `/apireport` (REPORT_AQD/EXCEL), `/apilogs`, `/apisync`, `/apiuploadfile`, `/aquadatdata` ซึ่ง `/apireport` `/apilogs` `/apisync` ไม่อยู่ในรายการเดารอบแรก (05)
- **ส่วนที่ผู้พัฒนาเดิมทำ = Data Entry (`/aquadatdata`, "AquaDAT v.2.0.0")**: ยังชี้ GraphQL เก่า `:12005` และ REST `/apibackend` โดย bundle 3.3 MB **ไม่มี** `aquaDATService` / `Enroll` / `stationtype_code` / `begin_dt` เลย ส่วนการอ่านมีแค่ `PTransGetNestedheadersPattern` + `PMisTransNestedDatas` (`URI_HTTPS_DIR=/report` เป็นแค่ client route)
- **GET `/api/aquaDATService/Data?...` บน prefix ใหม่**: `/apibackend` = 404 ส่วน `/apireport` `/apisync` `/apilogs` `/apidata` = 403 `{"supportID": ...}` ซึ่งเป็น **WAF (F5) บล็อก** ไม่ใช่หลักฐานว่ามี route (swagger ก็ได้ 403 แบบเดียวกัน)
- `POST /apireport/api/aquadat/rpt/getReport` ก็ติด WAF 403 เหมือนกัน ส่วน `PReportList` (134 รายงาน) บอก payload ของ Excel report เป็น snake_case แบบเดิม `{"user_id","station_id","trans_date","dayshift_id","report_code"}` แต่ก็ยังต่อสถานีต่อวัน
- `PAdm12ConfigApiList` = API ขาเข้า (aquadat2 ไปดึง JSON ของ gisonline/SCADA ทุก 1–15 นาที) ไม่ใช่ API อ่านขาออก
- `PAdm06LogWebserviceList` / `PAdm14` / `PAdm15` (`/apilogs`) ตอบ 500 กับ body `{}`

**ข้อสรุป:** ยังไม่พบ GET แบบ bulk ที่ตรงกับ `aquaDATService/Data` บน aquadat2 ส่วนผู้พัฒนาเดิมไม่ได้ยกมาในฝั่งที่เขาทำ ส่วน `:12007` เดิมยังตอบข้อมูลอยู่ (ใช้ใน `--compare`)
**ขั้นต่อไปที่เจาะจงที่สุด:** เปิดหน้า "รายงาน" (Excel) ในเบราว์เซอร์ที่ login แล้ว (ผ่าน WAF ได้) แล้วดู DevTools → Network ของ `getReport` เพื่อเอา body/response จริง และถาม vendor ตรงๆ ว่า `aquaDATService/Data` ย้ายไปที่ใด
