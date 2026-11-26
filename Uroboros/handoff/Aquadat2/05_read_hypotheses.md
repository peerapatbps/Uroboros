# Aquadat2 — ทายใจ FAB: การอ่าน `Data` ย้ายไปไหน (สมมุติฐาน + วิธีพิสูจน์)

**วันที่:** 2026-11-23 · **สถานะ:** สมมุติฐาน ยังไม่ได้ทดสอบ (อยู่นอกไซต์) · **Probe:** `--probe-aq2-guess` ([Aquadat2ReadGuessProbe.cs](../../Aquadat2ReadGuessProbe.cs))
**ชุดรันที่ไซต์:** [kit/](kit/README.md) (`.cmd` ทีละ step)

## 0. ตั้งต้นจากสิ่งที่รู้แน่แล้ว
ด้านเขียน (write) และ remark ที่ย้ายสำเร็จแล้วมีรูปแบบเดียวกันคือ **ยกของเดิมมา แล้วเปลี่ยนเฉพาะส่วนห่อหุ้ม**

| สิ่งที่เปลี่ยน | สิ่งที่ไม่เปลี่ยน |
|---|---|
| transport: GraphQL → REST `POST /apibackend/api/<Ctrl>/P<Name>` | ชื่อฟิลด์ข้างใน (`configparam_id`, `trans_type`, `flag_value`, `time`, `value`) ยังเป็น snake_case เดิม |
| ห่อ array: `input_data` → `transUpdateItems` + `apiPlantId` | ความหมายของ slot (`time` "HH:mm") |
| token: opaque → JWT, ส่งเป็น Bearer | Remark: `description` ชื่อเดิม คั่นด้วย `\|` เหมือนเดิม |
| response: `{data, success, message, messageCode}` | |

ข้อสังเกตสำคัญ: ชื่อ `P<...>` = ห่อ stored procedure (`PTransJsonUpdate`, `PREM0101TransRemarkList`, `PDim01RawDataList`, `PExport*`) แปลว่า **controller เป็นแค่ท่อไปหา SP เดิม** → SP อ่านค่าเดิมก็น่าจะถูกห่อด้วยวิธีเดียวกัน

ส่วนที่อ่านเดิม (`AquadatFast.FetchAPIData`):
```
GET http://aquadat.mwa.co.th:12007/api/aquaDATService/Data
    ?token=<opaque>&plant_id=2&stationtype_code=RWS&begin_dt=yyyy-MM-dd&end_dt=yyyy-MM-dd&format=json
→ [ {configparam_id, trans_dtm, trans_time, trans_value, plant_id}, ... ]
```
ข้อมูลนี้คือ **ตาราง transaction** (ค่าที่ `PTransJsonUpdate` เขียนลงไป) ไม่ใช่ raw SCADA tag อย่าง `PDim01RawDataList` จึงต้องหาตัวอ่านคู่ของ `PTransJsonUpdate`

## 1. สมมุติฐาน (เรียงจากน่าจะเป็นมากไปน้อย)

### H2 — ทำเป็น REST ใหม่ เป็นคู่ของ write *(น่าจะที่สุด)*
`POST /apibackend/api/Trans/PTransJson{List|Data|Get|Select}` + Bearer JWT
- เหตุผล: หน้าเว็บกรอกค่า transaction ต้อง**โหลดค่าเดิมมาโชว์ใน grid ก่อนแก้** endpoint อ่านจึงต้องมีอยู่แน่ๆ และคนที่ตั้งชื่อ `PTransJsonUpdate` ก็น่าจะตั้งชื่อตัวอ่านว่า `PTransJsonList`
- body คาด: (a) snake เดิม `{plant_id, stationtype_code, begin_dt, end_dt}` หรือ (b) แบบเดียวกับ write `{apiPlantId, trans_type, date...}` หรือ (c) แบบ grid ของ SPA `{gridCriteria, plantId, stationId, datetimeStart, datetimeEnd}`
- response คาด: `{data:[{configparam_id, trans_dtm, trans_time, trans_value, plant_id}], success, messageCode}` คือ**ชื่อฟิลด์แถวเดิม** ห่อด้วย envelope ใหม่ → `ParseRowsFromApiResponse` อ่านได้เลย (มี branch `data[]` อยู่แล้ว)

### H1 — ยกทั้งก้อน (path เดิม เปลี่ยนแค่ host และ token)
`GET https://aquadat2.mwa.co.th/<prefix>/api/aquaDATService/Data?...` โดย `<prefix>` ∈ {"", `/apibackend`, `/apidata`, `/aquadatdata`}
- token อาจยังเป็น `?token=<JWT>` (ขี้เกียจแก้ query) หรือย้ายไป Bearer (เพราะ middleware ใหม่บังคับ) → ทดสอบทั้งสามแบบ: header / query / ทั้งคู่
- ถ้าจริง: แก้ `URL_DATA_BASE` + เอา token จาก `Aquadat2Session` ก็จบ **ไม่ต้องแตะ pivot/CSV/DB เลย**
- ความน่าจะเป็นต่ำกว่า H2 เพราะ `aquaDATService` เป็น API สำหรับ integration ภายนอก ซึ่งไม่อยู่ใน SPA และ `/api/Authen` ก็ถูกเขียนใหม่หมดแล้ว

### H4 — `Enroll` ยังอยู่
ถ้า `/api/aquaDATService/Enroll` ยังมี แปลว่า H1 น่าจะเป็นจริงทั้ง service (อาจถูกยกมาทั้ง controller) → probe เช็คด้วย **GET เท่านั้น (405 = มี route)** ไม่ส่ง credential เพื่อไม่ให้นับ AD lockout

### H0 (ไม่ใช่สมมุติฐาน แต่เป็นทางออก) — ใช้ raw อย่างเดียว
`PDim01RawDataList` + tagId→ConfigParamId (Step 4) ใช้ได้อยู่แล้ว แต่เป็นค่า raw ไม่ใช่ค่าที่คนแก้/ยืนยันใน transaction จึงเป็นแค่ fallback

## 2. วิธีพิสูจน์ (ไม่ต้องเดา — ให้ server บอกเอง)
ASP.NET Core ตอบ status ที่บอกได้ว่า route มีอยู่จริงหรือไม่ **โดยไม่ต้องรู้ body ที่ถูก**

| status | ความหมาย |
|---|---|
| 404 | ไม่มี route นี้ → สมมุติฐานตก |
| 405 | มี route แต่ verb ผิด (เช่น GET ไปที่ POST) |
| 400 / 415 | มี route แต่ body ไม่ผ่าน → **RFC9110 `errors` บอกชื่อฟิลด์ที่ต้องส่ง** (เหมือนที่เคยเห็น `$.plantId`) |
| 401 / 403 | มี route แต่ auth ผิดแบบ → ใช้แยก Bearer vs `?token=` |
| 200 | เจอแล้ว |

ลำดับใน probe:
1. **R — recon (ได้ผลแน่นอนที่สุด):** ดึง `index.html` + JS bundle ทุก chunk ของ SPA แล้ว regex หา `/api/<Ctrl>/<Action>` ทุกตัว → `routes_from_bundle.txt` ถ้าหน้ากรอก transaction เรียก endpoint อ่าน ชื่อจริงจะอยู่ในนี้ (ลอง swagger ของแต่ละ prefix ด้วย เผื่อเปิดทิ้งไว้)
2. **H1** — GET path เดิม × 4 prefix × 3 แบบ token
3. **H4** — GET Enroll × 4 prefix
4. **H2** — POST `{}` ไปยังชื่อที่เดา 20 ชื่อ × (`/apibackend`, `/apidata`) + route จาก bundle ที่อยู่ใต้ Trans/Data/Report/Dashboard
5. **H3** — route ที่ไม่ใช่ 404 ทุกตัว ยิง body 4 แบบ (snake / camel / write-mirror / spa-grid) แล้วดู 200 หรือดูว่า `errors` บอกชื่อฟิลด์อะไร

### ความปลอดภัย
- อ่านอย่างเดียว ชื่อ action ที่เข้า regex `Update|Insert|Delete|Save|Add|Edit|Remove|Import|Approve|Upload|Send|Create|Set*|Clear|Reset|Lock|Cancel|Submit|Move|Copy|Gen*|Calc|Run|Exec|Sync|Write|Post*` **จะไม่ถูกยิงเลย** (ทดสอบ offline แล้ว: `PTransJsonUpdate` ถูกบล็อก, `PGenRawdataTagList`/`PTransJsonList` ผ่าน)
- login ครั้งเดียว (ใช้ `Aquadat2Session`, `AQ2_MAX_TRIES` เดิม) และมี delay 300 ms ต่อ request (`AQ2_GUESS_DELAY_MS`) ทั้งหมดประมาณ 100–150 request
- token ใน URL ถูก mask ใน log/summary แต่ไฟล์ `bundle.js.txt` และ response ดิบอยู่ใน `media/aq2_guess/` **ห้าม commit** (ควรเพิ่มใน `.gitignore`)

## 3. วิธีรันที่ไซต์
```powershell
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-guess 2 RWS 20261122
```
ผลลัพธ์: console แสดงเฉพาะที่ไม่ใช่ 404 + `bin/.../media/aq2_guess/<ts>/summary.tsv` + response ดิบทีละไฟล์

## 4. อ่านผลยังไง → ทำอะไรต่อ
| ผล | ข้อสรุป | งานต่อ |
|---|---|---|
| H1 ได้ 200 และแถวมี `configparam_id, trans_dtm...` | ยกมาทั้งก้อน | เปลี่ยน `URL_DATA_BASE` + token source ใน `AquadatFast` (งานเล็กสุด) |
| H2/H3 ได้ 200 + แถว snake เดิมใน `data[]` | REST ใหม่แต่ SP เดิม | `FetchAPIData` → POST ผ่าน `Aquadat2Session` ส่วน parse ใช้ของเดิม |
| H2 ได้ 400 พร้อม `errors` | route ถูก ส่ง body ผิด | ใช้ชื่อฟิลด์จาก `errors` แล้วรันซ้ำแบบเจาะจง |
| `routes_from_bundle.txt` มีชื่อ Trans/* ที่ไม่ได้เดา | ชื่อจริงต่างจากที่คาด | เปิดเว็บหน้า transaction + DevTools Network ยืนยัน payload |
| ทุกอย่าง 404 | ไม่มีตัวอ่าน transaction ที่เปิดให้ใช้ | รอเอกสาร API ของ Feb หรือใช้ H0 |
