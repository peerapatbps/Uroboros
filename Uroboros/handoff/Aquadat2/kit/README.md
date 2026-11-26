# Aquadat2 READ-guess field kit

ชุดทดสอบสมมุติฐาน "การอ่าน `Data` ย้ายไปไหนใน aquadat2" สำหรับรันที่ไซต์ (ต้องอยู่ในเครือข่าย MWA) เหตุผลของแต่ละสมมุติฐานอยู่ใน [../05_read_hypotheses.md](../05_read_hypotheses.md)
**ทุก step อ่านอย่างเดียว** ชื่อ action ที่ดูเหมือนการเขียน (Update/Save/Delete/…) จะถูกบล็อกในโค้ด

## ของในชุด
| ไฟล์ | หน้าที่ |
|---|---|
| `bin\Uroboros.exe` | build แบบ single-file (ต้องมี .NET 10 Runtime x64) **ไม่อยู่ใน git**: build ใหม่ด้วยคำสั่งด้านล่าง |
| `aquadat2.ini.template` | แม่แบบ credential (`[LOGIN] USERNAME=water.mwa\<samaccount>`, `PASSWORD=`) |
| `_config.cmd` | **แก้ที่นี่**: `PLANT`, `STTYPE`, `DAY` (ว่าง = เมื่อวาน), `DELAY_MS` |
| `_run.cmd` | ตัวรันภายใน (log + กันการ login ซ้ำเมื่อล้มเหลว) |
| `results\` | ผลลัพธ์ทั้งหมด (สร้างตอนรัน, ไม่อยู่ใน git) |

## ลำดับการรัน (ดับเบิลคลิก)
| # | สคริปต์ | ทดสอบอะไร | login? | ดูผลที่ |
|---|---|---|---|---|
| 0 | `00_check_env.cmd` | มี exe/.NET 10/ini ไหม, เข้าถึง aquadat2 ได้ไหม (ถ้าไม่มี ini จะ copy จาก repo build หรือเปิด notepad ให้กรอก) | ไม่ | หน้าจอ |
| 1 | `01_login.cmd` | ADFS SAML login อย่างเดียว | 1 ครั้ง | หน้าจอ |
| 2 | `02_R_recon.cmd` | **R**: ดึง JS bundle ของ SPA → รายชื่อ `/api/<Ctrl>/<Action>` ทั้งหมด + swagger | 1 | `results\routes_from_bundle.txt` |
| 3 | `03_H1_lift.cmd` | **H1**: `GET /api/aquaDATService/Data` path เดิม × 4 prefix × (Bearer / `?token=` / ทั้งคู่) | 1 | 200 + แถว `configparam_id…` = ยกมาทั้งก้อน |
| 4 | `04_H4_enroll.cmd` | **H4**: `Enroll` เดิมยังมี route ไหม (GET, ไม่ส่งรหัส) | 1 | 405 = ยังมี |
| 5 | `05_H2_rest.cmd` | **H2**: `POST {}` ไปยังชื่อที่เดา (`PTransJsonList`…) + route Trans/Data จาก step 2 | 1 | `results\alive_routes.txt` |
| 6 | `06_H3_bodies.cmd [route…]` | **H3**: body 4 แบบบน route ที่ยังตอบ (หรือ route ที่ส่งเป็น argument) | 1 | 200 = เจอ / 400 = ดู `fields:` |
| — | `99_run_all.cmd` | R, H1, H4, H2, H3 ใน **login ครั้งเดียว** | 1 | ทั้งหมด |
| — | `98_pack_results.cmd` | zip `results\` เพื่อนำกลับมาวิเคราะห์ | ไม่ | `aq2_guess_results_<ts>.zip` |

แนะนำให้รัน: `00` → `01` → `99` (หรือไล่ทีละ step ถ้าต้องการดูทีละขั้น) → `98`
ถ้าเห็นชื่อน่าสนใจใน `routes_from_bundle.txt` หรือใน DevTools ให้ยิงตรงด้วย
`06_H3_bodies.cmd /apibackend/api/Trans/<ชื่อที่เจอ>`

## การอ่านสถานะ
`404` = ไม่มี route · `405` = มี route แต่ verb ผิด · `400/415` = มี route แต่ body ผิด (บรรทัด `fields:` จะบอกชื่อฟิลด์ที่ต้องส่ง) · `401/403` = มี route แต่ auth ผิดแบบ · `200` = เจอ
หน้าจอแสดงเฉพาะผลที่ไม่ใช่ 404 รายละเอียดทุก request อยู่ใน `results\<ts>_<steps>\summary.tsv` และไฟล์ `NNN_*.txt`

## ป้องกัน AD lockout
- แต่ละ step login **ครั้งเดียว** (`AQ2_MAX_TRIES=1` ตามค่าเริ่มต้นของโค้ด)
- ถ้า login ล้มเหลว (หรือเชื่อมต่อไม่ได้) สคริปต์จะสร้าง `results\LOGIN_FAILED.flag` และ **ทุก step จะไม่ทำงาน** จนกว่าจะแก้ ini แล้วลบ flag นี้เอง
- รัน `00_check_env.cmd` ก่อนเสมอ ถ้า aquadat2 ไม่ตอบ 200 ไม่ต้องรัน step อื่น

## ความลับ
- `bin\media\aquadat2.ini` มีรหัส AD จริง → ถูก ignore โดย git (`**/media/aquadat2.ini`, `bin/`)
- `results\` และไฟล์ zip ถูก ignore แล้ว token ใน URL ถูก mask แต่ response ดิบอาจมีข้อมูลภายใน ห้ามนำไปเผยแพร่

## Build `bin\` ใหม่ (หลังแก้โค้ด probe)
```powershell
dotnet publish Uroboros/Uroboros.csproj -c Release -r win-x64 --self-contained false -p:PublishSingleFile=true -p:IncludeNativeLibrariesForSelfExtract=true -o Uroboros/handoff/Aquadat2/kit/bin
```
(รันจาก root ของ repo) ถ้าเครื่องที่ไซต์ไม่มี .NET 10 Runtime ให้เปลี่ยนเป็น `--self-contained true` ไฟล์จะใหญ่ขึ้นแต่รันได้เลย

## env ที่ใช้ได้ (ตั้งก่อนรัน ถ้าต้องการ)
`AQ2_BASE` (host), `AQ2_USER`/`AQ2_PASS` (แทน ini), `AQ2_GUESS_DELAY_MS`, `AQ2_GUESS_ROUTE` (route เพิ่มสำหรับ H3), `AQ2_GUESS_STEPS`/`AQ2_GUESS_OUT` (ตั้งโดย `_run.cmd` อยู่แล้ว)
