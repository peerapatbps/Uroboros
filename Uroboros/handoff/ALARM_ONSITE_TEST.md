# Alarm engine — เช็กลิสต์ทดสอบหน้างาน

สร้างตามแผน `C:\Users\peera\.claude\plans\grill-me-grill-me-hashed-hopper.md` (unit/integration test 223 ตัวผ่านแล้ว แต่ยังไม่เคยรันกับ engine/BellBeast/RTU จริง)

## Task ใหม่ (ดู/ปรับ interval ที่ AdminPage)
| task | interval | หน้าที่ |
|---|---|---|
| `metric.history.sample` | 30s | `metrics_current` (data.db) → `history.db` |
| `Alarm.warmup` | 30s | คุม `alarm_mode` FSNL → SYNC |
| `alarm.eval` | 30s | eval rule + ส่ง payload level-based |
| `eventclass.sync` | 120s | ดึง Event Class จาก LabVenture (`LABVENTURE_URL`, default `http://localhost:8889`) |

> ต้อง **Start/enable** task เหล่านี้ใน AdminPage (ยังไม่ได้ตรวจว่า default เปิดอยู่)

## ลำดับทดสอบ
1. **history**: รัน engine → ~1 นาทีต่อมา `history.db` (ข้าง exe) มีแถว ทุก 30 วินาที
   ```bash
   sqlite3 history.db "select stream,param,count(*),max(ts) from metric_history group by 1,2"
   ```
   - ไม่มี `rw_level`; `src_ts` ต้องเปลี่ยนทุก sample ถ้า refresh task ทำงาน
2. **dry-run ก่อนส่งจริง**: ตั้ง `ALARM_EMIT_DRYRUN=1` แล้วดู
   - `GET http://localhost:8888/api/alarm/state` → mode, สถานะแต่ละ rule (`state`), alarm ล่าสุด, event class sync
   - ไฟล์ `alarm_last_payload.json` ข้าง exe = payload ที่จะส่ง
3. **FSNL → SYNC**: หลัง engine start ครบ `warmup_minutes` (15) และมี window ที่ "ready" อย่างน้อย 1 param → `alarm_mode` เปลี่ยนเป็น `SYNC` (log `[WARMUP] mode=...`) ก่อนหน้านั้น anomaly rule ต้องไม่ทำงาน
   - ถ้าค้าง FSNL ดู `rules[].state` ใน `/api/alarm/state` (เช่น `history 12/31 rows`, `source stale`, `fresh 20/30`)
4. **threshold**: rule ใน `alarm_rules.json` ส่งมา `enabled:false` และค่า limit เป็น placeholder — **ตั้งค่าจริงแล้วค่อย `enabled:true`** (AirP1/2, SVwater_flow, cl_S*/cl_D* ของ CHEM1/2) ไฟล์ reload อัตโนมัติเมื่อแก้ (ไม่ต้อง restart)
5. **anomaly**: เฝ้าดู `z` ของ flow แต่ละ line ใน `/api/alarm/state` ช่วงเดินปกติ ว่า |z| ปกติอยู่ระดับไหน → ปรับ `k` / `sigma_floor` (ตอนนี้ k=2.0, sigma_floor=50 เป็น placeholder)
6. **ส่งจริง**: เอา `ALARM_EMIT_DRYRUN` ออก → BellBeast room ต้องเห็น device `uroboros-alarm` และ data มี `alarm_mode` + `alarms[]`
   - ถ้าจะใช้ endpoint เฉพาะแทน room: ตั้ง `ALARM_EMIT_PATH` (payload ส่งตรง ไม่ห่อ `{Key,Data}`)
7. **lab**: ต้องมี Event Class ที่ LabVenture ส่งมา โดย `source_metric` เป็น `{ "kind": "lab_sample", "configparam_id": N }` หรือ `"lab:N"`; ดู `/api/metrics/schema` สำหรับรายการ `configparam_id` ที่มีจริง

8. **ข้อมูลสำหรับหน้า monitor ของ BellBeast**
   - `GET http://localhost:8888/api/alarm/monitor` → ทุก rule มี `value/mean/sigma/z/upper/lower/status/reason`
   - `GET http://localhost:8888/api/metrics/history?stream=RWP1&param=rwp1_flowp1&n=120` → อนุกรมพร้อม z แบบ rolling
   - ใช้สองตัวนี้ดู |z| ช่วงเดินปกติเพื่อตั้ง `k` ก่อนเปิดส่งจริง

## จุดที่ยังเดา/ต้องเช็คหน้างาน
- รูปแบบ response ของ LabVenture `/labventure/api/eventclass` (รองรับ array ตรง ๆ หรือห่อใน `items`/`event_classes`/`data`) — ถ้าไม่ตรงดู `last_error` ใน `/api/alarm/state`
- BellBeast room จะรับ `Data` เป็น JSON ซ้อนขนาดนี้ได้ไหม (เดิมรับ object เล็ก ๆ) และ device ฝั่งปลายทางอ่าน `alarm_mode`/`alarms[]` ได้หรือยัง
- clip id ใน `message_template` (`s_*`) เป็นชื่อชั่วคราว ต้อง map กับคลังเสียงของ BellBeast
- หน่วย flow: ในระบบเป็น m³/h (ไม่ใช่ m³/s)
- เวลา lab (`sample_date`/`sample_time`) ถูกตีความเป็นเวลาท้องถิ่นของเครื่อง

## ค่า default สำคัญ (`alarm_rules.json` → `mode`)
`warmup_minutes 15` · `min_fresh_ratio 0.9` · `stale_sec 300` · `interval_sec 30` (ต้องตรงกับ `metric.history.sample`) · `clear_grace_sec 120`
anomaly: window 30 sample, k=2.0 (ต้อง > ~1.73 ไม่งั้น ramp ตอน startup จะ alarm), z วัดค่าล่าสุดเทียบ mean/σ ของ window
