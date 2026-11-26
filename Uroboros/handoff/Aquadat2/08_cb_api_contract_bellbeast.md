# Connector box API — สัญญาระหว่าง Uroboros กับ BellBeast (ขั้นที่ 7)

เขียนเมื่อ 2026-11-26 · ฝั่ง Uroboros เสร็จและมี test แล้ว (`Uroboros/CbApi.cs`, `Uroboros.Tests/CbApiTests.cs`) · ฝั่ง BellBeast: proxy route เสร็จแล้ว (`BellBeast/Endpoints/CbEndpoints.cs`, `BellBeast.Tests/CbProxyTests.cs`) · UI ยังไม่ทำ
อ้างอิง: `07_trigger_event_log_design.md` หัวข้อ 3.2 · BellBeast `README.md` หัวข้อ API Access

## 1. หลักการ

```
browser ──▶ BellBeast /api/cb/* (443) ──server-side──▶ Uroboros http://localhost:8888/api/cb/*
            สิทธิ์: pub / page / user / admin              ไม่มี login, เชื่อ caller ตัวเดียวคือ BellBeast
            ack/close: เขียน `by` ทับจาก ctx.User.Identity.Name
```

- **browser ไม่เรียก Uroboros ตรง** เหมือน card อื่นของ MHxView: BellBeast map route ของตัวเองแล้ว forward ไป `backendBaseUrl` (`App_Data/backend-config.json`)
- **Uroboros ตอบ JSON ที่ relay ได้ทันที:** snake_case, สำเร็จ = `{ "ok": true, ... }`, ล้มเหลว = `{ "ok": false, "error": "<code>", "message": "..." }` แบบเดียวกับ `/api/alarm/active` · ใช้ `ProxyUroborosGetAsync` เดิมได้ (ส่ง query string + status + body ผ่านตรง, Uroboros ล่ม = 502 JSON)
- **ใครทำ (`by`) มาจาก BellBeast เท่านั้น:** ack / ปิด case ต้องให้ BellBeast เขียน `by` ทับด้วยชื่อผู้ใช้ที่ login อยู่ ห้ามเชื่อค่าที่ browser ส่งมา · **ห้ามใส่ `by` ใน body ของการแก้ config** (PUT รายการ / import) เพราะ schema ไม่รับฟิลด์ที่ไม่รู้จัก (`additionalProperties: false`) จะได้ 400
- **กันแก้ config ทับกัน:** ใช้ `?rev=` ใน query string (ไม่ใช้ header `If-Match` เพราะ relay เดิมไม่ส่ง header ต่อ) · ทุกคำตอบที่อ่าน config มี `rev` และ header `ETag`
- **เวลา:** ฟิลด์ปกติเป็น ISO 8601 พร้อม offset ของเครื่อง Uroboros (เช่น `2026-11-23T13:56:00+07:00`) · ฟิลด์ `*_ms` เป็น unix ms (UTC) ใช้เรียง/วาดกราฟ · `since=` รับได้ทั้ง unix ms และ ISO
- **ตัวเลข:** JSON มาตรฐานเสมอ (InvariantCulture) แม้เครื่องจะเป็น locale ไทย · ค่าที่ยังไม่มี (NaN ตอน seed) = `null`

## 2. Route ฝั่ง Uroboros และสิทธิ์ที่แนะนำให้ map ใน BellBeast

| Method | Uroboros path | ทำอะไร | กลุ่มใน BellBeast (แนะนำ) |
|---|---|---|---|
| GET | `/api/cb/summary` | ตัวเลขสำหรับ card: case เปิด, event ยังไม่ ack แยก severity, event ล่าสุด 10 ตัว, case เปิด 20 ตัว | `page` |
| GET | `/api/cb/events?state=&status=&severity=&param=&group=&since=&limit=` | list log (ใหม่สุดก่อน) · `state` = `pending` / `decided` / `unacked` / `acked` | `page` |
| GET | `/api/cb/events/{id}` | event + facts + triggers + case + audit | `page` |
| POST | `/api/cb/events/{id}/ack` | body `{ "by": "...", "note": "..." }` · ack ได้ครั้งเดียว (ครั้งที่ 2 ตอบ `already_acked: true`) | `user` (BellBeast ใส่ `by`) |
| GET | `/api/cb/cases?state=open\|closed&param=&since=&limit=` | case · case ที่ยังเปิดมี `age_sec` ไว้ทำตัวจับเวลา | `page` |
| GET | `/api/cb/cases/{id}` | case + event ทุกตัว (role, swap_out/swap_in) + audit | `page` |
| POST | `/api/cb/cases/{id}/close` | operator ปิดเอง body `{ "by": "...", "note": "..." }` | `user` (BellBeast ใส่ `by`) |
| GET | `/api/cb/monitor` | param ไหนมี sample จาก detector บ้าง + runner ทำงานอยู่ไหม | `page` |
| GET | `/api/cb/monitor/{param}?n=` | ค่า, center, σ̂, z, แถบ lo/hi = center ± k·σ̂, outlier, alarm ย้อนหลัง n จุด (≤ 1440) | `page` |
| GET | `/api/cb/config` | registry ทั้งชุด (= cb_config.json) | `admin` |
| POST | `/api/cb/config/import?dry=1&rev=` | import ทั้งชุด | `admin` |
| GET | `/api/cb/schema` · `/api/cb/schema/{slot_type}` | JSON Schema ของไฟล์และของ params แต่ละ slot type ใช้สร้างฟอร์ม | `admin` |
| GET | `/api/cb/{entity}` · `/api/cb/{entity}/{code}` | entity = `slot_types`, `sources`, `equipment`, `signals`, `groups`, `detectors`, `rulesets`, `sinks`, `params` | `admin` |
| PUT | `/api/cb/{entity}/{code}?dry=1&rev=` | สร้าง/แก้ 1 รายการ (body = รูปเดียวกับใน cb_config.json) | `admin` |
| DELETE | `/api/cb/{entity}/{code}?dry=1&rev=` | ลบ 1 รายการ (ถ้า log ยังอ้างอยู่จะไม่ยอม) | `admin` |
| GET | `/api/cb/rules?ruleset=` · `/api/cb/rules/{ruleset}/{code}` | กฎ | `admin` |
| PUT / DELETE | `/api/cb/rules/{ruleset}/{code}?dry=1&rev=` | แก้/ลบกฎ 1 ข้อ | `admin` |
| POST | `/api/cb/rules/test` | body `{ "param" \| "ruleset", "dir", "facts": {...} }` → กฎที่ชนะ + verdict + `trace` บอกทุกกฎว่าตกที่ fact ไหน (ไม่เขียน log) | `admin` |

## 3. ข้อมูลที่ตอบกลับ (ตัวอย่างย่อ)

Event (ใน list และ detail):

```json
{ "id": 1, "param": "RW1_flow", "group": "RW1_LINES", "dir": "-",
  "t": "2026-11-23T13:56:00+07:00", "t_ms": 1795416960000,
  "state": "unacked", "status": "mismatch", "check": null, "cause": null, "severity": "critical",
  "rule": "C4", "ruleset": "DEFAULT", "ruleset_version": 1,
  "sp_before": 31000, "sp_after": 31000, "pv": 18234.5, "tol": 690,
  "check_due": null, "check_tries": 0, "case_id": 1, "case_action": "open",
  "ack_by": null, "ack_at": null, "updated_at": "2026-11-23T13:56:00+07:00" }
```

Case:

```json
{ "id": 1, "scope": "group", "param": "RW1_flow", "group": "RW1_LINES", "state": "open",
  "t_open": "...", "t_open_ms": 1795416960000, "t_close": null, "duration_sec": null, "age_sec": 600,
  "close_reason": null, "open_event_id": 1, "close_event_id": null,
  "severity": "critical", "status": "mismatch", "cause": null, "dir": "-" }
```

Error จากการแก้ config ชี้ทั้งตำแหน่งในไฟล์และตำแหน่งในรายการที่แก้ (ใช้ `item_path` ผูกกับช่องในฟอร์ม):

```json
{ "ok": false, "error": "invalid", "message": "1 problem(s); nothing was changed", "dry_run": false,
  "errors": [ { "path": "$.params[2].sp_signal", "item_path": "$.sp_signal", "message": "unknown signal 'NOPE_sp'" } ] }
```

## 4. Error code

| HTTP | `error` | เมื่อไร | BellBeast ควรทำ |
|---|---|---|---|
| 400 | `invalid` | config ไม่ผ่าน schema / FK / log ยังอ้าง | แสดง `errors[]` ที่ช่องตาม `item_path` |
| 400 | `by_required` | ack / close ไม่มี `by` | bug ฝั่ง BellBeast (ต้องใส่จาก login เสมอ) |
| 400 | `bad_json`, `empty_body`, `bad_query`, `bad_id`, `bad_state`, `bad_dir`, `code_mismatch`, `param_or_ruleset`, `bad_fact` | ส่งข้อมูลผิดรูป | แสดง `message` |
| 404 | `not_found` | ไม่มี id / code / route นั้น | |
| 405 | `method_not_allowed` | method ผิด | |
| 409 | `rev_conflict` | มีคนแก้ config ก่อน | โหลดใหม่แล้วให้ผู้ใช้แก้ซ้ำ |
| 409 | `already_closed` | ปิด case ที่ปิดแล้ว | รีเฟรช |
| 500 | `cb_error` | DB/IO ผิดพลาด | แสดง `message` |
| 502 | (BellBeast) | Uroboros ไม่ตอบ | ใช้ข้อความ engine unreachable แบบ card อื่น |

## 5. งานฝั่ง BellBeast

**เสร็จแล้ว (proxy):**

- `backend-config.json` มี `"cbApiPath": "/api/cb"` · `BackendConfigProvider` อ่านค่านี้ (ค่าเริ่ม `/api/cb`, ตัด `/` ท้าย)
- `Endpoints/CbEndpoints.cs` map ทุก route ตามกลุ่มในหัวข้อ 2 · ส่ง method, query string, body ต่อ · ส่ง status, body, `ETag` กลับ · Uroboros ไม่ตอบ = 502 `{ "ok": false, "error": "engine_offline" }` (แบบเดียวกับ task table)
- ack / close: อ่าน body (ว่างได้) แล้วเขียน `by` ทับด้วยชื่อที่ login · body ที่ไม่ใช่ JSON object = 400 `bad_json` ไม่ส่งต่อ · ไม่มีชื่อผู้ใช้ = 403 `no_actor`
- entity ใน URL จำกัดแค่ 9 ชื่อ (regex) นอกนั้น 404 ไม่ส่งต่อ
- `BellBeast.Tests/CbProxyTests.cs` 31 test

**ยังไม่ทำ (UI):**

1. MHxView card: เรียก `/api/cb/summary` ทุก 30–60 วิ · list event/case + ปุ่ม ack / ปิด case (ปุ่มใช้ได้เฉพาะผู้ใช้ที่ login)
2. หน้า admin: ฟอร์มแก้ param/กฎจาก `/api/cb/schema`, ปุ่ม dry-run, rule tester จาก `/api/cb/rules/test`
3. กราฟ monitor จาก `/api/cb/monitor/{param}` (ใช้ได้หลังขั้น 8)

## 6. ข้อจำกัดตอนนี้

- `/api/cb/monitor/*` ว่างจนกว่าจะมี runner ขั้น 8 (`running: false`)
- Uroboros ไม่มี auth ของตัวเอง ใครเข้าถึงพอร์ต 8888 ได้ก็แก้ config ได้ (เหมือน API อื่นของ Uroboros) · ต้องพึ่ง firewall ให้เข้าได้เฉพาะ BellBeast/localhost
- ยังไม่บันทึกว่าใครแก้ config (audit ของ registry ยังไม่มี)
