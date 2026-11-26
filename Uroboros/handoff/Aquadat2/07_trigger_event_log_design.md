# Connector box: trigger → event log → case (สรุป design v2)

เขียนเมื่อ 2026-11-26 · สถานะ: **design ยังไม่เขียนโค้ด** · KPI ทำทีหลังสุด
อ้างอิง: `tagdump/out/PLAN_aq2_iot_replay.md` (ผล replay: เลือก fifo2 เป็น trigger, ตัด canary)

## 0. สิ่งที่ตกลงแล้ว

| เรื่อง | ข้อสรุป |
|---|---|
| detector | fifo2 (k=3, window 29, for_polls=2) ทำหน้าที่แค่ trigger "มีการเปลี่ยน" + ทิศ + พารามิเตอร์ |
| การตัดสิน | ชั้น checker เทียบ setpoint กับ actual ตามกฎ แล้วเขียนลง event log |
| lifecycle | event/case มี reset ของตัวเอง ไม่ขึ้นกับคณิตของ detector · operator ack ที่ log |
| การจับคู่ | event ที่เปิดปัญหา + event ที่แก้ปัญหา = case → time2 − time1 (ใช้ทำ KPI ภายหลัง) |
| โค้ด | connector box: กล่องใหญ่ต่อกันตายตัว ข้างในเป็น slot ที่เลือก type/params จาก config หรือ API · ไม่ hard code tag, setpoint, กฎ, severity, ข้อความ |
| ขอบเขตแรก | RW และ TPS (DPS `C7ft01*` ไม่ใช้ เพราะ flow ตามกราฟแรงดัน) · เพิ่มกลุ่มอุปกรณ์สลับกันได้ เช่น ปั๊มจ่ายสารเคมี |

## 1. ภาพรวมกล่อง

```
             config registry (SQLite, FK) ◀── import/export ── cb_config.json
                    │ อ่านตอนเริ่ม/เมื่อ config เปลี่ยน
                    ▼
┌ Input ──────┐  ┌ Detector ┐  trigger  ┌ Checker ───────────────────────┐  ┌ Case ────┐  ┌ Notify ┐
│[source] ×n  │─▶│[detector]│──────────▶│[merge] facts [rule set] [cause]│─▶│[matcher] │─▶│ [sink] │
│ AQ2, SP API │  └──────────┘           │ ↑ [source] SP/actual/group     │  └──────────┘  └────────┘
└─────────────┘                         └────────────────────────────────┘
                         ทุกกล่องเขียนลง runtime store (SQLite): trigger / event / case / audit
```

`[ ]` = slot · type ที่ใช้และ params มาจาก registry

## 2. ไฟล์และชนิดไฟล์

| ไฟล์ | ชนิด | หน้าที่ | อยู่ที่ |
|---|---|---|---|
| Uroboros SQLite DB (ไฟล์เดิม) | `.db` | **source of truth** ของ config registry (หัวข้อ 4) และ runtime store (หัวข้อ 5) | เดิม |
| `cb_config.json` | JSON | ไฟล์ seed/export ของ registry ทั้งชุด ใช้ commit เข้า git, ย้ายเครื่อง, rollback | `Uroboros/config/` |
| `cb_schema/<slot_type>.schema.json` | JSON Schema | บอกว่า slot type แต่ละตัวรับ params อะไร ใช้ validate ตอน import และสร้างฟอร์มของกล่องเล็กใน UI | `Uroboros/config/cb_schema/` |
| `cb_rules/<ruleset>.json` (ทางเลือก) | JSON | ชุดกฎแยกไฟล์ถ้าอยากแก้กฎโดยไม่แตะส่วนอื่น · import เข้า `cb_rule` | `Uroboros/config/cb_rules/` |

กติกา: แก้ผ่าน API/UI → เขียนลง DB → export เป็น `cb_config.json` ได้เสมอ · import ต้องผ่าน schema และ FK ครบก่อนจึงแทนที่ของเดิม (ทั้งชุดใน transaction เดียว)

## 3. API

### 3.1 ที่ Uroboros เรียกออกไป (input slot)

| slot type | ปลายทาง | ใช้กับ |
|---|---|---|
| `aq2_latest` | `api/latest.php` (ทุก 60 วิ ได้ครบทุก tag) | PV ทุก signal, valve %, รอบปั๊ม |
| `aq2_series` | `api/series.php?tag=&from=&to=` | seed 30 ค่า, ค่าเฉลี่ยตอน checker |
| `http` | URL template + JSON path (ตั้งใน registry) | setpoint API ของ user, สถานะอุปกรณ์ |
| `sqlite` | query บน DB เดิม (`metrics_current`, `metric_history`) | ข้อมูลที่ Uroboros มีอยู่แล้ว |
| `const` | ค่าคงที่ใน registry | ทดสอบ / ค่าที่ไม่มี API |

### 3.2 ที่ Uroboros เปิดให้เรียก

| method | path | หน้าที่ |
|---|---|---|
| GET | `/api/cb/config` | export registry ทั้งชุด (= `cb_config.json`) |
| POST | `/api/cb/config/import` | import ทั้งชุด (validate schema + FK, dry-run ได้ด้วย `?dry=1`) |
| GET/PUT | `/api/cb/{entity}` · `/api/cb/{entity}/{id}` | CRUD รายกล่อง: `sources`, `equipment`, `signals`, `groups`, `params`, `rulesets`, `rules`, `detectors`, `sinks` |
| POST | `/api/cb/rules/test` | ป้อน facts แล้วดูว่ากฎข้อไหนตรงและผลเป็นอะไร (ไม่เขียนลง log) |
| GET | `/api/cb/events?state=&param=&group=&since=` | list log |
| POST | `/api/cb/events/{id}/ack` | operator ack |
| GET | `/api/cb/cases?state=open` | case ที่ยังเปิด |
| POST | `/api/cb/cases/{id}/close` | operator ปิด case เอง |
| GET | `/api/cb/monitor/{param}` | ค่าปัจจุบัน, mean, σ, z ของ detector (ใช้ทำกราฟ) |

## 4. Config registry (FK เชื่อมกฎ ↔ กล่อง ↔ input)

```
cb_slot_type ◀── cb_source ◀── cb_signal ──▶ cb_equipment ◀── cb_group_member ──▶ cb_group
                                   ▲                                                  ▲
                                   │ pv / sp                                          │
cb_detector ◀──────────────── cb_param ───────────────────────────────────────────────┘ (scope=group)
cb_ruleset  ◀──────────────────┘   │
   ▲                               └──▶ cb_source (tolerance)
cb_rule
cb_sink
```

### 4.1 ตาราง

| ตาราง | คอลัมน์หลัก | FK | หน้าที่ |
|---|---|---|---|
| `cb_slot_type` | `id`, `kind` (`value`/`tolerance`/`detector`/`sink`), `code` (`http`, `aq2_latest`, `sigma`, `fifo2`, …), `schema_file` | – | type ของกล่องเล็กที่โค้ดรองรับ (เพิ่ม type ใหม่ = เพิ่มคลาส 1 ตัว + 1 แถว) |
| `cb_source` | `id`, `code`, `params_json` | `slot_type_id` → `cb_slot_type` | กล่องเล็กที่ตั้งค่าแล้ว เช่น "SP API ของ RW1" |
| `cb_equipment` | `id`, `code` (`CHEM_P1A`), `name`, `station`, `kind` (`pump`/`valve`/`line`) | – | อุปกรณ์จริง |
| `cb_signal` | `id`, `code`, `role` (`pv`/`sp`/`valve_pct`/`speed`/`status`), `tag`, `unit`, `scale` | `equipment_id` → `cb_equipment`, `source_id` → `cb_source` | ค่าหนึ่งค่าของอุปกรณ์ และมาจาก input ไหน (**FK ที่เชื่อม input กับกล่อง**) |
| `cb_group` | `id`, `code` (`CHEM_DOSE_1`), `kind` (`redundant`/`line`), `aggregate` (`sum`/`mean`/`count_active`), `active_on` (ค่าที่ถือว่าเดินอยู่), `swap_window_sec` | – | ชุดอุปกรณ์ที่สลับกันได้ |
| `cb_group_member` | `position` (`A`/`B`/`C`) | `group_id` → `cb_group`, `equipment_id` → `cb_equipment` | สมาชิกในกลุ่ม |
| `cb_detector` | `id`, `code`, `params_json` (k, window, for_polls) | `slot_type_id` → `cb_slot_type` | ค่าตั้งของ detector |
| `cb_ruleset` | `id`, `code`, `version` | – | ชุดกฎ |
| `cb_rule` | `id`, `ord`, `code` (`C1`…), `when_json`, `then_json`, `enabled` | `ruleset_id` → `cb_ruleset` | กฎ 1 ข้อ (**FK ที่เชื่อมกฎกับกล่อง** ผ่าน ruleset → param) |
| `cb_param` | `id`, `code` (`RW1_flow`), `scope` (`equipment`/`group`), `severity_json`, `settle_json`, `merge_sec`, `enabled` | `pv_signal_id`, `sp_signal_id` → `cb_signal` · `equipment_id` → `cb_equipment` หรือ `group_id` → `cb_group` · `detector_id` → `cb_detector` · `ruleset_id` → `cb_ruleset` · `tolerance_source_id` → `cb_source` · `sink_id` → `cb_sink` | จุดรวม: บอกว่า param นี้ใช้ input ไหน detector ไหน กฎชุดไหน |
| `cb_sink` | `id`, `code`, `params_json` | `slot_type_id` → `cb_slot_type` | ปลายทางแจ้งเตือน (`log_only`, `bellbeast`) |

### 4.2 ตัวอย่างการเชื่อม (RW1)

```
cb_param  RW1_flow ─ pv_signal ─▶ cb_signal RW1A_flow_pv ─ source ─▶ cb_source AQ2_LATEST (aq2_latest)
                  └─ sp_signal ─▶ cb_signal RW1_sp      ─ source ─▶ cb_source RW_SP_API  (http, url=…)
                  └─ detector  ─▶ cb_detector FIFO2_STD (k=3, window=29, for_polls=2)
                  └─ ruleset   ─▶ cb_ruleset DEFAULT v3 ─▶ cb_rule C0…C7
                  └─ tolerance ─▶ cb_source SIGMA3 (sigma, k=3)
                  └─ sink      ─▶ cb_sink LOG_ONLY
```

เปลี่ยนแหล่ง setpoint = แก้ `cb_source RW_SP_API` แถวเดียว · เปลี่ยนกฎ = แก้ `cb_rule` · ไม่แตะโค้ด

## 5. Runtime store (data structure ของ log)

```
ev_trigger ──▶ ev_event_trigger ◀── ev_event ──▶ ev_case_event ◀── ev_case
                                       │
                                       └──▶ ev_audit
```

| ตาราง | คอลัมน์ | FK | หมายเหตุ |
|---|---|---|---|
| `ev_trigger` | `id`, `dir`, `t`, `before`, `at`, `z`, `sigma` | `param_id`, `signal_id`, `equipment_id`, `detector_id` | ที่ detector ส่งมา **แก้ไม่ได้** |
| `ev_event` | `id`, `dir`, `t`, `status`, `check`, `cause`, `severity`, `facts_json`, `sp_before`, `sp_after`, `pv`, `tol`, `check_due`, `check_tries`, `ack_by`, `ack_at`, `updated_at` | `param_id`, `group_id` (null ได้), `rule_id`, `ruleset_id` + `ruleset_version`, `case_id` | แถวใน list log · `status/check/cause` = NULL จน checker เติม |
| `ev_event_trigger` | – | `event_id`, `trigger_id` | trigger หลายตัว (สาย A+B, ปั๊ม A กับ C) รวมเป็น event เดียว |
| `ev_case` | `id`, `scope` (`param`/`group`), `state` (`open`/`closed`), `t_open`, `t_close`, `duration_sec`, `close_reason` (`paired`/`switchover`/`operator_closed`/`timeout`) | `param_id` หรือ `group_id`, `open_event_id`, `close_event_id` | ปัญหา 1 เรื่อง |
| `ev_case_event` | `role` (`open`/`attach`/`close`/`swap_out`/`swap_in`) | `case_id`, `event_id` | event ทุกตัวที่เกี่ยวกับ case |
| `ev_audit` | `ts`, `field`, `old`, `new`, `by` | `event_id` หรือ `case_id` | ใครเปลี่ยนอะไรเมื่อไร |

`ruleset_version` เก็บไว้ใน event เพื่อให้รู้ว่าตัดสินด้วยกฎรุ่นไหน แก้กฎทีหลังแล้ว event เก่าไม่เปลี่ยนความหมาย

### 5.1 รูปข้อมูลระหว่างกล่อง (C#)

```csharp
record Trigger(int ParamId, int SignalId, int EquipmentId, char Dir, DateTimeOffset T,
               double Before, double At, double Z, double Sigma);

record Facts(bool SpAvailable, bool SpChanged, char SpDir, bool SpDirMatches, bool PvOnSp,
             bool CaseOpen, string? CaseDir, int Tries,
             // กลุ่มอุปกรณ์ (หัวข้อ 6)
             string? ActiveBefore, string? ActiveAfter, bool PeerOpposite, bool GroupTotalOk);

record Verdict(string Status, string? Check, string? Cause, string? Severity,
               string CaseAction /* none|open|attach|close|switchover */, int RuleId);

interface IValueSource   { Task<ValuePoint?> GetAsync(Signal s, DateTimeOffset at, CancellationToken ct); }
interface ITriggerDetector { (object State, Trigger? Out) Step(object state, DateTimeOffset ts, double value); }
interface ITolerance     { double Of(Trigger t, double? sp); }
interface IAlarmSink     { Task<bool> SendAsync(string payloadJson, ILogger log, CancellationToken ct); } // มีอยู่แล้ว
```

## 6. กลุ่มอุปกรณ์ที่สลับกันได้ (ปั๊มจ่ายสารเคมี A/B/C)

### ปัญหา
ปกติเดิน 2 จาก 3 ตัว เช่น AB · operator สลับเป็น BC:
- valve % ของ A ลด → trigger `A "-"` → ถ้าจับคู่ระดับอุปกรณ์ จะเปิด case รอ `A "+"` ที่ไม่มีวันมา
- valve % ของ C เพิ่ม → trigger `C "+"` → ไม่มี case ของ C ให้ปิด
- ผล: case ของ A ค้างตลอดไป

### วิธีแก้: ตั้ง param ระดับกลุ่ม
1. `cb_param.scope = group` → case ผูกกับ `group_id` ไม่ใช่อุปกรณ์ตัวเดียว
2. checker รวม trigger ของสมาชิกในกลุ่มที่เกิดห่างกันไม่เกิน `swap_window_sec` เป็น event เดียว (`ev_event_trigger`)
   - ต้องตั้ง `settle_sec` ≥ `swap_window_sec` เพื่อให้ trigger ของตัวที่ขึ้นมาถึงก่อน checker ตัดสินตัวที่ลง
3. facts ระดับกลุ่ม:
   - `active_before` / `active_after`: สมาชิกที่ค่า ≥ `active_on` ก่อนและหลัง (เช่น `AB` → `BC`)
   - `peer_opposite`: มีสมาชิกตัวอื่น trigger ทิศตรงข้ามในช่วง swap window
   - `group_total_ok`: ค่ารวมของกลุ่มตาม `aggregate` (เช่น ผลรวม valve % หรืออัตราจ่ายสาร) ก่อนและหลังต่างกันไม่เกิน tol
4. กฎเพิ่ม (อยู่ใน `cb_rule` ไม่อยู่ในโค้ด):

```json
{ "code": "C7", "when": { "peer_opposite": true, "group_total_ok": true },
  "then": { "status": "switchover", "check": "self_reset", "severity": "info",
            "cause": "swap {active_before}→{active_after}", "case": "switchover" } },
{ "code": "C8", "when": { "peer_opposite": false, "group_total_ok": false },
  "then": { "status": "mismatch", "severity": "{severity_by_dir}", "case": "open" } }
```

`case: switchover` = ไม่เปิด case ใหม่ และถ้ามี case เปิดอยู่ของกลุ่มนี้ (เช่น A ทริปก่อนแล้ว operator เอา C ขึ้นแทน) ให้ปิดด้วย `close_reason = switchover` และบันทึก `swap_out` = A, `swap_in` = C

### ตัวอย่าง
| เหตุ | trigger | ผล |
|---|---|---|
| operator สลับ AB → BC ตามรอบ | `A "-"` + `C "+"` ในช่วง swap window, ผลรวมคงเดิม | event เดียว: `switchover`, `self_reset`, `swap AB→BC` · ไม่มี case ค้าง |
| ปั๊ม A ทริป ไม่มีใครขึ้นแทน | `A "-"` อย่างเดียว, ผลรวมลด | `mismatch` → เปิด case ของกลุ่ม |
| ต่อจากข้างบน: operator เอา C ขึ้นแทน | `C "+"`, ผลรวมกลับมา | `back_to_normal` (กฎ C1 ระดับกลุ่ม) → ปิด case, `swap_out` A, `swap_in` C, ได้ time2 − time1 |
| สลับ AB → AC | `B "-"` + `C "+"` | เหมือนแถวแรก `swap AB→AC` |

## 7. ชุดกฎเริ่มต้น (DEFAULT, เก็บใน `cb_rule`)

| ord | code | when | then |
|---|---|---|---|
| 1 | C0 | SP ไม่มี และยัง retry ได้ | retry |
| 2 | C0x | SP ไม่มี | `no_sp`, warning |
| 3 | C7 | มีอุปกรณ์อื่นในกลุ่มขยับทิศตรงข้าม และผลรวมกลุ่มคงเดิม | `switchover`, self_reset, ปิด case ของกลุ่มถ้ามี |
| 4 | C1 | case เปิดอยู่, ทิศตรงข้าม, PV ถึง SP | `back_to_normal`, paired, ปิด case |
| 5 | C6 | case เปิดอยู่, ทิศเดียวกัน | `escalate`, ผูกเข้า case เดิม |
| 6 | C2 | SP เปลี่ยนทิศเดียวกัน, PV ถึง SP | `normal`, self_reset |
| 7 | C3 | SP ไม่เปลี่ยน, PV อยู่ที่ SP | `transient`, self_reset |
| 8 | C4 / C8 | SP ไม่เปลี่ยน, PV ไม่ถึง SP (หรือผลรวมกลุ่มเปลี่ยน) | `mismatch`, เปิด case |
| 9 | C5 | SP เปลี่ยน แต่ PV ไม่ตาม | `not_following`, เปิด case |
| – | – | ไม่มีกฎตรง | `unmatched` + เก็บ facts ไว้ดูเพื่อเพิ่มกฎ |

param ที่ไม่มี SP (เช่น valve % ของปั๊มเคมี) ให้ตั้ง `sp_signal_id = NULL` และใช้ ruleset ที่ไม่มี C0/C0x

## 8. ลำดับงาน

1. Registry: ตาราง `cb_*` + import/export `cb_config.json` + schema validate
2. Detector box: แปลง `step()` ของ fifo2 จาก `aq2_replay.py` เป็น C# + unit test เทียบกับ CSV ของ replay
3. Input box: slot `aq2_latest`, `aq2_series`, `http`, `const`
4. Runtime store: ตาราง `ev_*`
5. Checker box: facts + rule engine อ่าน `cb_rule` + merge trigger + facts ระดับกลุ่ม
6. Case box: จับคู่ระดับ param และ group, switchover
7. API `/api/cb/*`
8. Shadow 1–2 วัน (`sink = log_only`) → เปิด sink จริง
9. KPI จาก `ev_case.duration_sec`
