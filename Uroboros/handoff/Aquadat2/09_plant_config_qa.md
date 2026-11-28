# 09 — ถาม-ตอบ config ให้ตรงโรงงาน

เริ่ม 28 พ.ย. 2026 · ต่อจาก `group_up/handoff2611.md` หัวข้อ 5

## ขั้นที่ 0 (ทำก่อนหัวข้อ A–F): box ประเมินตัวเอง ไม่เช็คกฎ

user ต้องการให้ connector box ประเมินตัวเองก่อน (z-score + fifo2 จากค่า PV ของสัญญาณนั้น) ยังไม่ดึงค่าจากแหล่งอื่น ยังไม่ใช้กฎ C0–C8 · ข้อความ alarm เช่น "RW1 อัตราการไหลมีการเปลี่ยนแปลง" · เมื่อขั้นนี้ทำงานได้ดีแล้วค่อยปรับต่อ

| # | คำถาม | คำตอบ | ผลต่อ config |
|---|---|---|---|
| 0.1 | "ไม่ต่อ input ใดๆ" หมายถึงอะไร | ใช้ข้อมูลของสัญญาณนั้นประเมินตัวมันเอง: 30 ค่าล่าสุด → mean, σ → z ของค่าล่าสุด (fifo2) · ค่าอ่านจาก URL AQ2 ที่ตั้งไว้แล้ว (`latest.php` ทุกนาที, `series.php` ตอน seed) · ไม่ใช้ input อื่น (ยืนยันแล้ว) | param ใหม่ไม่ตั้ง `sp_signal` · ไม่ใช้กลุ่ม/peer · PV อ่านจาก `AQ2_LATEST`, seed จาก `AQ2_SERIES` |
| 0.2 | RW1 แจ้งเป็นผลรวม A+B หรือแยกสาย | แยกสาย A / B | param ใหม่ `RW1A_flow`, `RW1B_flow` (scope equipment) · `RW1_flow` (กลุ่ม) ยังปิดไว้ |
| 0.3 | แจ้งทันทีหรือรอให้ค่านิ่ง | แจ้งทันที | `settle_sec 0`, `max_tries 0` |
| 0.4 | ข้อความ alarm | ใช้รหัส + ทิศ จาก config ล้วน | ruleset ใหม่ `CHANGE_ONLY` มีกฎเดียว `when {}` (= เข้าทุกครั้ง) · `cause "{param} มีการเปลี่ยนแปลง ({dir})"` · `case none` |

| 0.5 | กฎ / SP คืออะไรใน box | threshold ที่คนสร้างจากแผนหรือแหล่งอื่น ใส่ภายหลัง มีหรือไม่มีก็ได้ · cb.runner ทำ FSNL/SYNC เองอยู่แล้ว ไม่ต้อง import ชุดใหญ่ | ruleset ของ param เป็น optional (แก้โค้ด 28 พ.ย.) · ไม่ใช้ `CHANGE_ONLY` |

### สถานะบนเครื่องจริง (28 พ.ย. 09:15)

- deploy แล้ว (Uroboros + BellBeast) · backup เดิม `Fullscale_V3\_backup\before_optrs_20261128_091147` (รวม data.db) · ไฟล์ที่ลง `Fullscale_V3\_staging_cb_20261128\`
- data.db migrate แล้ว (ruleset_id nullable, default_then_json) · param เดิม 7 ตัวครบ · FK ไม่เสีย
- เพิ่ม `RW1A_flow`, `RW1B_flow` แล้ว (rev `ed674ebc`) · cb.runner OK รอบละ ~80 ms · ทั้งสองสาย SYNC ทันที (seed จาก series) · ยังไม่มี event
- ยังไม่ commit

### ขั้นที่ 0b (28 พ.ย. 10:30): ทุก tag ใน latest.php = 1 param เปิดทุกตัว

- user: ให้ Alarm Monitor แสดงครบทุก tag ที่ URL ดึงมา ยังไม่ต้องคิดเรื่องกลุ่ม (A+B ฯลฯ) และเปิดทุกตัว
- import แล้ว rev `2b2cdda9` (ก่อนหน้า `ed674ebc`, config ก่อนแก้อยู่ใน scratchpad `config_before_alltags.json`): equipment +98, signal +98, param +113 (scope equipment, ไม่มีกฎ, `default_then` เหมือน RW1A/B, severity ทั้งสองทิศ = warning, settle 0, sink LOG_ONLY) · รวมเปิด 115 param
- code param = ชื่อ tag (ขึ้นต้นด้วยตัวเลข → เติม `T`, อักขระพิเศษ → `_`) · tag ที่มี signal อยู่แล้วใช้ signal เดิม
- `AQ2_LATEST`: เอา `accept_status` ออก (= รับทุก status: active/idle/unknown/stuck/bad/duplicate) · ยังคง `min_q 192`
- param กลุ่มเดิม 7 ตัว (RW1_flow ฯลฯ) ยังปิด · หน้า Alarm Monitor ซ่อน param ที่ปิดเป็นค่าเริ่ม + มีช่องค้นหา
- หลังรีสตาร์ท: cb.runner OK (~640 ms/รอบ) · 114 สัญญาณ SYNC · `P6_7P02B_SPEED (2)` ไม่มีค่าเพราะ AQ2 ให้ q=4 (status duplicate)

### สิ่งที่แก้ในโค้ด (28 พ.ย.)

- `param.ruleset` ไม่บังคับแล้ว · มีช่องใหม่ `param.default_then` (รูปแบบเดียวกับ `rule.then` แต่ไม่มี `retry`) = ผลเมื่อ param ไม่มี ruleset หรือไม่มีกฎข้อไหนเข้า · param ที่ไม่มีทั้งสองอย่างจะ import ไม่ผ่าน
- param เดิมที่มี ruleset และไม่มี `default_then` ทำงานเหมือนเดิมทุกอย่าง (ไม่เข้ากฎ = `unmatched`)
- DB: `cb_param.ruleset_id`, `ev_event.ruleset_id/ruleset_version` เป็น nullable + คอลัมน์ `cb_param.default_then_json` · data.db เดิม migrate เองตอนเปิดแอป (rebuild ตาราง เก็บแถวและ id เดิม)
- BellBeast Admin: ฟอร์มสร้างจาก schema เอง (มีช่อง default_then) · ตาราง param แสดง "ไม่มีกฎ" · หน้าทดสอบกฎบอกว่าใช้ default_then

### config ที่จะใส่เมื่อ deploy แล้ว (ทีละตัวผ่าน `PUT /api/cb/params/{code}?dry=1&rev=`)

- param `RW1A_flow` · scope equipment · pv `RW1A_flow_pv` · equipment `RW1_LINE_A` · detector `FIFO2_STD` · ไม่มี ruleset · sink `LOG_ONLY` · severity by_dir `+ warning`, `- critical` · settle `{settle_sec: 0}` · merge_sec 120 · enabled
  · `default_then {status: "changed", severity: "{severity_by_dir}", cause: "{param} มีการเปลี่ยนแปลง ({dir})", case: "none"}`
- param `RW1B_flow` · เหมือนกัน แต่ pv `RW1B_flow_pv`, equipment `RW1_LINE_B`
- param เดิมทั้ง 7 ตัวยังปิดไว้
