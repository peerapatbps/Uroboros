// aquadat2 — drop-in for the old  POST :12007/api/aquaDATService/Data  (run in the Chrome console).
// Open https://aquadat2.mwa.co.th, log in, F12 → Console, paste all of this, Enter.
// Read-only (List/Get endpoints only). Same inputs + same output columns as the old API:
//   index, trans_type, configparam_id, plant_id, trans_dtm, trans_time, trans_value
(async () => {
  // ===== inputs (same meaning as the old Data payload) =====
  const plant            = "MS";          // BK MS SS1 SS2 SS3 SS4 TB WQ SS
  const stationtype_code = "RWS";         // RWS CDS CWS FWS TPS DPS QWS CTS
  const begin_dt         = "2026-11-23";  // yyyy-MM-dd (ค.ศ.)
  const end_dt           = "2026-11-23";
  const format           = "CSV";         // JSON | CSV  (file download; table is always shown)
  const EXTRA            = false;         // true = add station_id, pattern_id, flag, created_user, created_dtm

  const PLANT_ID = { BK: 1, MS: 2, SS1: 3, SS2: 4, SS3: 5, SS4: 6, TB: 7, WQ: 8, SS: 12 };
  const plant_id = PLANT_ID[plant.toUpperCase()];
  if (!plant_id) { console.error("plant ไม่ถูกต้อง:", plant); return; }
  const TYPE = stationtype_code.toUpperCase();
  const API = "/apibackend";

  const ud = (() => { try { return JSON.parse(sessionStorage.getItem("userData") || "null"); } catch { return null; } })();
  const token = sessionStorage.getItem("authToken") || ud?.token;
  if (!token) { console.error("ไม่พบ token — login หน้าเว็บก่อน"); return; }

  const post = async (route, body) => {
    const r = await fetch(API + route, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: "Bearer " + token },
      body: JSON.stringify(body),
    });
    if (!r.ok) throw new Error(`${route} → HTTP ${r.status}`);
    const j = await r.json();
    if (!j.success) throw new Error(`${route} → ${j.message} (${j.messageCode})`);
    return j.data;
  };

  const days = [];
  for (let d = new Date(begin_dt + "T00:00:00"); d <= new Date(end_dt + "T00:00:00"); d.setDate(d.getDate() + 1))
    days.push(`${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`);

  // 1) stations of the plant → 2) patterns of this stationtype (pattern.transType = RWS/CDS/…)
  const stations = await post("/api/Mis/PMisStationList", { plantIds: [plant_id] });
  const patterns = [];
  for (const s of stations) {
    const ps = await post("/api/Trans/PTransRemPatternList", { stationId: s.stationId, patternId: 0 });
    for (const p of ps || [])
      if ((p.transType || "").toUpperCase() === TYPE && !p.isFormula && p.recordStatus !== "D")
        patterns.push({ ...p, stationNameTh: s.stationNameTh });
  }
  console.log(`${plant}(${plant_id}) ${TYPE}: ${patterns.length} pattern(s), ${days.length} day(s) →`,
    [...new Set(patterns.map(p => `${p.stationId} ${p.stationNameTh}`))]);

  // 3) values per pattern per day → old row shape (dedupe: a configparam can sit in several patterns)
  const seen = new Map();
  for (const day of days)
    for (const p of patterns) {
      const d = await post("/api/Trans/PTransGetNestedheadersPattern", {
        patternId: String(p.patternId), transDate: day, dayshiftId: "0", shapeId: "", includeDatasPattern: true,
      });
      const vd = d?.[0]?.datasPattern?.[0]?.varData;
      if (!vd) continue;
      const grid = typeof vd === "string" ? JSON.parse("[" + vd + "]") : vd;
      for (const row of grid)
        for (const c of row) {
          if (c._id == null) continue;                              // time column
          if (c.value === "" || c.value == null) continue;          // old API returns only filled cells
          if (!EXTRA && c.className === "yesterday") continue;      // 00:00 = previous day's 24:00 carried over (grid runs 00:00…24:00; old API starts at 02:00)
          const key = `${day}|${c._id}|${c._time}`;
          if (seen.has(key)) continue;
          const r = { trans_type: TYPE, configparam_id: Number(c._id), plant_id, trans_dtm: day, trans_time: c._time, trans_value: c.value };
          if (EXTRA) Object.assign(r, { station_id: p.stationId, pattern_id: p.patternId, flag: c.className || "",
                                        created_user: c.created_user || "", created_dtm: c.created_dtm || "" });
          seen.set(key, r);
        }
    }

  const rows = [...seen.values()]
    .sort((a, b) => a.configparam_id - b.configparam_id || a.trans_dtm.localeCompare(b.trans_dtm) || a.trans_time.localeCompare(b.trans_time))
    .map((r, i) => ({ index: i, ...r }));
  console.log(`${rows.length} rows, ${new Set(rows.map(r => r.configparam_id)).size} configparams`);
  console.table(rows.slice(0, 300));
  window.aq2Data = rows;                                            // full result: aq2Data

  const name = `aq2_${TYPE}_${plant}_${begin_dt}_${end_dt}`;
  let blob;
  if (format.toUpperCase() === "JSON") {
    blob = new Blob([JSON.stringify(rows, null, 2)], { type: "application/json" });
  } else {
    const cols = Object.keys(rows[0] || { index: 0 });
    const csv = [cols.join(","), ...rows.map(r => cols.map(k => `"${String(r[k] ?? "").replace(/"/g, '""')}"`).join(","))].join("\r\n");
    blob = new Blob(["﻿" + csv], { type: "text/csv" });
  }
  const a = Object.assign(document.createElement("a"), { href: URL.createObjectURL(blob), download: `${name}.${format.toLowerCase()}` });
  a.click();
  console.log("downloaded", a.download, "— full rows in window.aq2Data");
})().catch(e => console.error("aq2 Data:", e));
