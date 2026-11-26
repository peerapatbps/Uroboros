// aquadat2 READ — paste into Chrome DevTools Console while logged in at https://aquadat2.mwa.co.th
// Same logic as Aquadat2TransReader.FetchPlantAsync (C#): stations → patterns (by transType, non-formula) → grid per pattern×day.
// Read-only: only calls list/get endpoints, never writes.
(async () => {
  const PLANT_ID = 2;              // BK 1, MS 2, SS1 3, SS2 4, SS3 5, SS4 6, TB 7, WQ 8, SS 12
  const TYPES    = ["TPS"];        // stationtype_code(s), e.g. ["RWS"] or ["RWS","TPS"]
  const DAY      = "2026-11-23";   // ค.ศ. yyyy-MM-dd  (23/11/69 = 2026-11-23)
  const INCLUDE_FORMULA = false;   // true = also read formula patterns
  const TOKEN    = "";             // leave empty = auto-find JWT in session/localStorage

  const BASE = "https://aquadat2.mwa.co.th/apibackend";

  // ---- find Bearer JWT (window + same-origin iframes, session + local storage) ----
  const findToken = () => {
    const rx = /eyJ[\w-]+\.[\w-]+\.[\w-]+/;
    const wins = [window];
    for (let i = 0; i < window.frames.length; i++) wins.push(window.frames[i]);
    for (const w of wins) {
      for (const sn of ["sessionStorage", "localStorage"]) {
        let st; try { st = w[sn]; } catch { continue; }
        for (let i = 0; i < st.length; i++) {
          const m = (st.getItem(st.key(i)) || "").match(rx);
          if (m) { console.log(`[aq2] token from ${sn}["${st.key(i)}"]`); return m[0]; }
        }
      }
    }
    return null;
  };
  const token = TOKEN || findToken();
  if (!token) { console.error("[aq2] no JWT found — set TOKEN manually (DevTools → Network → any /apibackend call → Authorization header)"); return; }

  const post = async (route, body) => {
    const r = await fetch(BASE + route, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Authorization": "Bearer " + token },
      body: JSON.stringify(body),
    });
    const j = await r.json().catch(() => null);
    if (!r.ok || !j || j.success !== true) throw new Error(`${route} HTTP ${r.status} success=${j?.success} msg=${j?.message}`);
    return j.data;
  };
  const sleep = ms => new Promise(res => setTimeout(res, ms));
  const want = new Set(TYPES.map(t => t.trim().toUpperCase()));
  const prevDay = (() => { const d = new Date(DAY + "T00:00:00Z"); d.setUTCDate(d.getUTCDate() - 1); return d.toISOString().slice(0, 10); })();
  const normTime = t => { const m = String(t || "").trim().match(/^(\d{1,2}):(\d{2})/); return m ? m[1].padStart(2, "0") + ":" + m[2] : ""; };

  // 2.1 stations
  const stations = [...new Set((await post("/api/Mis/PMisStationList", { plantIds: [PLANT_ID] }) || []).map(s => s.stationId).filter(x => x > 0))];

  // 2.2 patterns (empty transType inherits station's dominant type)
  const patterns = new Map();
  for (const st of stations) {
    const ps = (await post("/api/Trans/PTransRemPatternList", { stationId: st, patternId: 0 }) || [])
      .filter(p => p.patternId > 0)
      .map(p => ({ id: p.patternId, name: p.patternName, type: String(p.transType || "").trim().toUpperCase(), station: st, formula: p.isFormula === true }));
    const cnt = {}; ps.filter(p => p.type).forEach(p => cnt[p.type] = (cnt[p.type] || 0) + 1);
    const dom = Object.keys(cnt).sort((a, b) => cnt[b] - cnt[a] || a.localeCompare(b))[0] || "";
    for (const p of ps) {
      if (!p.type) p.type = dom;
      if ((INCLUDE_FORMULA || !p.formula) && want.has(p.type) && !patterns.has(p.id)) patterns.set(p.id, p);
    }
    await sleep(150);
  }
  console.log(`[aq2] plant ${PLANT_ID} stations=${stations.length} patterns(${[...want]})=${patterns.size}`);
  console.table([...patterns.values()]);

  // 2.3 grid per pattern × day → old-shape rows
  const rows = [], seen = new Set();
  for (const p of patterns.values()) {
    const data = await post("/api/Trans/PTransGetNestedheadersPattern",
      { patternId: String(p.id), transDate: DAY, dayshiftId: "0", shapeId: "", includeDatasPattern: true });
    for (const d0 of data || []) for (const dp of d0.datasPattern || []) {
      const vd = String(dp.varData || "").trim(); if (!vd) continue;
      let grid; try { grid = vd.startsWith("[[") ? JSON.parse(vd) : JSON.parse("[" + vd + "]"); } catch { grid = JSON.parse("[" + vd + "]"); }
      for (const row of grid) if (Array.isArray(row)) for (const c of row) {
        if (!c || c._id == null) continue;
        const cfg = String(c._id).trim(); if (!/^\d+$/.test(cfg)) continue;
        const val = String(c.value ?? "").trim(); if (!val) continue;
        let time = normTime(c._time); if (!time) continue;
        let dtm = DAY;
        if (String(c.className || "").toLowerCase() === "yesterday") { if (time !== "00:00") continue; dtm = prevDay; time = "24:00"; }
        const k = `${dtm}|${cfg}|${time}`; if (seen.has(k)) continue; seen.add(k);
        rows.push({ trans_type: p.type, configparam_id: cfg, plant_id: String(PLANT_ID), trans_dtm: dtm, trans_time: time, trans_value: val, pattern: p.id });
      }
    }
    await sleep(150);
  }

  rows.sort((a, b) => (+a.configparam_id - +b.configparam_id) || (a.trans_dtm + a.trans_time).localeCompare(b.trans_dtm + b.trans_time));
  window.aq2Rows = rows;
  window.aq2Csv = ["trans_type,configparam_id,plant_id,trans_dtm,trans_time,trans_value",
    ...rows.map(r => [r.trans_type, r.configparam_id, r.plant_id, r.trans_dtm, r.trans_time, `"${r.trans_value.replace(/"/g, '""')}"`].join(","))].join("\n");
  console.log(`[aq2] ${rows.length} rows → window.aq2Rows  |  copy CSV: copy(aq2Csv)`);
  console.table(rows.slice(0, 200));
})();
