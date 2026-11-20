# Aquadat2 migration — Step 4 handoff (the real collector)

Date: 2026-11-20 · Branch: `Ruby` · Repo: Uroboros · Verified live against PROD (`water.mwa\00102616`)
Builds on Steps 1–3 ([00_handoff_step2-3.md](00_handoff_step2-3.md), [02_data_endpoints.md](02_data_endpoints.md),
[03_trans_update.md](03_trans_update.md)). New code: [`Aquadat2Collector.cs`](../../Aquadat2Collector.cs).

---

## 0. TL;DR — what Step 4 delivered
The production aquadat2 collector (HTTP/REST), replacing the old aquadat JSON-Enroll + GraphQL path.
All three pieces are **built, compile-clean, and verified live** except the gated PROD write:

| Piece | Status | Evidence |
|---|---|---|
| `Aquadat2Session` (login once + refresh token) | ✅ built | reused by every probe below |
| `Aquadat2WriteCollector.WritePendingAsync` (GraphQL→REST) | ✅ built, **gated** | same payload shape PROD-verified in Step 3 |
| Read: master cache → `aqtable.db` | ✅ verified live | 9153 rows rebuilt (all 10 CSVs) |
| Read: `tagId → ConfigParamId` resolver | ✅ **OPEN QUESTION SOLVED** | 99.0% match (3958/4000) |
| Read: raw ingest → `narrow_v2`/`FWS_v2` | ✅ verified live | 27432 rows ingested (local data.db) |
| Refresh-token on expiry | ✅ built | `/api/Authen/verify-refresh-token` in session |

---

## 1. The OPEN QUESTION is resolved: tagId path ↔ ConfigParamId
Step 2 left this blocking the read collector. **Path-decoding does NOT work** — measured live:
decoding the raw tag last-segment against master columns gave **exact matches = 0**
(EquipmentCode / EquipmentPmCode / EquipmentAssetCode / ParamCode all 0/795 distinct segments).

**The mapping is supplied by the per-plant tag catalogue** `PGenRawdataTagList`:
its `id` field **is** the `ConfigParamId`.
- 1412/1442 (97.9%) of plant-1 tag-list `id`s are valid `ConfigParamId`s.
- Applying `tagId path → PGenRawdataTagList.id → ConfigParamId` to a live 2 h slice of station 6
  resolved **3958/4000 (99.0%)** of raw rows.

So the resolver (`Aquadat2ReadCollector.TagResolver.BuildFromTagListAsync`) is built per plant from that
endpoint, filtered to ids that exist in `PExportConfigParam`. The ~1–1.5% residue (tags absent from the
catalogue, e.g. `/Bangkhen/Redundant/RP2IN2CS_AI_PV`) is counted and logged, not fed downstream.
No change to the write side was needed — writes already key on numeric `configparam_id`.

## 2. Read pipeline (per plant, per station, per window)
1. `RebuildAqtableDbAsync` — POST the 10 `PExport*` masters, rebuild `config_/aqtable.db`
   (`aqtable`, PK `configparam_id`) via the Step-2 join (ConfigParam→Equipment→Plant/Station→StationType,
   Param→Measure). 9153 rows; `plant_en`, `station_code`, `stationtype_code`, `Param_name`,
   `equipment_name`, `measure_th` all populated.
2. `TagResolver.BuildFromTagListAsync(session, plantId, validCfg)` — the tagId→config map (§1).
3. `IngestStationAsync` — page `PDim01RawDataList` (Gregorian dates, `CalendarGuard` honoured), resolve
   each row's `tagId`, **drop bad-quality** (keep `quality == "192"`; see §5), route by
   `stationtype_code` (`FWS` → `AQ_readings_FWS_v2`, else `AQ_readings_narrow_v2`), upsert `synced=1`
   (server-sourced). Numeric `value` → `value`; non-numeric → `value_text`. ts `T`→space.
   - Note `AQ_readings_FWS_v2` has **no `synced` column** (narrow_v2 does) — the upsert accounts for this.
   - A single station's raw rows can resolve to configs of several station types (station 6 →
     both QWS and FWS), so routing is per-config, not per-station.

## 3. Write pipeline (gated)
`Aquadat2WriteCollector.WritePendingAsync(session, rows, ct)` builds
`{transUpdateItems:[{date(ISO), time(HH:mm), value(string), configparam_id(number), trans_type, flag_value:"0"}], apiPlantId:0}`,
POSTs `/apibackend/api/Trans/PTransJsonUpdate`, throws unless `success==true` (and `data.statusCode=="C"`).
Per-item fields are identical to the old GraphQL write, so `PendingRow` ports unchanged.

**Gating:** the engine sync loop (`Program.SyncPendingAsync`) still uses the **old aquadat GraphQL path by
default**. Set env **`AQ2_WRITE=1`** to switch to `SyncPendingAquadat2Async` (ADFS SAML + REST). This is the
single cutover switch — flip it only after a signed-off test write. `WritePendingAsync` has NOT been fired
at PROD from Step 4 (Step 3 already proved the identical payload writes; re-test with a known-revertible
value before flipping the flag in production).

## 4. Refresh-token handling (long runs)
`Aquadat2Session.PostJsonAsync` retries once after refreshing when it sees HTTP 401 **or** an envelope
`messageCode` of 401/402/407. `TryRefreshAsync` POSTs `/api/Authen/verify-refresh-token {token:<refresh>}`
and swaps in the new access (+ refresh) token. The refresh token now comes from
`Aquadat2LoginProbe.LoginWithRefreshAsync` (new; `LoginAsync` delegates to it). Not yet exercised live
(the 12 h access token did not expire during testing).

## 5. Still to confirm / caveats
- **Quality codes:** only `192` is treated as good (≈2446/30k dropped in the sample). Confirm with MWA that
  192 = Good and whether any other code (e.g. uncertain) should pass before the alarm engine consumes these.
- **Unresolved tags (~1–1.5%):** decide whether to chase the tags missing from `PGenRawdataTagList` (ask MWA)
  or accept the loss.
- **PROD write** not fired in Step 4 (gated) — do one revertible test write, then set `AQ2_WRITE=1`.
- **Station 6 is large:** a 2 h window is tens of pages. The real collector should page per logical day with
  a sane `pageSize` (default 500) and the built-in `maxPages` guard.
- **Credentials:** real AD password lives in `media/aquadat2.ini` [LOGIN]. `.gitignore` now excludes
  `media/aquadat2.ini` and `*.ini` (nothing was ever committed). Keep `AQ2_MAX_TRIES=1` (AD lockout).

## 6. How to reproduce (all HTTP, login once)
```powershell
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-collect            # rebuild aqtable.db (read-only)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-resolve            # verify tagId→config mapping (read-only)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-ingest 1 6         # ingest a window → LOCAL data.db (no PROD write)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-trans --send       # Step-3 single live write (MUTATES PROD)
# production cutover: set AQ2_WRITE=1 so the engine sync loop writes via REST
```

## 7. Next
- [ ] Confirm quality-code semantics with MWA; widen/narrow `IsGoodQuality` if needed.
- [ ] Driver that loops all plants × stations per logical day (wrap `IngestStationAsync`) for the live collector.
- [ ] One revertible PROD test write via `WritePendingAsync`, then flip `AQ2_WRITE=1`.
- [ ] `code-review medium` before merging `Ruby` → `master`.
