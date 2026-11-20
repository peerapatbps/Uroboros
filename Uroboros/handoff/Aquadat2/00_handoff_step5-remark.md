# Aquadat2 — Step 5: Remark migration (Grab Remark → aquadat2 REST)

**Date:** 2026-11-20
**Branch:** Ruby
**Status:** ✅ Code done + verified by live test-run · ⛔ NOT committed · ⏸️ Part 2 (data) still blocked on Feb's API doc

---

## Context — the 3 parts of `Aquadat.refresh`

The `Aquadat.refresh` task ([Program.cs](../../Program.cs), class `AquadatQueryTask`) has three pieces being migrated off the old aquadat (GraphQL/JSON-Enroll) onto **aquadat2 (HTTP/REST)**:

1. **Get token** — ✅ already built. `Aquadat2Session` ([Aquadat2Collector.cs:36](../../Aquadat2Collector.cs)) logs in once (ADFS SAML), carries the Bearer JWT, and refreshes on 401 via `PostJsonAsync`. Reused as-is by the remark work.
2. **API call data** (raw readings → narrow_v2/FWS_v2) — ⏸️ **PAUSED, waiting for Feb to release the API doc.** Still runs on the OLD `aqFast` (`AquadatFastQuery.ProcessMultiAsync`) in the refresh task. Do not touch until the doc arrives.
3. **Grab Remark** — ✅ **this step.** Migrated to aquadat2 REST.

---

## What was done in Step 5 (part 3 — Remark)

Migrated the CDS remark fetch from old GraphQL `get_transaction_remark` to aquadat2 REST, **reusing the existing parse + DB-write logic unchanged**.

### Endpoint (decoded this session)
`POST /apibackend/api/REM/PREM0101TransRemarkList`

Request body (see `Aquadat2RemarkCollector.BuildListBody`):
```json
{"gridCriteria":{"pageSize":100,"page":1,"sortBy":"","sortDir":"","totalItems":0,"totalPage":0},
 "transRemarkId":0,"userId":"","plantId":2,"stationId":0,
 "transRemarkDate":"2026-11-13T14:07:08","transRemarkDateEnd":"2026-11-20T14:07:08",
 "remarkType":"","keyword":""}
```
- `stationId:0` = all stations in the plant (we filter client-side).
- Response: `{ items:[...], gridCriteria:{...,totalPage}, success, messageCode }`. Rows in **`items`**; page via `gridCriteria.totalPage`.

### Field mapping (GraphQL old → aquadat2 REST)
| old (GraphQL) | aquadat2 (REST) | note |
|---|---|---|
| `trans_remark_id` | `transRemarkId` | |
| `plant_id` | `plantId` | |
| `station_id` | `stationId` | |
| `station_name_th` | `stationNameTh` | |
| `description` | `description` | **same name; same `\|` line delimiter** → `NormalizeDescription`/`ParseRemarkDescription` work unchanged |

Extra fields available but unused: `transType` (`cds`/`tps`/`rws`), `transRemarkDate` (US fmt `MM/dd/yyyy HH:mm:ss`), `remarkTypeDesc`, `fileDataList` (image attachments).

### Files changed
- **NEW** [Aquadat2RemarkCollector.cs](../../Aquadat2RemarkCollector.cs)
  - `BuildListBody(...)` — list-request body builder (ISO datetime window, InvariantCulture so it emits ค.ศ. not พ.ศ.).
  - `FetchRowsAsync(...)` — POST + gridCriteria paging → `List<RemarkRow>`.
  - `FetchCdsRemarksAsync(...)` — drop-in replacement for `AquadatRemarkHelper.FetchLatestRemarksForCdsAsync`: filters **stationId ∈ {15, 62}** (per user decision — match old behaviour exactly, not `transType=="cds"`), merges a station's day of remarks, calls `ParseRemarkDescription` + `FillMissingUnload`, returns `MultiStationRemarkSummary`.
  - Probes: `--probe-aq2-remark` (raw dump) and `--probe-aq2-remark-cds [yyyyMMdd]` (full fetch+parse, read-only, DB untouched).
- **EDIT** [Program.cs](../../Program.cs) — refresh task step 3 now opens an `Aquadat2Session`, calls `Aquadat2RemarkCollector.FetchCdsRemarksAsync`, then the **existing** `remark.ReplaceAllAsync(...)` writes the DB. On login failure it logs + skips (doesn't fail the whole task). Also added `--probe-aq2-remark` / `--probe-aq2-remark-cds` arg dispatch.
- Parse/DB logic in [AquadatRemarkHelper.cs](../../AquadatRemarkHelper.cs) — **unchanged.** Old GraphQL methods (`RefreshCdsRemarksAsync`, `FetchLatestRemarksForCdsAsync`, `FetchLatestRemarkAsync`, `BuildGraphqlPayload`) left in place as fallback / not yet deleted.

### Verification done
- `dotnet build` ✅ 0 errors.
- Remark parse tests ✅ 19/19 (`dotnet test --filter FullyQualifiedName~Remark`).
- **Live test-run** `--probe-aq2-remark-cds 20261119` ✅: login OK → 15 rows (plant 2) → filtered to stations 15 (8 remarks merged) + 62 (1) → normalize/split/parse all correct.
  - Parsed Rec/Ret/Unl/Tiu came back **empty** — CORRECT: 11/19 remarks were dose/flow notes, not cylinder lifts (ยกขึ้น/ลง/รับ/คืน + cylinder IDs). Old system would also write 0 rows. No cylinder events found at plant 2 over the last 60 days, so a populated run couldn't be demonstrated live — cylinder-ID extraction is proven by the unit tests instead.

---

## TO-DO (next session)

### Part 3 (Remark) — finish & decide
- [ ] **Line-ordering hardening (recommended, ~2 lines):** API returns rows newest→oldest. In `FetchCdsRemarksAsync`, sort each station's rows by `transRemarkDate` **ascending** before merging, so merged text is chronological. Matters only for `ClassifyBareLiftLine` (next-line heuristic) when a bare "ยกคลอรีน" note is split across separate remark entries; within one entry order is already preserved. User was asked and this was left pending their yes.
  - Note: `transRemarkDate` is `MM/dd/yyyy HH:mm:ss` → parse with `DateTime.ParseExact(..., "MM/dd/yyyy HH:mm:ss", InvariantCulture)` before sorting.
- [ ] **Confirm on a day with cylinder events** that Rec/Ret/Unl/Tiu populate end-to-end (couldn't find one at plant 2 in 60 days — check whether cylinder tracking still happens here at all, or at which station).
- [ ] **Optional: test real DB write.** Probe is read-only by design. Either run the full refresh task once, or add a `--write` flag to `--probe-aq2-remark-cds` that calls `ReplaceAllAsync`.
- [ ] **Decide: delete the old GraphQL remark methods** in `AquadatRemarkHelper.cs` once the aquadat2 path is trusted in prod (currently kept as fallback).
- [ ] **Commit** (nothing committed yet). Suggested message area: `feat(aq2): Step 5 — remark migration to aquadat2 REST (PREM0101TransRemarkList)`.

### Part 2 (Data) — BLOCKED
- [ ] ⛔ **Waiting on Feb's API doc** before migrating the raw-data ingest off `aqFast`. Until then the refresh task keeps using the old `aqFast.ProcessMultiAsync` for readings. Related read-side scaffolding already exists: `Aquadat2ReadCollector` + probes `--probe-aq2-resolve` / `--probe-aq2-collect` / `--probe-aq2-ingest` (see [00_handoff_step4.md](00_handoff_step4.md)).

---

## Suggested skills for the next agent
- **`code-review`** — run on the branch diff before committing (correctness of paging loop, date parsing, station filter).
- **`run`** — to launch the engine and exercise `Aquadat.refresh` end-to-end (real DB write) rather than just the probe.
- **`handoff:handoff`** — update/append this doc when Part 2 unblocks.

## Key references
- Prior handoffs: [00_handoff_step1.md](00_handoff_step1.md), [00_handoff_step2-3.md](00_handoff_step2-3.md), [00_handoff_step4.md](00_handoff_step4.md)
- Endpoints/login: [01_login_flow.md](01_login_flow.md), [02_data_endpoints.md](02_data_endpoints.md), [03_trans_update.md](03_trans_update.md)
