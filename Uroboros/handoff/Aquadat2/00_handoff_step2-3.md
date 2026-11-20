# Aquadat2 migration — Step 2 & 3 consolidated handoff (report-ready)

Date: 2026-11-20 · Branch: `Ruby` · Repo: Uroboros · Account used: `water.mwa\00102616` (PROD)
Purpose: single reference for a status report covering the aquadat → aquadat2 **data read** (Step 2)
and **transaction write** (Step 3), including the JWT, the payloads, and every old→new change.

Companion docs (read for probe mechanics / full tables): Step 1 login =
[01_login_flow.md](01_login_flow.md); endpoint tables = [02_data_endpoints.md](02_data_endpoints.md);
write diff = [03_trans_update.md](03_trans_update.md). Code & commits referenced, not re-pasted.

---

## 1. Executive summary
- aquadat2 is a React SPA + ASP.NET Core backend behind **ADFS SAML** (Step 1, done). All API calls
  use `Authorization: Bearer <JWT>` over HTTPS; axios has no baseURL so routes resolve against
  `https://aquadat2.mwa.co.th`. Service prefixes come from `/env-config.js` (`window._env_`).
- **Step 2 (read) — DONE & verified live.** The old single `Data` read is replaced by endpoints under
  the `/apidata` service: a raw-timeseries read, a per-plant tag list, and 10 master/meta CSV tables
  that rebuild `aqtable.db`.
- **Step 3 (write) — DONE & verified live.** The old aquadat **GraphQL** write is replaced by a REST
  JSON `POST /apibackend/api/Trans/PTransJsonUpdate`. A real write succeeded on PROD (200, 1 record saved).
- Probes added (reproducible, login-once, AD-lockout guarded):
  `--probe-aq2-data` ([`Aquadat2DataProbe.cs`](../../Aquadat2DataProbe.cs)) and
  `--probe-aq2-trans [--send]` ([`Aquadat2TransProbe.cs`](../../Aquadat2TransProbe.cs)); reusable login
  in `Aquadat2LoginProbe.LoginAsync`. Commits: `2f9e0a1` (Step 2), `60d0f0d` (Step 3).

---

## 2. The JWT access token (aquadat2)
Obtained from the Step 1 flow (`loginbypass` → `data.token`), HS256, **12-hour** lifetime. Decoded
live via the trans probe. **Values below are redacted / structural only — never commit a real token,
its signature, or the RefreshToken claim.**

- Header: `{ "alg": "HS256", "typ": "JWT" }`
- Claims (payload):

| claim | meaning | example (redacted) |
|---|---|---|
| `nameid` | SAM account | `00102616` |
| `role` | role ids, CSV | `"13,18,4,6,19,7,14,11,9,20,10,5,17,15,12,3"` |
| `RefreshToken` | embedded refresh token | `«88-char base64 — REDACTED»` |
| `Organization` | org code | `00000354` |
| `HomeProgram` | landing program | `""` |
| `Position` | position name | `วิศวกร 5` |
| `ADFlag` | **always `"False"` here** even for AD login — do NOT use to detect AD; use `data.adFlag` from loginbypass | `"False"` |
| `nbf` / `iat` | not-before / issued-at (equal) | unix seconds |
| `exp` | expiry = `nbf + 43200` (**720 min / 12 h**) | unix seconds |
| signature | HS256 | `«hidden»` |

Transport header on every call: `Authorization: Bearer <JWT>`.
Refresh on 401 (messageCode 401/402/407): `POST /api/Authen/verify-refresh-token {token: refreshToken}` → `{token, refreshToken}`.

---

## 3. Step 2 — data READ endpoints (`/apidata`)
All `POST`, all Bearer. Full column tables in [02_data_endpoints.md](02_data_endpoints.md).

**3.1 Raw timeseries — `POST /apidata/api/AqdDataDim/PDim01RawDataList`** (the old `Data` equivalent)
Request (`plantId`/`stationId` MUST be numbers; dates `yyyy-MM-dd HH:mm`, **Gregorian** — host runs พ.ศ.):
```json
{ "gridCriteria": { "page": 1, "pageSize": 50 }, "keyword": "",
  "plantId": 1, "stationId": 6,
  "datetimeStart": "2026-11-19 11:29", "datetimeEnd": "2026-11-20 11:29" }
```
Response `{ items[], gridCriteria{totalRecord,totalPage,...}, success, message, messageCode }`; each row:
`rawdataId, rawdataDtm (ISO), plantId, tabIndex, tagId (PATH), value (string), units, quality, link, datatype, description, rawdataDetail, isDeleted, created*/updated*`.

**3.2 Tag catalogue — `POST /apidata/api/AqdDataDim/PGenRawdataTagList`**
Body `{ "plantId": 1, "tagId": "" }` → `{ data:[{id, plantId, tagId}], success,... }` (1442 tags for plant 1).

**3.3 Master / meta (CSV) — `POST /apidata/api/Master/PExport*`** (body `{}`) — rebuild `aqtable.db`, join key `ConfigParamId`:
`PExportConfigParam, PExportEquipment, PExportParam, PExportMeasure, PExportWtmPlant, PExportWtmStation, PExportStationType, PExportEquipmentType, PExportTimeType, PExportEquipmentGroup`.

**Open question (blocks the read collector):** raw rows key on `tagId` **path** (e.g. `/Bangkhen/Redundant/DP1D…`), but masters & `data.db` use numeric `ConfigParamId`; no endpoint maps the two. Options in [02_data_endpoints.md](02_data_endpoints.md) §"OPEN QUESTION".

---

## 4. Step 3 — transaction WRITE (`PTransJsonUpdate`)
`POST https://aquadat2.mwa.co.th/apibackend/api/Trans/PTransJsonUpdate` (service `/apibackend` = AQDGEN), Bearer JWT.

Request (sent verbatim from the user's capture):
```json
{ "transUpdateItems": [
    { "date": "2026-11-20T11:32:07", "time": "08:00", "value": "3",
      "configparam_id": 1, "trans_type": "rws", "flag_value": "0" } ],
  "apiPlantId": 0 }
```
Response (VERIFIED 200, PROD write succeeded — 1 record saved):
```json
{ "data": { "statusCode": "C", "statusMessage": "บันทึกสำเร็จ [1] รายการ", "returnId": "1" },
  "success": true, "message": "successfully", "messageCode": 0 }
```
Success check: `success == true` (and `data.statusCode == "C"`). `value` is a string, `configparam_id` a number, `apiPlantId` 0 = infer.

---

## 5. OLD → NEW changes (for the report)

### 5.1 Auth token
| | OLD (aquadat) | NEW (aquadat2) |
|---|---|---|
| Source | `POST /api/aquaDATService/Enroll {username,password}` → `results.token` | ADFS SAML → `POST /api/Authen/Saml/loginbypass` → `data.token` |
| Type | opaque string (not a JWT) | HS256 JWT w/ claims (§2) |
| Lifetime | server-side | 12 h (exp−nbf = 43200 s) |
| Carried header | `Bearer` (GraphQL write) / `?token=` query (read) | `Bearer` on **all** calls |

### 5.2 Data READ
| | OLD | NEW |
|---|---|---|
| Call | `GET /api/aquaDATService/Data?plant_id&stationtype_code&begin_dt&end_dt&format=json` | `POST /apidata/api/AqdDataDim/PDim01RawDataList` (+ tag list + 10 master CSVs) |
| Keying | `configparam_id` (number) | `tagId` (path) per row; masters keep `ConfigParamId` |
| Row fields | `configparam_id, trans_dtm, trans_time, trans_value, plant_id` | `rawdataId, rawdataDtm(ISO), tagId, value, units, quality, datatype, …` |
| Meta source | local `aqtable.db` (SQLite) | 10 `PExport*` CSV endpoints (rebuild `aqtable.db`) |
| Paging | none (date range) | `gridCriteria {page, pageSize}` |

### 5.3 Transaction WRITE
| | OLD | NEW |
|---|---|---|
| Endpoint | `POST https://aquadat.mwa.co.th/graphql` | `POST /apibackend/api/Trans/PTransJsonUpdate` |
| Transport | GraphQL mutation **string** (`{query:"mutation{update_transaction_datavalues(input_data:[…]){return_status return_message}}"}`) | REST **JSON** `{transUpdateItems:[…], apiPlantId}` |
| Array field | `input_data[]` | `transUpdateItems[]` (+ top-level `apiPlantId`) |
| `date` | `"yyyy-MM-dd"` | ISO `"yyyy-MM-ddTHH:mm:ss"` (slot still keyed by `time`) |
| per-item fields | date, time, value, configparam_id, trans_type, flag_value | **same set** |
| Response | `data.update_transaction_datavalues.{return_status(bool), return_message}` / `errors[]` | `data.{statusCode, statusMessage, returnId}` + `success, message, messageCode` |
| Fail when | `return_status == false` | `success == false` (or `statusCode != "C"`) |

**Net:** header scheme and per-item write fields are unchanged, so `WritePendingToAquadatAsync` ports with
minimal change; the real work is (a) swapping GraphQL→REST transport, (b) the new JWT/SAML login (done),
(c) rebuilding `aqtable.db` from CSV masters, and (d) resolving the read-side `tagId ↔ ConfigParamId` map.

---

## 6. State & next steps
- Verified/live: Step 1 login, Step 2 reads, Step 3 write (incl. a real PROD write of configparam_id=1,
  value=3, 08:00, rws — revert in-app if that test value is unwanted).
- Step 4 DONE (2026-11-20) — see [00_handoff_step4.md](00_handoff_step4.md). Summary:
- [x] Step 4a (read): `tagId↔ConfigParamId` resolved via `PGenRawdataTagList.id` (99.0%); read collector
      built (`Aquadat2Collector.cs`): master CSVs → `aqtable.db`, page `PDim01RawDataList`, ingest into
      `narrow_v2`/`FWS_v2` (verified live, 27432 rows).
- [x] Step 4b (write): `WritePendingToAquadatAsync` ported to REST `PTransJsonUpdate`, **gated** behind
      env `AQ2_WRITE=1` (default stays aquadat v1 GraphQL until MWA decommissions v1).
- [x] Refresh-token handling wired (`/api/Authen/verify-refresh-token` in `Aquadat2Session`).
- [x] Credential model: `media/aquadat2.ini` now git-ignored (`*.ini`), `AQ2_MAX_TRIES=1`.
- [ ] Still open: confirm `quality` codes (192 = good?) with MWA; one revertible PROD test write before `AQ2_WRITE=1`.

## 7. How to reproduce
```powershell
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2           # Step 1 login
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-data      # Step 2 reads (read-only)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-trans         # Step 3 dry preview (no POST)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-trans --send  # Step 3 live POST (MUTATES PROD)
```

## 8. Suggested skills for the next session
- **`run`** — launch/exercise the probes or the engine to confirm a change works in the real app.
- **`code-review`** (level `medium`) — before merging `Ruby` → `master`, review the new collector code.
- **`handoff:handoff`** — snapshot again at the end of Step 4.
