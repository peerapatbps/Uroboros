# Aquadat2 — data endpoints map (Step 2)

Probed 2026-11-20 against PROD with account `water.mwa\00102616`, bearer token from the Step 1
login flow. All calls below were run read-only via `--probe-aq2-data` ([`Aquadat2DataProbe.cs`](../../Aquadat2DataProbe.cs))
and **VERIFIED** (status + shapes captured live). This is the aquadat2 replacement for the old
`AquadatFast` `Data` read (plant/station/param meta + hourly values → `data.db`).

## TL;DR — what replaces the old `Data` call
The old aquadat had **one** JSON call: `GET /api/aquaDATService/Data?plant_id&stationtype_code&begin_dt&end_dt`
→ rows `{configparam_id, trans_dtm, trans_time, trans_value, plant_id}`.

aquadat2 splits this into **master/meta** (CSV) + **raw timeseries** (JSON), both under the
`/apidata` service, all `POST`, all with `Authorization: Bearer <data.token>`:

| Purpose | Method + URL | Body | Response |
|---|---|---|---|
| Raw timeseries (the real `Data` equivalent) | `POST /apidata/api/AqdDataDim/PDim01RawDataList` | see below | JSON `{items[], gridCriteria, success, message, messageCode}` |
| Tag list for a plant | `POST /apidata/api/AqdDataDim/PGenRawdataTagList` | `{plantId:<num>, tagId:""}` | JSON `{data[], success, message, messageCode}` |
| Master tables (aqtable.db) | `POST /apidata/api/Master/PExport*` | `{}` | **CSV** (text, header + rows) |

## Service routing (from SPA `window._env_`)
- Base origin: `https://aquadat2.mwa.co.th` (axios has **no** baseURL → routes resolve against the origin).
- `VITE_API_AQDDATA = "/apidata"` → **the data + master service** (ASP.NET Core; validation errors are RFC9110 `{type,title,status,errors,traceId}`).
- `VITE_API_AQUADAT_DATA = "/aquadatdata"` → a **report/iframe renderer** (used as `pathUrl`, not a JSON data API) — not needed for the collector.
- `VITE_API_AQDGEN = "/apibackend"` → AQDGEN (transactions `/api/Trans/*`, dashboards, chem, admin) — out of scope for the raw-data read.
- Request interceptor adds `Authorization: Bearer <token>`; the http wrapper returns `response.data`.

---

## 1) Raw timeseries — `POST /apidata/api/AqdDataDim/PDim01RawDataList`
Request body (JSON; **`plantId`/`stationId` MUST be numbers** — strings 400 with `$.plantId` conversion error):
```json
{
  "gridCriteria": { "page": 1, "pageSize": 50 },
  "keyword": "",
  "plantId": 1,
  "stationId": 6,
  "datetimeStart": "2026-11-19 11:29",
  "datetimeEnd":   "2026-11-20 11:29"
}
```
- `datetimeStart/End` format `yyyy-MM-dd HH:mm` (Gregorian! the host runs the Thai Buddhist calendar — if the year goes out as 2569 the server returns 0 rows silently. The probe calls `CalendarGuard.Ensure` + `InvariantCulture`).
- `gridCriteria` is paging: `{page, pageSize}`; response echoes it back with `{totalRecord, totalPage, sortby, sortdir}`. Page through until `page >= totalPage`.
- `keyword` filters by tag text; `""` = all.

Response (VERIFIED, 50 items for plant 1 / station 6 over 24h):
```jsonc
{
  "items": [
    {
      "rawdataId": 475741816,
      "rawdataDtm": "2026-11-20T11:29:00",   // ISO, date+time combined (old split trans_dtm/trans_time)
      "plantId": 1,
      "tabIndex": null,
      "tagId": "/Bangkhen/Redundant/DP1D...",// PATH string, NOT the old numeric configparam_id — see open question
      "value": "75.26041412353516",          // STRING decimal
      "units": null,
      "quality": "192",                       // quality code (192 seen; cf. alarm-engine quality handling)
      "link": null,
      "datatype": "DOUBLE",
      "description": "...",
      "rawdataDetail": "...",
      "isDeleted": 0,
      "createdUser": "...", "createdDtm": "...", "updatedUser": "...", "updatedDtm": "..."
    }
    // ...
  ],
  "gridCriteria": { "pageSize": 50, "page": 1, "totalRecord": 0, "totalPage": 0, "sortby": "", "sortdir": "" },
  "success": true, "message": "successfully", "messageCode": 0
}
```
Field mapping to the old row: `rawdataDtm` → `trans_dtm`+`trans_time`; `value` → `trans_value`;
`plantId` → `plant_id`; `tagId` → (replaces) `configparam_id`; `units`/`quality`/`datatype` are new.

## 2) Tag list — `POST /apidata/api/AqdDataDim/PGenRawdataTagList`
Body `{"plantId":1,"tagId":""}` (plantId numeric; `tagId:""` = all). VERIFIED: 1442 tags for plant 1.
```jsonc
{ "data": [ { "id": 1, "plantId": 1, "tagId": "/Bangkhen/Redundant/CH_A..." }, ... ],
  "success": true, "message": "successfully", "messageCode": 0 }
```
This is the catalogue of every tag path a plant records. It does **not** carry ConfigParamId/EquipmentId.

## 3) Master / meta (CSV) — `POST /apidata/api/Master/PExport*` (body `{}`)
All VERIFIED. Returns `text/csv` (double-quoted fields, header row first). These rebuild `aqtable.db`.
Join key = **ConfigParamId** (= old `configparam_id`).

| Endpoint | Header (columns) | rows (PROD) |
|---|---|---|
| `PExportConfigParam` | `ConfigParamId, EquipmentId, ParamOrd, ParamId, TimeTypeId, RecordStatus` | 9153 |
| `PExportEquipment` | `EquipmentId, EquipmentCode, EquipmentNameTh, EquipmentNameEn, EquipmentTypeId, EquipmentAssetCode, EquipmentPmCode, PlantId, StationId, EquipmentOrd, EquipmentGroupId` | — |
| `PExportParam` | `ParamId, ParamCode, ParamNameTh, ParamNameEn, ParamType, ParamDigit, ParamCombo, MeasureId, RecordStatus, Remark` | 662 |
| `PExportMeasure` | `MeasureId, MeasureTh, MeasureEn, MeasureThAbbr, MeasureEnAbbr, MeasureOrd` | 68 |
| `PExportWtmPlant` | `PlantId, PlantCode, PlantNameTh, PlantNameEn, PlantAddress, PlantOrd` | 12 |
| `PExportWtmStation` | `StationId, PlantId, StationTypeId, StationCode, StationNameTh, StationNameEn, StationOrd, StationDesc` | 123 |
| `PExportStationType` | `StationTypeId, StationTypeCode, StationTypeNameTh, StationTypeNameEn, StationTypeOrd` | 9 |
| `PExportEquipmentType` | `EquipmentTypeId, EquipmentTypeCode, EquipmentTypeNameTh, EquipmentTypeNameEn, RecordStatus` | — |
| `PExportTimeType` | `TimeTypeId, TimeTypeNameTh, TimeTypeNameEn, Frequency, IntervalMinute, Begin, End, Desc, Flag, FlagDesc` | — |
| (also exist) | `PExportEquipmentGroup` | — |

### Rebuilding `aqtable.db` (old columns ← new joins, key = ConfigParamId)
```
ConfigParam (ConfigParamId, EquipmentId, ParamId, TimeTypeId)
  → Equipment (EquipmentId → EquipmentNameEn=equipment_name, PlantId, StationId, EquipmentTypeId)
      → Station (StationId → StationNameTh=station_name, StationCode=station_code, StationTypeId)
          → StationType (StationTypeId → StationTypeCode = old stationtype_code: RWS/TPS/CDS/…)
      → Plant (PlantId → PlantNameEn = plant_en)
  → Param (ParamId → ParamNameTh/En = Param_name, MeasureId)
      → Measure (MeasureId → MeasureTh = measure_th)
```
PlantCode→PlantId sanity check (matches old `GetPlantCode`): BK=1, MS=2 (first CSV rows confirm "1","BK" / "2","MS").

---

## ~~OPEN QUESTION~~ — RESOLVED in Step 4 (see [00_handoff_step4.md](00_handoff_step4.md) §1)
> **Resolution (verified live 2026-11-20):** path-decoding does NOT work (exact matches = 0 against every
> master column). The mapping is `tagId path → PGenRawdataTagList.id → ConfigParamId` — the tag catalogue's
> `id` field **is** the ConfigParamId (97.9% of plant-1 tags; 99.0% of sampled raw rows resolve).
> Option (3)/(4) below were not needed. The original analysis is kept for the record:

## OPEN QUESTION (original — now resolved): tagId path ↔ ConfigParamId
Raw rows are keyed by **`tagId` (a path like `/Bangkhen/Redundant/DP1D...`)**, but every master table
(and the old `data.db`) is keyed by **numeric ConfigParamId**. No probed endpoint exposes a
`tagId → ConfigParamId` (or `→ EquipmentId/ParamId`) mapping. Options to resolve before building the collector:
1. **Decode the tag path** — segments appear to be `/<PlantNameEn>/<group>/<equipment+param code>`. Match the
   last segment against `EquipmentCode`/`ParamCode` from the masters. Needs confirmation across plants.
2. **Look for an unexported column** — `PExportEquipment` has `EquipmentCode`/`EquipmentAssetCode`/`EquipmentPmCode`;
   one of these may equal a tag-path segment. Pull the full CSVs and diff against real `tagId`s.
3. **Re-key Uroboros on `tagId`** — stop using numeric ConfigParamId downstream; store `tagId` as the series
   key in `data.db`. Biggest change, but avoids the mapping entirely and is the most future-proof.
4. **Ask MWA** for the tag↔configparam reference (there may be an AQDGEN endpoint not surfaced in the SPA).

Recommendation: start with (1)+(2) — fetch full `PExportEquipment` + a day of `PDim01RawDataList` and
build the mapping offline to confirm the path grammar, falling back to (3) if the grammar isn't 1:1.

## How to reproduce
```powershell
# media\aquadat2.ini [LOGIN] USERNAME/PASSWORD set (Step 1)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-data
```
Read-only; logs status + envelope keys + first-row field names/samples for each endpoint. Login happens
once (AD-lockout guarded, `AQ2_MAX_TRIES`). `AQ2_BASE` overrides the host.

## Next (Step 3/4)
- [ ] Resolve the tagId↔ConfigParamId question above (fetch full Equipment CSV + sample raw rows, diff).
- [ ] Decide `data.db` series key (ConfigParamId vs tagId).
- [ ] Build the real collector: cache the master CSVs → rebuild `aqtable.db`; page `PDim01RawDataList`
      per plant+station over the logical day; map rows into `narrow_v2`/`FWS_v2` like `AquadatFast` does.
- [ ] Wire refresh-token handling (`POST /api/Authen/verify-refresh-token`) for long runs.
- [ ] Confirm `quality` codes (192 = good?) so bad-quality samples aren't fed to the alarm engine.
