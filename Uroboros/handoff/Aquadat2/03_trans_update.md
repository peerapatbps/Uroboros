# Aquadat2 — transaction WRITE (PTransJsonUpdate) vs old GraphQL write

Probed 2026-11-20 against PROD with `water.mwa\00102616`. Verified live via
`--probe-aq2-trans --send` ([`Aquadat2TransProbe.cs`](../../Aquadat2TransProbe.cs)): the exact SPA
payload was POSTed and the server returned **200 / success** (one record saved).
This is the aquadat2 replacement for the old `AquadatFast.AQtable.WritePendingToAquadatAsync`
(the sync-back of locally-edited transaction values).

## Endpoint
```
POST https://aquadat2.mwa.co.th/apibackend/api/Trans/PTransJsonUpdate
Authorization: Bearer <JWT>
Content-Type: application/json
```
`/apibackend` = `VITE_API_AQDGEN` (the AQDGEN service — same JWT as the data/master service).

### Request (sent verbatim, from the user's network capture)
```json
{
  "transUpdateItems": [
    { "date": "2026-11-20T11:32:07", "time": "08:00", "value": "3",
      "configparam_id": 1, "trans_type": "rws", "flag_value": "0" }
  ],
  "apiPlantId": 0
}
```
- `date` is a full ISO datetime (the capture timestamp); the slot is actually keyed by `time` ("HH:mm").
- `value` is a **string**. `configparam_id` is a **number**. `apiPlantId` 0 = derive from the items/session.

### Response (VERIFIED 200)
```json
{ "data": { "statusCode": "C",
            "statusMessage": "บันทึกสำเร็จ [1] รายการ",   // "saved successfully [1] record"
            "returnId": "1" },
  "success": true, "message": "successfully", "messageCode": 0 }
```
Success check for the collector: `success == true` (and `data.statusCode == "C"`). Count saved = `[n]` in statusMessage / `returnId`.

---

## OLD system (aquadat GraphQL) — for comparison
From `AquadatFast.AQtable.WritePendingToAquadatAsync` (lines ~2277–2318):
```
POST https://aquadat.mwa.co.th/graphql           (env AQUADAT_GRAPHQL_URL)
Authorization: Bearer <token>                    (token = results.token from POST /api/aquaDATService/Enroll)
Content-Type: application/json
body: { "query":
  "mutation{update_transaction_datavalues(input_data:[
     {date:\"yyyy-MM-dd\",configparam_id:N,time:\"HH:mm\",value:\"V\",trans_type:\"xxx\",flag_value:\"0\"}
   ]){return_status return_message}}" }
response: { "data": { "update_transaction_datavalues": { "return_status": <bool>, "return_message": "..." } } }
          or { "errors": [ { "message": "..." } ] }
rejected when return_status == false.
```
(The old READ `Data` endpoint passed the token as a `?token=` **query param**; only the GraphQL write used the `Bearer` header.)

---

## CHANGES: old → new

### JWT / auth token
| | OLD (aquadat) | NEW (aquadat2) |
|---|---|---|
| Source | `POST /api/aquaDATService/Enroll {username,password}` → `results.token` | ADFS SAML flow → `loginbypass` → `data.token` |
| Shape | opaque string (not a JWT) | **HS256 JWT** (`{"alg":"HS256","typ":"JWT"}`) |
| Claims | n/a (opaque) | `nameid`=00102616, `role`="13,18,4,…" (CSV), `RefreshToken` (88-char base64), `Organization`=00000354, `HomeProgram`, `Position`="วิศวกร 5", `ADFlag`="False", `nbf`/`iat`/`exp` |
| Lifetime | server-side | **720 min (12 h)**; `exp-nbf` = 43200 s; `iat == nbf` |
| Header | `Authorization: Bearer <token>` | `Authorization: Bearer <JWT>` — **same scheme** |

Note `ADFlag:"False"` even though this is an AD/ADFS login — don't rely on it to detect an AD session; use `data.adFlag` from the loginbypass result instead.

### Payload structure
| aspect | OLD | NEW |
|---|---|---|
| transport | GraphQL mutation **string** (`{query:"mutation{…}"}`) | plain REST **JSON** object |
| array field | `input_data: [ … ]` | `transUpdateItems: [ … ]` |
| plant wrapper | none | `apiPlantId` (top-level; 0 = infer) |
| `date` | date only `"yyyy-MM-dd"` | full ISO `"yyyy-MM-ddTHH:mm:ss"` |
| `time` | `"HH:mm"` | `"HH:mm"` (same) |
| `value` | quoted string or `null` | quoted string |
| `configparam_id` | number | number (same) |
| `trans_type` | string (e.g. `"rws"`) | string (same) |
| `flag_value` | `"0"` | `"0"` (same) |

**The per-item field set is identical** (date, time, value, configparam_id, trans_type, flag_value) — so the hard part (building items from `PendingRow`) ports almost unchanged.

### Response envelope
| OLD | NEW |
|---|---|
| `data.update_transaction_datavalues.{return_status(bool), return_message}` | `data.{statusCode, statusMessage, returnId}` + top-level `success`, `message`, `messageCode` |
| error → `errors[].message` | HTTP 4xx → RFC9110 `{type,title,status,errors,traceId}` |
| fail when `return_status==false` | fail when `success==false` (or `statusCode != "C"`) |

## Porting `WritePendingToAquadatAsync` (Step 4)
Build `{ transUpdateItems: rows.Select(r => new { date = r.Ts, time = r.Ts[11..16], value = r.Value?.ToString() ?? r.ValueText, configparam_id = r.ConfigId, trans_type = r.TransType, flag_value = "0" }), apiPlantId = 0 }`,
`POST {base}/apibackend/api/Trans/PTransJsonUpdate` with the Bearer JWT, then throw unless `success==true`.
Note the still-open **tagId ↔ configparam_id** question from [02_data_endpoints.md](02_data_endpoints.md): the WRITE side keeps numeric `configparam_id` (good — matches `data.db`), even though the RAW-DATA read returns tag paths. So the write mapping is already compatible; only the read side needs the tag→config bridge.

## How to reproduce
```powershell
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-trans          # dry preview (no POST)
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2-trans --send   # live POST (MUTATES PROD)
```
The probe logs in once, decodes+prints the JWT claims (RefreshToken masked, signature hidden), prints the
exact payload, and only POSTs when `--send` is present.
