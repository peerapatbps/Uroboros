# Aquadat version switch (V1/V2) — BellBeast admin contract

One switch selects the whole Aquadat path. Resolved by `AquadatProfile.Current`
([AquadatProfile.cs](../../AquadatProfile.cs)) in this order:

1. **runtime override** — set via the admin API below, persisted in `engine_admin.db`
   (`app_settings` table), survives restart.
2. env **`AQUADAT_VERSION`** = `1` | `2` (the default baked into `start.ps1`).
3. back-compat: legacy `AQ2_READ=1` → V2.
4. default → **V1**.

| | V1 (aquadat1) | V2 (aquadat2) |
|---|---|---|
| data API | `GET :12007/api/aquaDATService/Data` | REST/CTS on `aquadat2.mwa.co.th` |
| credentials | `media/init.ini` | `media/aquadat2.ini` |
| login | `Enroll` (AquadatFast.LoginToAPI) | REST, or **ADFS** when `METHOD` unset |
| brute-force | 8 identical digits, 1–9 | 12 identical digits, rotating (ADFS path) |

The brute-force runs on the ADFS login (REST is one-shot). With V2 and no explicit
`METHOD`/`AQ2_LOGIN`, login defaults to ADFS so the rotation is active (option 1).

## Admin API (Uroboros, relayed by BellBeast)

These sit next to the existing `/admin/tasks/config` endpoints and must only be
reachable through BellBeast's authenticated admin relay — never exposed publicly.

### GET `/admin/aquadat/version`
Read the current mode (for showing it in the admin screen).
```json
{
  "ok": true,
  "version": 2,                 // effective version (1|2)
  "source": "runtime",          // "runtime" | "env" | "default"
  "runtimeOverride": 2,          // null = following env/default (no override set)
  "serverTsUtc": "2026-12-07T10:01:52Z"
}
```

### POST `/admin/aquadat/version`
Flip the mode at runtime. Persisted; drops the cached aquadat2 session; takes
effect on the **next task run** (running tasks finish on the old mode).
```json
// request
{ "version": 2, "by": "operator.name" }   // version 1|2, or 0 to clear the override (back to env/default)
// response = same shape as GET
{ "ok": true, "version": 2, "source": "runtime", "serverTsUtc": "..." }
```
Errors: `400 { ok:false, error }` when `version` is missing or not 0/1/2.

`by` is the signed-in operator from BellBeast (same convention as the connector-box
`by` field) — forwarded into `app_settings.updated_by` for the audit trail.

## BellBeast side (other repo — not in Uroboros)
- Admin screen: a 2-way toggle "Aquadat v1 / v2" that
  - on load calls `GET /admin/aquadat/version` and shows `version` + `source`,
  - on change calls `POST` with `{ version, by: <signed-in user> }`,
  - warns that it changes which PROD system the engine hits.
- Relay the call through the existing authenticated admin proxy; do not expose
  `/admin/*` to browsers directly.
