# Prompt for the BellBeast session (AquaDAT version toggle in admin)

Paste this into a fresh agent working in the **BellBeast** repo.

---

Add an **Aquadat version (V1/V2) toggle** to the admin screen. The Uroboros engine already
exposes the switch; BellBeast only needs the UI + relay. Do NOT expose the engine's `/admin/*`
to browsers — go through the existing authenticated admin proxy, same as the other
`/admin/tasks/*` calls.

## Engine API (already built, relay these)
- `GET /admin/aquadat/version` →
  `{ ok, version: 1|2, source: "runtime"|"env"|"default", runtimeOverride: 1|2|null, serverTsUtc }`
- `POST /admin/aquadat/version` body `{ version: 1|2, by: "<signed-in operator>" }`
  (send `version: 0` to clear the override and fall back to env/default) →
  same shape as GET. Errors: `400 { ok:false, error }`.

`by` must be the signed-in operator (same convention as the connector-box `by` field) — it's
written to the engine's audit trail.

## UI requirements
1. On load, call GET and show the current `version` and where it comes from (`source`):
   - `runtime` = someone set it in admin (show it as the active override)
   - `env` / `default` = following `start.ps1` / built-in default
2. A 2-way control "Aquadat v1 / v2" (+ optional "Follow default" = POST version 0).
3. On change, POST `{ version, by: <current user> }`, then re-read GET and update the display.
4. Show a confirm/warning before POSTing: **"This changes which production AquaDAT system the
   engine reads/writes. Change takes effect on the next task run."**
5. Only render/enable this control for the admin role that can already edit task config.

## What V1 vs V2 means (for the tooltip/help text)
- **V1 (aquadat1):** old `:12007` Data API, `init.ini` credentials, 8-digit password.
- **V2 (aquadat2):** new REST/CTS API on `aquadat2.mwa.co.th`, `aquadat2.ini` credentials, 12-digit
  password / ADFS rotation.

Reference (engine side, read-only): `Uroboros/handoff/Aquadat2/08_aquadat_version_switch.md`.
