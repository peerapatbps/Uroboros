# Handoff 2026-12-07 — AquaDAT2 API cutover + version switch

Branch: `Sapphire` (base `master`). Nothing committed yet — all changes are in the working tree.

## Goal of this stretch
Move the engine's AquaDAT reads from the old brute-force-by-patternID approach to
**AquaDAT2's REST API**, and give operators a clean **V1/V2 switch** (API + credentials +
brute-force all forked together), flippable at runtime from BellBeast admin instead of `start.ps1`.

Source doc for the new API: [Aquadat2/Aquadat_2_api.docx](Aquadat2/Aquadat_2_api.docx) (MWA คู่มือ, Thai).

## Key facts about the new AquaDAT2 CTS API
- Read endpoint: `GET /apidata/api/AqdDataCts/PCts05AquadatData?v_plant_id=&v_trans_type=&v_date_begin=&v_date_end=`
  (Bearer token). One call per plant covers the whole date range + all station types (comma-separated).
- Login: `POST /api/Authen/Login` body `{username, password, clientType:"Mobile"}` (clientType lets
  multiple devices stay logged in).
- ⚠️ **`data` is a JSON *string* (double-encoded)** — must `JsonDocument.Parse` the envelope, then
  parse `data` again. Feeding it to the old `ParseRowsFromApiResponse` returns empty silently.
- Rows carry the same shape as the old Data API (`trans_type, configparam_id, plant_id, trans_dtm,
  trans_time, trans_value`, plus station_id/param_id/etc.), so the existing pivot / 24:00 / DB upsert
  downstream is unchanged.
- plant_id map incl. `13 = สำแล`; `v_trans_type` codes: rws,cds,cws,fws,tps,dps,qws.
- Still UNVERIFIED against live API (user is on an offline/internal-only network): date-range
  inclusivity, whether 24:00 of the previous day appears, and whether configparam_id matches the
  existing config mapping.

## What is DONE this session (working tree, builds clean, 32 Aquadat tests pass)

### 1. Repeated-digit password length fork
- MWA convention = one digit repeated. **aquadat1 = 8 chars; aquadat2 = 12 chars** (digit "1").
- Centralised in `AquadatProfile.BrutePatternLen(version)` (V1=8, V2=12; V2 honours env
  `AQ2_PATTERN_LEN`). Referenced by both login paths.

### 2. Single version switch — `AquadatProfile` (NEW: [AquadatProfile.cs](../AquadatProfile.cs))
Resolution: runtime override (admin) → env `AQUADAT_VERSION` (1|2) → legacy `AQ2_READ=1`→V2 → default V1.
Forks data API + credentials file + brute-force. `Aquadat2TransReader.Enabled` now just returns
`AquadatProfile.UsesV2`, so every aquadat task (Aquadat.refresh, Operator.refresh, AquadatFWS.refresh,
Listener_AQ — all go through `AquadatFast.ProcessMultiAsync`) follows one switch.

Option 1 chosen: for V2 with no explicit `METHOD`/`AQ2_LOGIN`, `ResolveLoginMethod` now defaults to
**ADFS** so the brute-force rotation runs (REST is one-shot). Explicit `METHOD=REST` in the ini still
wins (user's current ini has it, so prod is unaffected).

### 3. Runtime admin switch (persisted, no restart)
- `GET` / `POST /admin/aquadat/version` in [Program.cs](../Program.cs) (near `/admin/tasks/config`),
  DTO `AquadatVersionDto`.
- Persisted in `engine_admin.db` → `app_settings` table via new `SqliteAppSettingsStore`
  ([AdminConfig.cs](../AdminConfig.cs)). Loaded at startup; `AquadatProfile.InitRuntime(...)` wires it.
- POST clears the cached aquadat2 session (`Aquadat2Session.InvalidateShared`) and takes effect next
  task tick.
- Full endpoint + BellBeast UI contract: [Aquadat2/08_aquadat_version_switch.md](Aquadat2/08_aquadat_version_switch.md).

### 4. Offline CTS probe (read-only, for the internal network)
[Aquadat2/kit/10_cts_probe.cmd](Aquadat2/kit/10_cts_probe.ps1) — logs in once (clientType=Mobile),
writes everything to `kit/results/cts_<timestamp>/`. Tests login-fail/flag path and the double-encoded
`data` parsing. User runs it on the internal Wi-Fi, then switches back to hotspot and gives the folder
name so the data shape can be confirmed before `FetchCtsAsync` is written.

## Files touched (aquadat work only — the CB-* changes in `git status` are from a prior session)
- NEW: `Uroboros/AquadatProfile.cs`, `Uroboros/handoff/Aquadat2/08_aquadat_version_switch.md`,
  `Uroboros/handoff/Aquadat2/kit/10_cts_probe.{cmd,ps1}`
- MOD: `Uroboros/AdminConfig.cs`, `Uroboros/Program.cs`, `Uroboros/Aquadat2LoginProbe.cs`,
  `Uroboros/Aquadat2TransReader.cs`, `Uroboros/AquadatFast.cs`
- Test config (NOT committed, gitignored): `bin/Debug/net10.0/media/aquadat2.ini` `[LOGIN] PASSWORD`
  set to `999999999999` (twelve 9s, deliberately WRONG) to exercise the V2 rotation. Real password is
  twelve 1s — rotation from 9 wraps 9→1, so the correct value is the 2nd candidate.

## NEXT (not started)
1. **Confirm admin auth** — ensure `/admin/*` is only reachable through BellBeast's authenticated relay,
   never public. The version switch changes which PROD system is hit.
2. **`FetchCtsAsync`** on `Aquadat2TransReader` — the actual CTS call (1 call/plant), parse the
   double-encoded `data`, map to old row shape. Then in `AquadatFast.ProcessMultiAsync` (~line 282)
   swap `FetchPlantAsync` → `FetchCtsAsync`, drop the `aq2Begin = fetchEnd` hack (line 271), and revert
   the `Aquadat.refresh` task Timeout (Program.cs:1054) from 5 min back to 120 s.
   **Do this only after the live probe confirms data shape / date-range / 24:00.**
3. BellBeast side (other repo) — admin toggle calling the endpoint (prompt provided separately).
4. Tests for `FetchCtsAsync` (double-encoded data, empty data, success=false, 24:00) and for the
   admin version endpoint.
5. Commit (user had not yet decided). Attribution footer per repo convention.

## Open questions for the user
- Does prod V2 actually log in via REST or ADFS? (affects whether the V2 brute-force ever runs live.)
- Keep `AQUADAT_VERSION` default = V1 in `start.ps1`, or move default to V2 once CTS is proven?

## Suggested skills
- `scrutinize` — review the version-switch + login fork before committing (auth-adjacent, prod-affecting).
- `code-review` — diff review of the working tree once `FetchCtsAsync` lands.
- `security-review` — specifically for the `/admin/aquadat/version` exposure / admin-auth question.
