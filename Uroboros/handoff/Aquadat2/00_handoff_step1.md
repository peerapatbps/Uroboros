# Handoff — Aquadat2 migration, Step 1: AD/ADFS SAML login (DONE)

Date: 2026-11-20 · Branch: `Ruby` (cut from `master` @ `f219b45`) · Repo: Uroboros

## Goal of the migration
MWA is moving from **aquadat** (aquadat.mwa.co.th:12007, simple JSON `Enroll` login — see `AquadatFast.cs`)
to **aquadat2** (https://aquadat2.mwa.co.th, React SPA + ASP.NET Core, **ADFS SAML** login).
Uroboros must talk to aquadat2 using **HTTP requests only** (no browser/Playwright — unlike the
sister project Wayfarer, which needs Playwright for post-login UI steps). Step 1 = get an
authenticated Bearer token over pure HTTP.

## Status: Step 1 COMPLETE and verified
The whole login flow works end to end (`--probe-aq2`, exit 0) against PROD with a real AD account.

- Flow, endpoints, verified response shapes, and gotchas: **[01_login_flow.md](01_login_flow.md)** — read this first, it is the spec.
- Probe implementation: [`Aquadat2LoginProbe.cs`](../../Aquadat2LoginProbe.cs), wired into `Program.Main` behind `--probe-aq2` (does not boot the engine).
- Commits on `Ruby`:
  - `ec63451` add probe
  - `62fcefd` verify full flow; token comes from the ACS **body**, `/api/Authen/*` are **POST**
  - `c341058` candidate rotation = start at stored digit, step **+1 wrapping 9→1**

## The flow in one paragraph (details in 01_login_flow.md)
`GET /api/Authen/Saml/login` → 303 to ADFS (`madfed.mwa.co.th/adfs/ls/`) + sets `Saml2.<RelayState>` cookie →
`GET` the ADFS form → `POST` username+password (AuthMethod=FormsAuthentication) → ADFS sets MSISAuth/SamlSession
and returns an auto-post `SAMLResponse` page → `POST /Saml2/Acs` → **200 + `Set-Cookie: AuthCookie`, one-time JWT
embedded in the body** (NOT a redirect) → `POST /api/Authen/Saml/loginbypass {token}` → `{data:{token, refreshToken,
tokenExpire, tokenTimeoutMins, ...}}` → call APIs with `Authorization: Bearer <data.token>`.

## Hard-won gotchas (do not relearn)
1. **Username must be domain-qualified**: `water.mwa\<samaccount>`. Bare account is rejected by ADFS.
2. **ACS returns 200, not a redirect** — parse the token from the response body.
3. **`/api/Authen/*` are POST** (GET `getAppModule` → 405).
4. **Real password is a normal AD password**, not an 8-same-digit value, so the ported rotation set is
   dead weight for aquadat2 — store the real password and keep `AQ2_MAX_TRIES=1`.
5. aquadat2 is **AD-backed → failed logins count toward account lockout**. Guards exist
   (`AQ2_MAX_TRIES`, `AQ2_TRY_DELAY_MS`); never iterate blindly.

## Credentials (how, not what)
- Read from `media/aquadat2.ini` `[LOGIN] USERNAME / PASSWORD` (same `IniFile` helper as AquadatFast),
  env `AQ2_USER` / `AQ2_PASS` override, `AQ2_BASE` overrides host.
- The ini lives under the build output (`bin/.../media/aquadat2.ini`), which is **git-ignored** — real
  credentials are not in the repo and must not be committed. (Actual account/password values are
  intentionally omitted from this doc.)
- On a successful login the working password is written back to the ini (store-and-update).

## Next steps (Step 2)
- [ ] Map the data endpoints Uroboros needs under `/aquadatdata` and `/apidata` (equivalents of the
      current `AquadatFast` reads: plant/station/param data), called with the Bearer token. Capture
      request/response shapes into a new `02_data_endpoints.md`.
- [ ] Wire refresh-token handling: `POST /api/Authen/verify-refresh-token {token: refreshToken}` →
      `{token, refreshToken}`; also `refresh-token`, `revoke-token`, `Saml/logout` exist.
- [ ] Decide the production collector's credential model (single real password in ini — recommended).
- [ ] Build the real aquadat2 collector/task (parallel to `AquadatQueryTask`), not just the probe.

## How to run / reproduce
```powershell
# media\aquadat2.ini must hold [LOGIN] USERNAME=water.mwa\<acct>  PASSWORD=<current>
dotnet run --project Uroboros/Uroboros.csproj -- --probe-aq2
```

## Suggested skills for the next session
- **`run`** — to launch/exercise the probe or the engine and confirm a change works in the real app.
- **`code-review`** (level `medium`) — before merging `Ruby` into `master`, review the new collector code.
- **`handoff:handoff`** — to snapshot progress again at the end of Step 2.
