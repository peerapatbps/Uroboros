# Aquadat2 — AD (ADFS SAML) login flow, HTTP only

Probed 2026-11-20 against PROD (`VITE_VERSION` 0.0.1.1989-217b14f, 19/11/2026). Branch: `Ruby`.
**All 6 steps VERIFIED end to end** with account `water.mwa\00102616` (exit 0).
Key correction from the first pass: the ACS does NOT redirect with `?token=`; it returns
`200` + `Set-Cookie: AuthCookie` and the one-time token is embedded in the `200` body.
Username MUST be domain-qualified (`water.mwa\00102616`); bare `00102616` is rejected by ADFS.

## Architecture
- `https://aquadat2.mwa.co.th` is a React/Vite SPA (antd). Runtime config is in `/env-config.js` (`window._env_`).
- The backend is ASP.NET Core with **Sustainsys.Saml2**. SP entityID is `aquadat-p2`. Metadata is at `GET /Saml2`.
- The IdP is ADFS at `https://madfed.mwa.co.th/adfs/ls/`, the same IdP Wayfarer uses.
- API path prefixes from env: `/apibackend` (AQDGEN), `/aquadatdata`, `/apidata`, `/apisync`, `/apireport`, `/apilogs`, `/apiuploadfile`. Auth lives at `/api/Authen/*`.

## Flow
1. **GET `/api/Authen/Saml/login`** returns `303` with
   - `Location: https://madfed.mwa.co.th/adfs/ls/?SAMLRequest=<deflate+b64>&RelayState=<id>`
   - `Set-Cookie: Saml2.<RelayState>=<data-protected blob>; secure; samesite=none; httponly`. **Keep this cookie.** The ACS needs it to match the response to the request.
   - The decoded AuthnRequest has Issuer `aquadat-p2` and `AssertionConsumerServiceURL=https://aquadat2.mwa.co.th/Saml2/Acs`.
   - (The SPA's "เข้าใช้งานระบบ AD" button only does `window.location = ${AUTHEN}/api/Authen/Saml/login`.)
2. **GET the ADFS Location** returns `200` with the HTML form `#loginForm`, which uses `method=post` and `action=/adfs/ls/?SAMLRequest=...&RelayState=...&client-request-id=...`.
   - Fields: `UserName` (format `domain\user` or `user@domain`), `Password`, `AuthMethod=FormsAuthentication`, optional `Kmsi=true`.
   - Keep the ADFS cookies from this response (MSISSamlRequest etc.) for the POST.
3. **POST the form** (x-www-form-urlencoded) to the `action` URL, made absolute against `https://madfed.mwa.co.th`.
   - Expected on success: a 200 page with an auto-submit `<form action="https://aquadat2.mwa.co.th/Saml2/Acs">` containing hidden `SAMLResponse` and `RelayState`. *(TBD: verify. ADFS may first 302 to itself with MSISAuth cookies, so follow redirects with the cookie jar.)*
   - Expected on failure: the same login form comes back with `#errorText`.
4. **POST `/Saml2/Acs`** with `SAMLResponse` and `RelayState`, plus the `Saml2.<RelayState>` cookie from step 1.
   - **VERIFIED:** returns `200` (NOT a redirect) + `Set-Cookie: AuthCookie`. The one-time token (`eyJ...`, ~220 chars, a JWT) is embedded in the `200` HTML body (client-side redirect to `/adfs_bypasstoken?token=...`). Parse it out of the body — do not expect a Location header. `VITE_LANDING_PAGE_FOR_ADFS` is empty in PROD and does not change this.
   - The ACS absolute URL from the SAMLResponse form is `https://aquadat2.mwa.co.th:443/Saml2/Acs`.
5. **POST `/api/Authen/Saml/loginbypass`** with JSON `{"token":"<token from step 4>"}`.
   - **VERIFIED:** `200`. Response is `{ data: {...} }`. `data` keys observed:
     `userId, title, firstName, lastName, fullName, email, isActive, isForceChangePassword,
     loginAttemptCount, lastLogin, lastChangePassword, position, positionName, organizationId,
     organizationName, otherEmail, telPhoneNo, mobileNo, token, tokenFull, refreshToken,
     tokenExpire, tokenTimeoutMins, appMenu, plantId, appUserRoles, adFlag, homeProgram,
     userProfile, userType, vendorId, vendorName, pwdActivateDate, pwdExpireDate, isPasswordExpired`.
   - `data.token` = access JWT (~512 chars). `data.refreshToken` (~88 chars, base64). TTL is in `data.tokenExpire` / `data.tokenTimeoutMins` (no need to decode the JWT). `adFlag` marks it an AD session.
6. **VERIFIED:** call APIs with **`Authorization: Bearer <data.token>`**. Note: `/api/Authen/getAppModule` is a **POST** (GET → `405`). Most `/api/Authen/*` calls are POST per the SPA's axios wrapper.

## Token lifecycle (from bundle)
- On 401 with `messageCode` 401/402/407: `POST /api/Authen/verify-refresh-token {token: refreshToken}` returns `data.{token, refreshToken}`. If the new refreshToken is missing, keep the old one.
- Also present: `POST /api/Authen/refresh-token`, `POST /api/Authen/revoke-token`, `GET /api/Authen/getAppModule`.
- Logout for an AD session: `GET /api/Authen/Saml/logout`.
- **Non-AD login also exists**: `POST /api/Authen/Login {username, password}` returns the same `data` shape. Worth testing whether a service account works here, because it would skip SAML entirely.

## Notes for the implementation
- Use one `HttpClient` per host or a shared `CookieContainer`, with `AllowAutoRedirect=false` so each hop can be inspected. Do not disable TLS validation; the certs are valid.
- Parse forms with regex or AngleSharp: read the `action` attribute and the hidden inputs.
- Credentials must come from config or env, never hard-coded or logged. Wayfarer keeps them in `appsettings.json` (`PmSite:Username/Password`) and has a password-rotation fallback (`PlaywrightPmCollector.BuildPasswordCandidates`). Decide whether Uroboros needs that fallback too.

## Probe — how to run
Implemented in [`Aquadat2LoginProbe.cs`](../../Aquadat2LoginProbe.cs), wired into `Program.Main` behind a flag (does not boot the engine):

```powershell
# credentials in media\aquadat2.ini
#   [LOGIN]
#   USERNAME=mwa\youruser     ; or user@domain
#   PASSWORD=11111111
.\Uroboros.exe --probe-aq2
```
Or override the ini for one run (env wins, then gets persisted on success):
```powershell
$env:AQ2_USER='mwa\youruser'; $env:AQ2_PASS='22222222'; .\Uroboros.exe --probe-aq2
```

Behaviour:
- Reads creds from `media/aquadat2.ini` [LOGIN]; `AQ2_USER`/`AQ2_PASS` env override; `AQ2_BASE` overrides the host.
- Runs the 6 steps above, logging status/Location/Set-Cookie **names** only — passwords, tokens and SAMLResponse are masked, never printed in full.
- **Password rotation (ported from AquadatFast):** tries the stored password first, then the closed set `11111111..99999999`. On the first success it writes the working USERNAME/PASSWORD back to the ini (store-and-update). It is a CLOSED candidate list, not an open brute force.
- **AD lockout caution:** aquadat2 is ADFS/Active-Directory backed (unlike the old aquadat API), so each failed attempt counts toward AD account lockout. Guards: `AQ2_MAX_TRIES` caps attempts, `AQ2_TRY_DELAY_MS` (default 1500) spaces them. If none of the stored/rotation values work, it stops without exhausting more — set the real password in the ini so attempt #1 succeeds and no failures accrue.

## Confirmed gotchas for the real collector
- **Username must be `water.mwa\00102616`** (domain-qualified). Bare SAM account is rejected.
- **The current password is NOT in the `1111_1111..9999_9999` set** — it is a normal AD password. The ported rotation candidates are effectively dead weight for aquadat2; the stored password should just be the real one. Keep `AQ2_MAX_TRIES=1` so a wrong password does not iterate into AD lockout.
- Token is in the **ACS 200 body**, not a redirect.
- `/api/Authen/*` endpoints are **POST**.

## Next
- [x] Run `--probe-aq2` with real credentials — all 6 steps pass (exit 0).
- [x] Capture `data` shape and TTL fields (`tokenExpire`, `tokenTimeoutMins`).
- [ ] Map the data endpoints Uroboros needs (equivalents of the current `AquadatFast` reads) under `/aquadatdata` and `/apidata`, called with the Bearer token.
- [ ] Decide collector credential model: single real password in ini (recommended) vs. the rotation candidates (not useful here — real password is not all-same-digit).
- [ ] Wire refresh-token handling (`POST /api/Authen/verify-refresh-token`) for long runs.
