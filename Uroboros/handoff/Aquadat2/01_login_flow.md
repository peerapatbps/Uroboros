# Aquadat2 — AD (ADFS SAML) login flow, HTTP only

Probed 2026-11-20 against PROD (`VITE_VERSION` 0.0.1.1989-217b14f, 19/11/2026). Branch: `Ruby`.
Steps 1–3 were verified with real requests. Steps 4–6 are read from the SPA bundle and have **not** been run yet, because they need AD credentials.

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
   - Expected: a redirect to the SPA route **`/adfs_bypasstoken?token=<one-time token>`**. *(TBD: confirm the exact Location and whether `VITE_LANDING_PAGE_FOR_ADFS` changes it. It is empty in PROD.)*
5. **POST `/api/Authen/Saml/loginbypass`** with JSON `{"token":"<token from step 4>"}`.
   - Response `{success, data:{token, refreshToken, autoLogoutTime, appMenu, ...}}`. `data.token` is the access token.
6. Call the APIs with **`Authorization: Bearer <data.token>`** (axios interceptor).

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

## Next
- [ ] Run `--probe-aq2` with real credentials and fill in the TBDs above (steps 3–6).
- [ ] Capture the shape of `data` from loginbypass and the token TTL (decode the JWT `exp`).
- [ ] Map the data endpoints Uroboros needs (equivalents of the current `AquadatFast` reads) under `/aquadatdata` and `/apidata`.
- [ ] Decide whether the real collector reuses this candidate/rotation logic or just a single known password.
