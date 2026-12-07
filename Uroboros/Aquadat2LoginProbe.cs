#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    /// <summary>
    /// Aquadat2 (aquadat2.mwa.co.th) AD/ADFS SAML login probe — HTTP only.
    /// Maps the login flow end-to-end so the real collector can be built against it.
    ///
    /// Run with:  Uroboros.exe --probe-aq2
    ///
    /// Credentials live in  media/aquadat2.ini  section [LOGIN] (same IniFile helper as
    /// AquadatFast; kept separate from init.ini because aquadat2 uses AD creds):
    ///   [LOGIN]
    ///   USERNAME=domain\user            ; or user@domain
    ///   PASSWORD=111111111111      ; aquadat2 repeated-digit length is now 12 (was 8)
    /// Env override (optional): AQ2_USER, AQ2_PASS. Base override: AQ2_BASE.
    ///
    /// Sapphire branch — default login is now direct REST (local aquadat2 account):
    ///   POST /api/Authen/Login { username, password } → { success, data:{ token, refreshToken } }
    ///   [LOGIN]
    ///   METHOD=REST                ; or ADFS to fall back to the SAML flow below
    ///   REST_USERNAME=000102616
    ///   REST_PASSWORD=...
    /// Env override: AQ2_LOGIN (rest|adfs), AQ2_REST_USER, AQ2_REST_PASS. One attempt, no rotation.
    ///
    /// Password handling mirrors the existing AquadatFast pattern: the MWA service
    /// account uses an 8-digit all-same-digit password that rotates, so on login the
    /// stored password is tried first and then the 1111_1111..9999_9999 candidates.
    /// The working one is written back to the ini. Important: unlike the old aquadat
    /// API, aquadat2 is ADFS/Active-Directory backed, so failed attempts count toward
    /// AD account lockout. The candidate set is therefore CLOSED (the 9 known values
    /// only), capped by AQ2_MAX_TRIES, and spaced out — it is not an open brute force.
    /// </summary>
    public static class Aquadat2LoginProbe
    {
        private const string DefaultBase = "https://aquadat2.mwa.co.th";
        private const string IniSection = "LOGIN";
        private const string IniKeyUser = "USERNAME";
        private const string IniKeyPass = "PASSWORD";

        private static string IniPath() =>
            System.IO.Path.Combine(AppContext.BaseDirectory, "media", "aquadat2.ini");

        private static string Mask(string? s)
        {
            if (string.IsNullOrEmpty(s)) return "(empty)";
            if (s.Length <= 6) return new string('*', s.Length);
            return s.Substring(0, 3) + "…" + s.Substring(s.Length - 3) + $" (len {s.Length})";
        }

        public static async Task<int> RunAsync(CancellationToken ct = default)
        {
            var baseUrl = (Environment.GetEnvironmentVariable("AQ2_BASE") ?? DefaultBase).TrimEnd('/');

            var ini = new AquadatFastCli.IniFile(IniPath());
            if (ResolveLoginMethod(ini) == LoginMethod.Rest)
                return await RunRestProbeAsync(baseUrl, ini, ct).ConfigureAwait(false);

            var iniUser = ini.Read(IniSection, IniKeyUser, "");
            var iniPass = ini.Read(IniSection, IniKeyPass, "");
            var envUser = Environment.GetEnvironmentVariable("AQ2_USER");
            var envPass = Environment.GetEnvironmentVariable("AQ2_PASS");

            var user = !string.IsNullOrWhiteSpace(envUser) ? envUser : iniUser;
            var startPass = !string.IsNullOrWhiteSpace(envPass) ? envPass : iniPass;

            Console.WriteLine("=== Aquadat2 login probe ===");
            Console.WriteLine($"SP base : {baseUrl}");
            Console.WriteLine($"ini     : {IniPath()}");
            Console.WriteLine($"username: {(string.IsNullOrWhiteSpace(user) ? "(not set)" : user)}  (source: {(string.IsNullOrWhiteSpace(envUser) ? "ini" : "env")})");
            Console.WriteLine($"password: {Mask(startPass)}  (source: {(string.IsNullOrWhiteSpace(envPass) ? "ini" : "env")})");

            if (string.IsNullOrWhiteSpace(user))
            {
                Console.WriteLine();
                Console.WriteLine($"No username. Put it in {IniPath()} under [LOGIN] USERNAME=... or set AQ2_USER.");
                return 2;
            }

            var candidates = BuildCandidates(startPass);
            int maxTries = ReadIntEnv("AQ2_MAX_TRIES", candidates.Count);
            if (maxTries < candidates.Count)
                candidates = candidates.Take(maxTries).ToList();

            var order = IsDigitPattern(startPass, out _)
                ? "[" + string.Join(",", candidates.Select(c => IsDigitPattern(c, out var cd) ? cd.ToString() : "?")) + "] (+1 wrap from stored)"
                : "(stored first, then 1..9)";
            Console.WriteLine($"candidates: {candidates.Count} {order}; cap AQ2_MAX_TRIES={maxTries}");
            Console.WriteLine("NOTE: aquadat2 is ADFS/AD-backed — failed attempts count toward AD lockout.");

            // Delay between attempts (ms) to avoid hammering ADFS. 0 only for the single-candidate case.
            int delayMs = ReadIntEnv("AQ2_TRY_DELAY_MS", candidates.Count > 1 ? 1500 : 0);

            HttpClient? goodClient = null;
            string? goodHtml = null;
            string? goodPass = null;

            try
            {
                for (int i = 0; i < candidates.Count; i++)
                {
                    ct.ThrowIfCancellationRequested();
                    var pass = candidates[i];
                    Console.WriteLine();
                    Console.WriteLine($"--- attempt {i + 1}/{candidates.Count} (password {Mask(pass)}) ---");

                    var client = NewClient();
                    var (ok, html) = await TrySamlLoginAsync(client, baseUrl, user, pass, ct).ConfigureAwait(false);
                    if (ok)
                    {
                        goodClient = client; goodHtml = html; goodPass = pass;
                        Console.WriteLine("  login accepted by ADFS.");
                        break;
                    }

                    client.Dispose();
                    Console.WriteLine("  rejected by ADFS (login form returned).");
                    if (i + 1 < candidates.Count && delayMs > 0)
                        await Task.Delay(delayMs, ct).ConfigureAwait(false);
                }

                if (goodClient is null || goodHtml is null || goodPass is null)
                {
                    Console.WriteLine();
                    Console.WriteLine("! no candidate worked. Not continuing (account-lockout risk).");
                    return 5;
                }

                // ---- Step 4: SP ACS — the SAMLResponse auto-post form ----
                Console.WriteLine();
                Console.WriteLine("[4] POST SAMLResponse to SP ACS");
                if (!TryParseSamlResponseForm(goodHtml, out var acsUrl, out var samlResponse, out var relayState))
                {
                    Console.WriteLine("  ! no SAMLResponse auto-post form found. Saving page for inspection.");
                    DumpSnippet(goodHtml);
                    return 6;
                }
                Console.WriteLine($"  ACS url      : {acsUrl}");
                Console.WriteLine($"  SAMLResponse : {Mask(samlResponse)}");
                Console.WriteLine($"  RelayState   : {relayState}");

                var acsFields = new Dictionary<string, string> { ["SAMLResponse"] = samlResponse };
                if (!string.IsNullOrEmpty(relayState)) acsFields["RelayState"] = relayState;
                using var acsForm = new FormUrlEncodedContent(acsFields);
                var acsResp = await goodClient.PostAsync(AbsUrl(acsUrl, baseUrl), acsForm, ct).ConfigureAwait(false);
                LogResp(acsResp);
                var acsBody = await acsResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                var bypassUrl = acsResp.Headers.Location?.ToString();
                Console.WriteLine($"  -> Location: {Trim(bypassUrl ?? "(none)", 160)}");

                // ---- Step 5: find the one-time token ----
                // The SP may return it (a) in the redirect Location, or (b) embedded in the
                // 200 ACS body as a client-side redirect to /adfs_bypasstoken?token=...
                var token = ExtractQueryParam(bypassUrl, "token") ?? ExtractTokenFromBody(acsBody);
                if (string.IsNullOrWhiteSpace(token))
                {
                    Console.WriteLine("  ! no ?token= in redirect nor body. ACS body snippet:");
                    DumpSnippet(acsBody);
                    Console.WriteLine("    (SP set AuthCookie — the SPA may read the token from the body JS; inspect above.)");
                    PersistIfChanged(ini, iniUser, iniPass, user, goodPass);
                    return 7;
                }
                Console.WriteLine($"  token found: {Mask(token)}");

                Console.WriteLine();
                Console.WriteLine("[5] POST /api/Authen/Saml/loginbypass { token }");
                var bypassBody = new StringContent(
                    JsonSerializer.Serialize(new { token }), Encoding.UTF8, "application/json");
                var bypassResp = await goodClient.PostAsync($"{baseUrl}/api/Authen/Saml/loginbypass", bypassBody, ct)
                    .ConfigureAwait(false);
                LogResp(bypassResp);
                var bypassJson = await bypassResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);

                var access = ReadLoginResult(bypassJson, out var refreshToken, out var autoLogout, out var keys);
                Console.WriteLine($"  success keys: {string.Join(", ", keys)}");
                Console.WriteLine($"  access token: {Mask(access)}");
                Console.WriteLine($"  refreshToken: {Mask(refreshToken)}");
                Console.WriteLine($"  autoLogout  : {autoLogout}");

                if (string.IsNullOrWhiteSpace(access))
                {
                    Console.WriteLine("  ! loginbypass returned no token. Raw (trimmed):");
                    DumpSnippet(bypassJson);
                    PersistIfChanged(ini, iniUser, iniPass, user, goodPass);
                    return 8;
                }

                // ---- Step 6: smoke test the bearer token ----
                Console.WriteLine();
                Console.WriteLine("[6] POST /api/Authen/getAppModule with Bearer token");
                using var moduleReq = new HttpRequestMessage(HttpMethod.Post, $"{baseUrl}/api/Authen/getAppModule")
                {
                    Content = new StringContent("{}", Encoding.UTF8, "application/json")
                };
                moduleReq.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", access);
                var moduleResp = await goodClient.SendAsync(moduleReq, ct).ConfigureAwait(false);
                LogResp(moduleResp);

                // ---- Persist the working credentials to the ini (store-and-update) ----
                PersistIfChanged(ini, iniUser, iniPass, user, goodPass);

                Console.WriteLine();
                Console.WriteLine("=== DONE — login flow works end to end. ===");
                Console.WriteLine("Fill the TBDs in handoff/Aquadat2/01_login_flow.md from the output above.");
                return 0;
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("! cancelled.");
                return 1;
            }
            catch (Exception ex)
            {
                Console.WriteLine();
                Console.WriteLine($"! probe failed: {ex.GetType().Name}: {ex.Message}");
                return 1;
            }
            finally
            {
                goodClient?.Dispose();
            }
        }

        /// <summary>
        /// Reusable login for other probes/collectors: runs the full ADFS SAML flow ONCE
        /// with the stored credentials (respecting AQ2_MAX_TRIES to avoid AD lockout) and
        /// returns an authenticated HttpClient (cookie jar with AuthCookie) plus the access
        /// token. Caller owns and must dispose the client. Returns (null, null) on failure.
        /// Logging is quiet (no console spam) so it can be driven from the engine.
        /// </summary>
        public static async Task<(HttpClient? client, string? token)> LoginAsync(
            string? baseUrlOverride = null, CancellationToken ct = default)
        {
            var (client, token, _) = await LoginWithRefreshAsync(baseUrlOverride, ct).ConfigureAwait(false);
            return (client, token);
        }

        /// <summary>
        /// Same as <see cref="LoginAsync"/> but also returns the embedded refresh token so long-running
        /// collectors can call POST /api/Authen/verify-refresh-token when the 12 h access token expires.
        /// Caller owns and must dispose the client. Returns (null, null, null) on failure.
        /// </summary>
        public static async Task<(HttpClient? client, string? token, string? refreshToken)> LoginWithRefreshAsync(
            string? baseUrlOverride = null, CancellationToken ct = default)
        {
            var baseUrl = (baseUrlOverride
                           ?? Environment.GetEnvironmentVariable("AQ2_BASE")
                           ?? DefaultBase).TrimEnd('/');

            var ini = new AquadatFastCli.IniFile(IniPath());

            // Sapphire: direct local-account login (POST /api/Authen/Login) — no ADFS, no rotation.
            if (ResolveLoginMethod(ini) == LoginMethod.Rest)
            {
                var (ru, rp) = ReadRestCreds(ini);
                if (string.IsNullOrWhiteSpace(ru) || string.IsNullOrWhiteSpace(rp)) return (null, null, null);
                var (rc, ra, rr, _) = await RestLoginAsync(baseUrl, ru, rp, verbose: false, ct).ConfigureAwait(false);
                return (rc, ra, rr);
            }

            var user = Environment.GetEnvironmentVariable("AQ2_USER");
            if (string.IsNullOrWhiteSpace(user)) user = ini.Read(IniSection, IniKeyUser, "");
            var startPass = Environment.GetEnvironmentVariable("AQ2_PASS");
            if (string.IsNullOrWhiteSpace(startPass)) startPass = ini.Read(IniSection, IniKeyPass, "");
            if (string.IsNullOrWhiteSpace(user)) return (null, null, null);

            var candidates = BuildCandidates(startPass);
            int maxTries = EngineMaxTries(candidates.Count);
            if (maxTries < candidates.Count) candidates = candidates.Take(maxTries).ToList();
            int delayMs = ReadIntEnv("AQ2_TRY_DELAY_MS", candidates.Count > 1 ? 1500 : 0);

            HttpClient? goodClient = null; string? goodHtml = null;
            for (int i = 0; i < candidates.Count; i++)
            {
                ct.ThrowIfCancellationRequested();
                var client = NewClient();
                var (ok, html) = await TrySamlLoginAsync(client, baseUrl, user, candidates[i], ct)
                    .ConfigureAwait(false);
                if (ok) { goodClient = client; goodHtml = html; break; }
                client.Dispose();
                if (i + 1 < candidates.Count && delayMs > 0)
                    await Task.Delay(delayMs, ct).ConfigureAwait(false);
            }
            if (goodClient is null || goodHtml is null) return (null, null, null);

            try
            {
                if (!TryParseSamlResponseForm(goodHtml, out var acsUrl, out var samlResponse, out var relayState))
                { goodClient.Dispose(); return (null, null, null); }

                var acsFields = new Dictionary<string, string> { ["SAMLResponse"] = samlResponse };
                if (!string.IsNullOrEmpty(relayState)) acsFields["RelayState"] = relayState;
                using var acsForm = new FormUrlEncodedContent(acsFields);
                var acsResp = await goodClient.PostAsync(AbsUrl(acsUrl, baseUrl), acsForm, ct).ConfigureAwait(false);
                var acsBody = await acsResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                var bypassUrl = acsResp.Headers.Location?.ToString();
                var token = ExtractQueryParam(bypassUrl, "token") ?? ExtractTokenFromBody(acsBody);
                if (string.IsNullOrWhiteSpace(token)) { goodClient.Dispose(); return (null, null, null); }

                var bypassBody = new StringContent(
                    JsonSerializer.Serialize(new { token }), Encoding.UTF8, "application/json");
                var bypassResp = await goodClient.PostAsync(
                    $"{baseUrl}/api/Authen/Saml/loginbypass", bypassBody, ct).ConfigureAwait(false);
                var bypassJson = await bypassResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                var access = ReadLoginResult(bypassJson, out var refreshToken, out _, out _);
                if (string.IsNullOrWhiteSpace(access)) { goodClient.Dispose(); return (null, null, null); }

                return (goodClient, access, refreshToken);
            }
            catch
            {
                goodClient.Dispose();
                return (null, null, null);
            }
        }

        // ---------- Sapphire: direct REST login (local aquadat2 account) ----------

        public enum LoginMethod { Rest, Adfs }

        private const string IniKeyMethod = "METHOD";
        private const string IniKeyRestUser = "REST_USERNAME";
        private const string IniKeyRestPass = "REST_PASSWORD";

        /// <summary>
        /// Login method: explicit env AQ2_LOGIN or ini [LOGIN] METHOD wins ("adfs"/"saml" → ADFS,
        /// anything else → REST). When neither is set, the Aquadat version decides (option 1):
        /// aquadat2 defaults to ADFS so the brute-force rotation runs; otherwise REST.
        /// </summary>
        internal static LoginMethod ResolveLoginMethod(string? env, string? iniValue)
        {
            var v = !string.IsNullOrWhiteSpace(env) ? env : iniValue;
            v = (v ?? "").Trim().ToLowerInvariant();
            if (v.Length == 0)
                return AquadatProfile.Current == AquadatVersion.V2 ? LoginMethod.Adfs : LoginMethod.Rest;
            return v is "adfs" or "saml" ? LoginMethod.Adfs : LoginMethod.Rest;
        }

        private static LoginMethod ResolveLoginMethod(AquadatFastCli.IniFile ini) =>
            ResolveLoginMethod(Environment.GetEnvironmentVariable("AQ2_LOGIN"), ini.Read(IniSection, IniKeyMethod, ""));

        /// <summary>REST creds: env AQ2_REST_USER / AQ2_REST_PASS, else ini [LOGIN] REST_USERNAME / REST_PASSWORD.</summary>
        private static (string user, string pass) ReadRestCreds(AquadatFastCli.IniFile ini)
        {
            var u = Environment.GetEnvironmentVariable("AQ2_REST_USER");
            if (string.IsNullOrWhiteSpace(u)) u = ini.Read(IniSection, IniKeyRestUser, "");
            var p = Environment.GetEnvironmentVariable("AQ2_REST_PASS");
            if (string.IsNullOrWhiteSpace(p)) p = ini.Read(IniSection, IniKeyRestPass, "");
            return (u ?? "", p ?? "");
        }

        /// <summary>
        /// POST /api/Authen/Login { username, password } → { success, data:{ token, refreshToken, ... } }
        /// (same envelope as Saml/loginbypass, confirmed from the SPA's fetchLogin handler).
        /// Single attempt — no candidate rotation. Caller owns the returned client.
        /// </summary>
        internal static async Task<(HttpClient? client, string? token, string? refreshToken, string raw)> RestLoginAsync(
            string baseUrl, string user, string pass, bool verbose, CancellationToken ct)
        {
            var client = NewClient();
            try
            {
                using var body = new StringContent(
                    JsonSerializer.Serialize(new { username = user, password = pass }), Encoding.UTF8, "application/json");
                var resp = await client.PostAsync($"{baseUrl}/api/Authen/Login", body, ct).ConfigureAwait(false);
                if (verbose) LogResp(resp);
                var json = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                var access = ReadLoginResult(json, out var refresh, out var autoLogout, out var keys);
                if (verbose)
                {
                    Console.WriteLine($"  success keys: {string.Join(", ", keys)}");
                    Console.WriteLine($"  access token: {Mask(access)}");
                    Console.WriteLine($"  refreshToken: {Mask(refresh)}");
                    Console.WriteLine($"  autoLogout  : {autoLogout}");
                }
                if (!resp.IsSuccessStatusCode || string.IsNullOrWhiteSpace(access))
                {
                    client.Dispose();
                    return (null, null, null, json);
                }
                return (client, access, string.IsNullOrWhiteSpace(refresh) ? null : refresh, json);
            }
            catch
            {
                client.Dispose();
                throw;
            }
        }

        /// <summary>--probe-aq2 in REST mode: login once, print the envelope (masked), smoke-test getAppModule.</summary>
        private static async Task<int> RunRestProbeAsync(string baseUrl, AquadatFastCli.IniFile ini, CancellationToken ct)
        {
            var (user, pass) = ReadRestCreds(ini);
            Console.WriteLine("=== Aquadat2 login probe (REST /api/Authen/Login) ===");
            Console.WriteLine($"base    : {baseUrl}");
            Console.WriteLine($"ini     : {IniPath()}");
            Console.WriteLine($"username: {(string.IsNullOrWhiteSpace(user) ? "(not set)" : user)}");
            Console.WriteLine($"password: {Mask(pass)}");
            if (string.IsNullOrWhiteSpace(user) || string.IsNullOrWhiteSpace(pass))
            {
                Console.WriteLine($"Set [LOGIN] {IniKeyRestUser}/{IniKeyRestPass} in {IniPath()} or AQ2_REST_USER/AQ2_REST_PASS.");
                return 2;
            }

            HttpClient? client = null;
            try
            {
                Console.WriteLine();
                Console.WriteLine("[1] POST /api/Authen/Login");
                var (c, access, _, raw) = await RestLoginAsync(baseUrl, user, pass, verbose: true, ct).ConfigureAwait(false);
                client = c;
                if (client is null || string.IsNullOrWhiteSpace(access))
                {
                    Console.WriteLine("  ! login failed. Raw (trimmed):");
                    DumpSnippet(raw);
                    return 8;
                }

                Console.WriteLine();
                Console.WriteLine("[2] POST /api/Authen/getAppModule with Bearer token");
                using var moduleReq = new HttpRequestMessage(HttpMethod.Post, $"{baseUrl}/api/Authen/getAppModule")
                {
                    Content = new StringContent("{}", Encoding.UTF8, "application/json")
                };
                moduleReq.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", access);
                var moduleResp = await client.SendAsync(moduleReq, ct).ConfigureAwait(false);
                LogResp(moduleResp);

                Console.WriteLine();
                Console.WriteLine("=== DONE — REST login works. ===");
                return moduleResp.IsSuccessStatusCode ? 0 : 9;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"! probe failed: {ex.GetType().Name}: {ex.Message}");
                return 1;
            }
            finally
            {
                client?.Dispose();
            }
        }

        /// <summary>
        /// Length of the repeated-digit rotation password on aquadat2 (12 chars, e.g. 111111111111).
        /// The per-version brute-force lengths live in <see cref="AquadatProfile.BrutePatternLen"/>
        /// (V1=8, V2=12); this reads the V2 value (override AQ2_PATTERN_LEN). aquadat1 keeps 8 in
        /// AquadatFast.LoginToAPI.
        /// </summary>
        private static int DigitPatternLen => AquadatProfile.BrutePatternLen(AquadatVersion.V2);

        /// <summary>
        /// Closed MWA rotation set. When the stored password is an all-same-digit value of
        /// <see cref="DigitPatternLen"/> chars (e.g. 111111111111), candidates start at that digit
        /// and step +1 each, wrapping 9 -> 1:  1,2,3,4,5,6,7,8,9  — because the password rotates
        /// forward by one digit, so the next value after the current one is the most likely. For any
        /// other stored password (e.g. a real AD password), that value is tried first, then the full
        /// 1..9 run set. No open-ended guessing either way.
        /// </summary>
        private static List<string> BuildCandidates(string stored)
        {
            int len = DigitPatternLen;
            var list = new List<string>();
            if (IsDigitPattern(stored, out int d))
            {
                for (int k = 0; k < 9; k++)
                {
                    int digit = ((d - 1 + k) % 9) + 1; // d, d+1, ... wrap 9->1
                    list.Add(new string((char)('0' + digit), len));
                }
            }
            else
            {
                if (!string.IsNullOrWhiteSpace(stored)) list.Add(stored);
                for (int d2 = 1; d2 <= 9; d2++)
                {
                    var c = new string((char)('0' + d2), len);
                    if (!list.Contains(c)) list.Add(c);
                }
            }
            return list;
        }

        /// <summary>True if s is exactly <see cref="DigitPatternLen"/> identical digits 1..9; outputs that digit.</summary>
        private static bool IsDigitPattern(string? s, out int digit)
        {
            digit = 0;
            if (s is null || s.Length != DigitPatternLen) return false;
            char c0 = s[0];
            if (c0 < '1' || c0 > '9') return false;
            foreach (var ch in s) if (ch != c0) return false;
            digit = c0 - '0';
            return true;
        }

        /// <summary>
        /// One independent SAML login attempt on its own cookie jar:
        /// GET /api/Authen/Saml/login (303 -> ADFS) -> GET ADFS form -> POST credentials.
        /// Returns ok + the post-login HTML (the SAMLResponse page) when ADFS accepts.
        /// </summary>
        private static async Task<(bool ok, string html)> TrySamlLoginAsync(
            HttpClient http, string baseUrl, string user, string pass, CancellationToken ct)
        {
            // Step 1
            var startResp = await http.GetAsync($"{baseUrl}/api/Authen/Saml/login", ct).ConfigureAwait(false);
            LogResp(startResp);
            if (startResp.StatusCode != HttpStatusCode.SeeOther && startResp.StatusCode != HttpStatusCode.Found)
                return (false, "");
            var adfsUrl = startResp.Headers.Location?.ToString();
            if (string.IsNullOrWhiteSpace(adfsUrl)) return (false, "");

            // Step 2
            var formResp = await http.GetAsync(adfsUrl, ct).ConfigureAwait(false);
            LogResp(formResp);
            var formHtml = await formResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            if (!TryParseLoginForm(formHtml, adfsUrl, out var postUrl, out var fields))
            {
                Console.WriteLine("  ! could not find #loginForm.");
                return (false, "");
            }

            // Step 3 (single POST for this candidate)
            fields["UserName"] = user;
            fields["Password"] = pass;
            if (!fields.ContainsKey("AuthMethod")) fields["AuthMethod"] = "FormsAuthentication";

            using var form = new FormUrlEncodedContent(fields);
            var postResp = await http.PostAsync(postUrl, form, ct).ConfigureAwait(false);
            LogResp(postResp);
            var html = await postResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);

            // follow ADFS self-redirects (MSISAuth cookies) up to the SAMLResponse page
            var current = postResp;
            int guard = 0;
            while ((current.StatusCode == HttpStatusCode.Found || current.StatusCode == HttpStatusCode.SeeOther)
                   && current.Headers.Location != null && guard++ < 5)
            {
                var next = AbsUrl(current.Headers.Location.ToString(), adfsUrl);
                current = await http.GetAsync(next, ct).ConfigureAwait(false);
                LogResp(current);
                html = await current.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            }

            if (TryParseSamlResponseForm(html, out _, out _, out _)) return (true, html);
            if (LooksLikeAdfsError(html))
                Console.WriteLine($"  adfs error: {ExtractAdfsError(html)}");
            return (false, html);
        }

        private static void PersistIfChanged(AquadatFastCli.IniFile ini,
            string iniUser, string iniPass, string user, string pass)
        {
            if (string.Equals(user, iniUser, StringComparison.Ordinal) &&
                string.Equals(pass, iniPass, StringComparison.Ordinal))
                return;
            try
            {
                System.IO.Directory.CreateDirectory(System.IO.Path.GetDirectoryName(IniPath())!);
                ini.Write(IniSection, IniKeyUser, user);
                ini.Write(IniSection, IniKeyPass, pass);
                Console.WriteLine($"  working credentials differ from ini — updated {IniPath()}");
            }
            catch (Exception wex)
            {
                Console.WriteLine($"  ! could not write ini: {wex.Message}");
            }
        }

        private static HttpClient NewClient()
        {
            var handler = new HttpClientHandler
            {
                AllowAutoRedirect = false,
                UseCookies = true,
                CookieContainer = new CookieContainer(),
                AutomaticDecompression = DecompressionMethods.GZip | DecompressionMethods.Deflate
            };
            var http = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(60) };
            http.DefaultRequestHeaders.UserAgent.ParseAdd("Uroboros-aq2-probe/1.0");
            return http;
        }

        /// <summary>
        /// Attempts allowed by the engine/collector login (LoginWithRefreshAsync). SOP Pitfalls: aquadat2
        /// failures count toward AD lockout → login ONCE per round, with the stored password only.
        /// AQ2_MAX_TRIES raises it explicitly (e.g. to walk the rotation set); never above the candidates.
        /// The interactive --probe-aq2 keeps its own default (whole rotation set) for password discovery.
        /// </summary>
        internal static int EngineMaxTries(int candidateCount) =>
            Math.Max(1, Math.Min(candidateCount, ReadIntEnv("AQ2_MAX_TRIES", 1)));

        private static int ReadIntEnv(string name, int fallback)
        {
            var v = Environment.GetEnvironmentVariable(name);
            return int.TryParse(v, out var n) && n > 0 ? n : fallback;
        }

        // ---------- response logging ----------

        private static void LogResp(HttpResponseMessage r)
        {
            Console.WriteLine($"    {(int)r.StatusCode} {r.StatusCode} {r.RequestMessage?.RequestUri?.AbsolutePath}");
            if (r.Headers.Location != null)
                Console.WriteLine($"    location: {Trim(r.Headers.Location.ToString(), 100)}");
            foreach (var sc in SetCookieNames(r))
                Console.WriteLine($"    set-cookie: {sc} (value hidden)");
        }

        private static IEnumerable<string> SetCookieNames(HttpResponseMessage r)
        {
            if (!r.Headers.TryGetValues("Set-Cookie", out var vals)) yield break;
            foreach (var v in vals)
            {
                var eq = v.IndexOf('=');
                yield return eq > 0 ? v.Substring(0, eq) : v;
            }
        }

        private static string Trim(string s, int n) => s.Length <= n ? s : s.Substring(0, n) + "…";

        private static void DumpSnippet(string html)
        {
            var s = html.Length > 600 ? html.Substring(0, 600) : html;
            Console.WriteLine("    ---- snippet ----");
            Console.WriteLine("    " + s.Replace("\n", "\n    "));
            Console.WriteLine("    -----------------");
        }

        private static string AbsUrl(string url, string baseAbsolute)
        {
            if (Uri.TryCreate(url, UriKind.Absolute, out var abs)) return abs.ToString();
            var baseUri = new Uri(baseAbsolute, UriKind.Absolute);
            return new Uri(baseUri, url).ToString();
        }

        // ---------- form parsing ----------

        private static readonly Regex RxFormLogin = new(
            @"<form\b[^>]*\bid=[""']?loginForm[""']?[^>]*>", RegexOptions.IgnoreCase);
        private static readonly Regex RxAction = new(
            @"\baction=[""']([^""']+)[""']", RegexOptions.IgnoreCase);
        private static readonly Regex RxInput = new(
            @"<input\b[^>]*>", RegexOptions.IgnoreCase);
        private static readonly Regex RxAttr = new(
            @"\b(name|value|type)=[""']([^""']*)[""']", RegexOptions.IgnoreCase);

        private static bool TryParseLoginForm(string html, string pageUrl, out string postUrl,
            out Dictionary<string, string> fields)
        {
            postUrl = "";
            fields = new Dictionary<string, string>(StringComparer.Ordinal);

            var m = RxFormLogin.Match(html);
            if (!m.Success) return false;

            var actionM = RxAction.Match(m.Value);
            postUrl = AbsUrl(actionM.Success ? WebUtility.HtmlDecode(actionM.Groups[1].Value) : pageUrl, pageUrl);

            foreach (Match im in RxInput.Matches(html))
            {
                string? name = null, value = null, type = null;
                foreach (Match am in RxAttr.Matches(im.Value))
                {
                    var k = am.Groups[1].Value.ToLowerInvariant();
                    var v = WebUtility.HtmlDecode(am.Groups[2].Value);
                    if (k == "name") name = v;
                    else if (k == "value") value = v;
                    else if (k == "type") type = v;
                }
                if (string.IsNullOrEmpty(name)) continue;
                if (string.Equals(type, "submit", StringComparison.OrdinalIgnoreCase)) continue;
                if (!fields.ContainsKey(name)) fields[name] = value ?? "";
            }
            return true;
        }

        private static readonly Regex RxSamlResp = new(
            @"name=[""']SAMLResponse[""'][^>]*\bvalue=[""']([^""']+)[""']", RegexOptions.IgnoreCase);
        private static readonly Regex RxRelay = new(
            @"name=[""']RelayState[""'][^>]*\bvalue=[""']([^""']*)[""']", RegexOptions.IgnoreCase);
        private static readonly Regex RxAcsAction = new(
            @"<form\b[^>]*\baction=[""']([^""']*Acs[^""']*)[""']", RegexOptions.IgnoreCase);

        private static bool TryParseSamlResponseForm(string html, out string acsUrl,
            out string samlResponse, out string relayState)
        {
            acsUrl = ""; samlResponse = ""; relayState = "";
            var sm = RxSamlResp.Match(html);
            if (!sm.Success) return false;
            samlResponse = WebUtility.HtmlDecode(sm.Groups[1].Value);
            var rm = RxRelay.Match(html);
            relayState = rm.Success ? WebUtility.HtmlDecode(rm.Groups[1].Value) : "";
            var am = RxAcsAction.Match(html);
            acsUrl = am.Success ? WebUtility.HtmlDecode(am.Groups[1].Value) : "/Saml2/Acs";
            return true;
        }

        private static bool LooksLikeAdfsError(string html) =>
            RxFormLogin.IsMatch(html) && !RxSamlResp.IsMatch(html);

        private static string ExtractAdfsError(string html)
        {
            var m = Regex.Match(html, @"id=[""']errorText[""'][^>]*>([^<]*)<", RegexOptions.IgnoreCase);
            return m.Success ? m.Groups[1].Value.Trim() : "(no #errorText)";
        }

        private static readonly Regex RxBypassToken = new(
            @"adfs_bypasstoken[^""'<>\s]*[?&]token=([^""'&<>\s\\]+)", RegexOptions.IgnoreCase);
        private static readonly Regex RxAnyToken = new(
            @"[?&]token=([^""'&<>\s\\]+)", RegexOptions.IgnoreCase);

        /// <summary>Pull the one-time token out of a 200 ACS body (JS/meta client-side redirect).</summary>
        private static string? ExtractTokenFromBody(string body)
        {
            if (string.IsNullOrEmpty(body)) return null;
            var m = RxBypassToken.Match(body);
            if (m.Success) return WebUtility.HtmlDecode(Uri.UnescapeDataString(m.Groups[1].Value));
            m = RxAnyToken.Match(body);
            if (m.Success) return WebUtility.HtmlDecode(Uri.UnescapeDataString(m.Groups[1].Value));
            return null;
        }

        private static string? ExtractQueryParam(string? url, string key)
        {
            if (string.IsNullOrWhiteSpace(url)) return null;
            int q = url.IndexOf('?');
            if (q < 0) return null;
            foreach (var kv in url.Substring(q + 1).Split('&'))
            {
                var parts = kv.Split('=', 2);
                if (parts.Length == 2 && Uri.UnescapeDataString(parts[0]) == key)
                    return Uri.UnescapeDataString(parts[1]);
            }
            return null;
        }

        private static string ReadLoginResult(string json, out string refreshToken, out string autoLogout,
            out List<string> keys)
        {
            refreshToken = ""; autoLogout = ""; keys = new List<string>();
            try
            {
                using var doc = JsonDocument.Parse(json);
                var root = doc.RootElement;
                if (root.ValueKind != JsonValueKind.Object) return "";
                if (!root.TryGetProperty("data", out var data) || data.ValueKind != JsonValueKind.Object)
                    return "";
                foreach (var p in data.EnumerateObject()) keys.Add(p.Name);
                string Get(string name) =>
                    data.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String
                        ? v.GetString() ?? "" : "";
                refreshToken = Get("refreshToken");
                if (data.TryGetProperty("autoLogoutTime", out var al)) autoLogout = al.ToString();
                return Get("token");
            }
            catch
            {
                return "";
            }
        }
    }
}
