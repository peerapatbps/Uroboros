#nullable enable
using System;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    /// <summary>
    /// Aquadat2 transaction-WRITE probe — POSTs the SPA's PTransJsonUpdate payload so we can
    /// compare the new REST write against the old aquadat GraphQL write (AquadatFast.WritePendingToAquadatAsync).
    ///
    ///   Uroboros.exe --probe-aq2-trans          (dry preview: login, decode JWT, show payload — DOES NOT send)
    ///   Uroboros.exe --probe-aq2-trans --send   (actually POSTs to PROD — this MUTATES a data point)
    ///
    /// Endpoint (AQDGEN service, prefix /apibackend):
    ///   POST /apibackend/api/Trans/PTransJsonUpdate   Authorization: Bearer &lt;JWT&gt;   application/json
    /// Captured payload (user, 2026-11-20):
    ///   {"transUpdateItems":[{"date":"2026-11-20T11:32:07","time":"08:00","value":"3",
    ///     "configparam_id":1,"trans_type":"rws","flag_value":"0"}],"apiPlantId":0}
    /// </summary>
    public static class Aquadat2TransProbe
    {
        private const string DefaultBase = "https://aquadat2.mwa.co.th";
        private const string ApiBackend = "/apibackend"; // VITE_API_AQDGEN
        private const string Route = "/api/Trans/PTransJsonUpdate";

        // The exact captured payload — sent verbatim ("same payload").
        private const string CapturedPayload =
            "{\"transUpdateItems\":[{\"date\":\"2026-11-20T11:32:07\",\"time\":\"08:00\"," +
            "\"value\":\"3\",\"configparam_id\":1,\"trans_type\":\"rws\",\"flag_value\":\"0\"}]," +
            "\"apiPlantId\":0}";

        public static async Task<int> RunAsync(CancellationToken ct = default)
        {
            Uroboros.CalendarGuard.Ensure(_ => { });

            var baseUrl = (Environment.GetEnvironmentVariable("AQ2_BASE") ?? DefaultBase).TrimEnd('/');
            bool send = Environment.GetCommandLineArgs()
                .Any(a => string.Equals(a, "--send", StringComparison.OrdinalIgnoreCase));

            Console.WriteLine("=== Aquadat2 TRANS-UPDATE probe ===");
            Console.WriteLine($"SP base : {baseUrl}");
            Console.WriteLine($"endpoint: POST {ApiBackend}{Route}");
            Console.WriteLine($"mode    : {(send ? "SEND (will MUTATE a PROD data point)" : "DRY PREVIEW (no POST)")}");
            Console.WriteLine("[*] logging in (ADFS SAML, one attempt set)…");

            HttpClient? client = null;
            try
            {
                string? token;
                (client, token) = await Aquadat2LoginProbe.LoginAsync(baseUrl, ct).ConfigureAwait(false);
                if (client is null || string.IsNullOrWhiteSpace(token))
                {
                    Console.WriteLine("! login failed — cannot probe. Check media/aquadat2.ini / AQ2_USER / AQ2_PASS.");
                    return 2;
                }
                Console.WriteLine("  login OK, bearer token acquired.\n");

                // ---- Decode & print the JWT (for the comparison) ----
                Console.WriteLine("[JWT] access token claims:");
                DumpJwt(token);

                // ---- Show the exact payload to be sent ----
                Console.WriteLine("\n[payload] (sent verbatim, 'same payload'):");
                Console.WriteLine("  " + Pretty(CapturedPayload));

                if (!send)
                {
                    Console.WriteLine("\n(dry preview — add --send to actually POST to PROD)");
                    return 0;
                }

                // ---- Actually POST ----
                Console.WriteLine($"\n[POST] {ApiBackend}{Route}");
                client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
                using var content = new StringContent(CapturedPayload, Encoding.UTF8, "application/json");
                using var resp = await client.PostAsync($"{baseUrl}{ApiBackend}{Route}", content, ct).ConfigureAwait(false);
                var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                Console.WriteLine($"  status: {(int)resp.StatusCode} {resp.StatusCode}  (len {body.Length})");
                Console.WriteLine("  response body:");
                Console.WriteLine("  " + Pretty(body));

                return resp.IsSuccessStatusCode ? 0 : 9;
            }
            catch (OperationCanceledException) { Console.WriteLine("! cancelled."); return 1; }
            catch (Exception ex) { Console.WriteLine($"! trans probe failed: {ex.GetType().Name}: {ex.Message}"); return 1; }
            finally { client?.Dispose(); }
        }

        /// <summary>Decode a JWT's header + payload (base64url) and print claims. Signature + secret-ish claims masked.</summary>
        private static void DumpJwt(string jwt)
        {
            var parts = jwt.Split('.');
            if (parts.Length < 2) { Console.WriteLine("  (not a JWT)"); return; }
            Console.WriteLine($"  header : {Pretty(B64Url(parts[0]))}");
            var payloadJson = B64Url(parts[1]);
            try
            {
                using var doc = JsonDocument.Parse(payloadJson);
                foreach (var p in doc.RootElement.EnumerateObject())
                {
                    var val = p.Value.ToString();
                    // mask the embedded refresh token; show lifetimes as readable UTC
                    if (p.Name.Equals("RefreshToken", StringComparison.OrdinalIgnoreCase))
                        val = Mask(val);
                    else if (p.Name is "nbf" or "exp" or "iat" && long.TryParse(val, out var unix))
                        val = $"{val}  ({DateTimeOffset.FromUnixTimeSeconds(unix).UtcDateTime:yyyy-MM-dd HH:mm:ss} UTC)";
                    Console.WriteLine($"    {p.Name} = {val}");
                }
                if (doc.RootElement.TryGetProperty("exp", out var e) && doc.RootElement.TryGetProperty("nbf", out var n)
                    && e.TryGetInt64(out var el) && n.TryGetInt64(out var nl))
                    Console.WriteLine($"    (ttl = {(el - nl) / 60} min)");
            }
            catch { Console.WriteLine($"  payload: {payloadJson}"); }
            Console.WriteLine("  signature: (hidden)");
        }

        private static string B64Url(string s)
        {
            s = s.Replace('-', '+').Replace('_', '/');
            switch (s.Length % 4) { case 2: s += "=="; break; case 3: s += "="; break; }
            try { return Encoding.UTF8.GetString(Convert.FromBase64String(s)); } catch { return "(decode failed)"; }
        }

        private static string Pretty(string json)
        {
            try
            {
                using var doc = JsonDocument.Parse(json);
                return JsonSerializer.Serialize(doc.RootElement, new JsonSerializerOptions { WriteIndented = true })
                    .Replace("\n", "\n  ");
            }
            catch { return json; }
        }

        private static string Mask(string s) =>
            string.IsNullOrEmpty(s) ? "(empty)" :
            s.Length <= 8 ? new string('*', s.Length) : s.Substring(0, 4) + "…" + $"(len {s.Length})";
    }
}
