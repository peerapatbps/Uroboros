#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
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
    /// "Guess the dev" probe — tests hypotheses about where the old aquadat READ
    /// (<c>GET :12007/api/aquaDATService/Data?token&amp;plant_id&amp;stationtype_code&amp;begin_dt&amp;end_dt&amp;format</c>)
    /// went in aquadat2. See handoff/Aquadat2/05_read_hypotheses.md for the reasoning.
    ///
    ///   Uroboros.exe --probe-aq2-guess [plantId] [stationtypeCode] [yyyyMMdd]
    ///   env AQ2_GUESS_STEPS=R,H1,H4,H2,H3 (subset ok) · AQ2_GUESS_OUT=<results dir> · AQ2_GUESS_ROUTE=<extra H3 route>
    ///   Field kit with one .cmd per step: handoff/Aquadat2/kit/
    ///   (defaults: 2  RWS  yesterday)   env AQ2_GUESS_DELAY_MS (default 300)
    ///
    /// Groups (all READ-ONLY; one AD login for the whole run):
    ///   R  recon     — SPA index + JS bundles → every "/api/&lt;Ctrl&gt;/&lt;Action&gt;" string; swagger docs
    ///   H1 lift      — the old path /api/aquaDATService/Data under each service prefix, GET,
    ///                  token as Bearer vs ?token=JWT vs both
    ///   H2 rest      — POST /api/Trans/&lt;read sibling of PTransJsonUpdate&gt; (existence via empty body)
    ///   H3 bodies    — for every route H2/R found alive: snake_case / camelCase / SPA-grid bodies
    ///   H4 enroll    — does /api/aquaDATService/Enroll still exist? (GET only → 405 = exists; NO creds sent)
    ///
    /// Route-existence oracle (ASP.NET Core): 404 = no route; 405 = route exists, wrong verb;
    /// 400/415 = route exists, body rejected (RFC9110 'errors' names the expected fields!);
    /// 401/403 = route exists, auth scheme wrong; 200 = hit.
    ///
    /// SAFETY: any action name matching <see cref="MutatingVerb"/> is never called.
    /// Raw responses go to media/aq2_guess/&lt;timestamp&gt;/ for offline reading.
    /// </summary>
    public static class Aquadat2ReadGuessProbe
    {
        private static readonly Regex MutatingVerb = new(
            @"(Update|Insert|Delete|Del\b|Save|Add|Edit|Remove|Import|Approve|Upload|Send|Create|Set[A-Z]|Clear|Reset|Lock|Unlock|Cancel|Submit|Move|Copy|Gen(?!Rawdata)|Calc|Run|Exec|Sync|Write|Post[A-Z])",
            RegexOptions.Compiled);

        private static readonly string[] Prefixes = { "", "/apibackend", "/apidata", "/aquadatdata" };

        // Read siblings of PTransJsonUpdate, ordered by how likely a "minimal edit" dev would name them.
        private static readonly string[] TransReadGuesses =
        {
            "PTransJsonList", "PTransJsonData", "PTransJsonGet", "PTransJsonSelect", "PTransJsonRead",
            "PTransJsonQuery", "PTransJson", "PTransList", "PTransData", "PTransDataList", "PTransGet",
            "PTransDatavalueList", "PTransDataValues", "PTransValueList", "PTransExport", "PTransJsonExport",
            "Data", "GetData", "TransactionData", "GetTransactionDatavalues",
        };

        private sealed record Hit(string Group, string Method, string Url, string Auth, string Body,
                                  int Status, int Len, string Hint);

        private static readonly List<Hit> Hits = new();
        private static string OutDir = "";
        private static string Root = "";

        private static void SaveState(string name, IEnumerable<string> lines) =>
            File.WriteAllLines(Path.Combine(Root, name), lines);

        private static List<string> LoadState(string name)
        {
            var f = Path.Combine(Root, name);
            return File.Exists(f) ? File.ReadAllLines(f).Where(l => l.Length > 0).ToList() : new List<string>();
        }
        private static int Seq;
        private static int DelayMs = 300;

        public static async Task<int> RunAsync(CancellationToken ct = default)
        {
            CalendarGuard.Ensure(_ => { });
            var args = Environment.GetCommandLineArgs().SkipWhile(a => !a.Equals("--probe-aq2-guess", StringComparison.OrdinalIgnoreCase)).Skip(1).ToArray();
            var plantId = args.Length > 0 ? int.Parse(args[0], CultureInfo.InvariantCulture) : 2;
            var stType = args.Length > 1 ? args[1] : "RWS";
            var day = args.Length > 2
                ? DateTime.ParseExact(args[2], "yyyyMMdd", CultureInfo.InvariantCulture)
                : DateTime.Today.AddDays(-1);
            if (int.TryParse(Environment.GetEnvironmentVariable("AQ2_GUESS_DELAY_MS"), out var d)) DelayMs = d;

            // Steps to run (env AQ2_GUESS_STEPS, e.g. "R" or "H1,H4"); default = all.
            var steps = new HashSet<string>(
                (Environment.GetEnvironmentVariable("AQ2_GUESS_STEPS") ?? "R,H1,H4,H2,H3")
                    .Split(new[] { ',', ';', ' ' }, StringSplitOptions.RemoveEmptyEntries)
                    .Select(x => x.Trim().ToUpperInvariant()));
            bool Run(string step) => steps.Contains(step);

            // Root for results (env AQ2_GUESS_OUT; default <exe>/media/aq2_guess). State shared between
            // separate step runs (bundle routes, alive routes) lives directly in the root.
            Root = Environment.GetEnvironmentVariable("AQ2_GUESS_OUT") is { Length: > 0 } o
                ? Path.GetFullPath(o)
                : Path.Combine(AppContext.BaseDirectory, "media", "aq2_guess");
            OutDir = Path.Combine(Root,
                DateTime.Now.ToString("yyyyMMdd_HHmmss", CultureInfo.InvariantCulture) + "_" + string.Join("-", steps.OrderBy(x => x)));
            Directory.CreateDirectory(OutDir);

            Console.WriteLine("=== Aquadat2 READ guess probe (read-only) ===");
            Console.WriteLine($"steps={string.Join(",", steps)} plant={plantId} stationtype={stType} day={day:yyyy-MM-dd}");
            Console.WriteLine($"out={OutDir}");

            Aquadat2Session? opened;
            try { opened = await Aquadat2Session.OpenAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false); }
            catch (Exception ex) { Console.WriteLine("! login error: " + ex.GetType().Name + ": " + ex.Message); opened = null; }
            using var s = opened;
            if (s is null) { Console.WriteLine("! login failed — stop (AD lockout guard: not retrying)."); return 2; }
            Console.WriteLine("[*] login OK");

            var jwt = s.AccessToken;
            var begin = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            var end = day.AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

            // ---------------- R: recon ----------------
            List<string> discovered;
            if (Run("R"))
            {
                discovered = await ReconBundleAsync(s, ct).ConfigureAwait(false);
                foreach (var p in Prefixes.Where(p => p != ""))
                    foreach (var sw in new[] { "/swagger/v1/swagger.json", "/swagger/index.html", "/swagger", "/api-docs" })
                        await SendAsync(s, "R", HttpMethod.Get, s.BaseUrl + p + sw, "bearer", null, ct).ConfigureAwait(false);
            }
            else
            {
                discovered = LoadState("routes_from_bundle.txt").Where(r => !MutatingVerb.IsMatch(r.Split('/').Last())).ToList();
            }

            // ---------------- H1: pure lift of old GET Data ----------------
            if (Run("H1")) {
            var qs = $"plant_id={plantId}&stationtype_code={Uri.EscapeDataString(stType)}&begin_dt={begin}&end_dt={end}&format=json";
            foreach (var p in Prefixes)
            {
                var url = $"{s.BaseUrl}{p}/api/aquaDATService/Data?{qs}";
                await SendAsync(s, "H1", HttpMethod.Get, url, "bearer", null, ct).ConfigureAwait(false);
                await SendAsync(s, "H1", HttpMethod.Get, url + "&token=" + Uri.EscapeDataString(jwt), "query", null, ct).ConfigureAwait(false);
                await SendAsync(s, "H1", HttpMethod.Get, url + "&token=" + Uri.EscapeDataString(jwt), "both", null, ct).ConfigureAwait(false);
            }
            }

            // ---------------- H4: legacy Enroll route still there? (GET only, no creds) ----------------
            if (Run("H4"))
            foreach (var p in Prefixes)
                await SendAsync(s, "H4", HttpMethod.Get, $"{s.BaseUrl}{p}/api/aquaDATService/Enroll", "none", null, ct).ConfigureAwait(false);

            // ---------------- H2: REST read sibling of PTransJsonUpdate ----------------
            var alive = new List<string>();
            if (Run("H2"))
            {
            foreach (var p in new[] { "/apibackend", "/apidata" })
                foreach (var a in TransReadGuesses)
                {
                    var url = $"{s.BaseUrl}{p}/api/Trans/{a}";
                    var h = await SendAsync(s, "H2", HttpMethod.Post, url, "bearer", "{}", ct).ConfigureAwait(false);
                    if (h is { Status: not 404 and not 0 }) alive.Add(url);
                }

            // Bundle-discovered read-looking routes (Trans / Data / Report / Export controllers).
            foreach (var path in discovered.Where(x => Regex.IsMatch(x, @"/api/(Trans|AqdData\w*|Report\w*|Data\w*|Dashboard\w*)/", RegexOptions.IgnoreCase)))
                foreach (var p in new[] { "/apibackend", "/apidata" })
                {
                    var url = s.BaseUrl + p + path;
                    if (alive.Contains(url)) continue;
                    var h = await SendAsync(s, "H2", HttpMethod.Post, url, "bearer", "{}", ct).ConfigureAwait(false);
                    if (h is { Status: not 404 and not 0 }) alive.Add(url);
                }
            SaveState("alive_routes.txt", alive.Distinct().Select(u => new Uri(u).AbsolutePath));
            Console.WriteLine($"[H2] {alive.Distinct().Count()} live route(s) saved → {Path.Combine(Root, "alive_routes.txt")}");
            }

            // ---------------- H3: body-shape hypotheses on live routes ----------------
            var dtS = $"{begin} 00:00"; var dtE = $"{end} 00:00";
            var bodies = new (string name, object body)[]
            {
                ("snake", new { plant_id = plantId, stationtype_code = stType, begin_dt = begin, end_dt = end, format = "json" }),
                ("camel", new { plantId, stationTypeCode = stType, beginDt = begin, endDt = end }),
                ("write-mirror", new { apiPlantId = plantId, trans_type = stType.ToLowerInvariant(), date = begin + "T00:00:00", dateEnd = end + "T00:00:00" }),
                ("spa-grid", new { gridCriteria = new { page = 1, pageSize = 50 }, keyword = "", plantId, stationId = 0,
                                   transType = stType.ToLowerInvariant(), datetimeStart = dtS, datetimeEnd = dtE }),
            };
            if (Run("H3"))
            {
                if (!Run("H2"))
                    alive.AddRange(LoadState("alive_routes.txt").Select(path => s.BaseUrl + path));
                // Manual extra route(s), e.g. a name spotted in DevTools: AQ2_GUESS_ROUTE=/apibackend/api/Trans/Xxx
                foreach (var r in (Environment.GetEnvironmentVariable("AQ2_GUESS_ROUTE") ?? "")
                             .Split(new[] { ',', ';', ' ' }, StringSplitOptions.RemoveEmptyEntries))
                    alive.Add(s.BaseUrl + (r.StartsWith('/') ? r : "/" + r));
                if (alive.Count == 0) Console.WriteLine("[H3] no live routes (run step H2 first, or set AQ2_GUESS_ROUTE).");
            foreach (var url in alive.Distinct())
                foreach (var (name, body) in bodies)
                    await SendAsync(s, "H3:" + name, HttpMethod.Post, url, "bearer", JsonSerializer.Serialize(body), ct).ConfigureAwait(false);
            }

            // ---------------- X: explicit requests from a file ----------------
            // AQ2_GUESS_REQS = file with lines "<route> <json>" ('#' = comment). Route is relative to the
            // host, e.g. /apibackend/api/Mis/PMisStationList {"plantIds":[2]}
            if (Run("X"))
            {
                var f = Environment.GetEnvironmentVariable("AQ2_GUESS_REQS");
                if (string.IsNullOrWhiteSpace(f) || !File.Exists(f)) Console.WriteLine("[X] AQ2_GUESS_REQS file not found: " + f);
                else
                    foreach (var line in File.ReadAllLines(f).Select(l => l.Trim()).Where(l => l.Length > 0 && !l.StartsWith('#')))
                    {
                        // "GET <route?query>" = bearer GET (no body); anything else = POST <route> <json>
                        if (line.StartsWith("GET ", StringComparison.OrdinalIgnoreCase))
                        {
                            await SendAsync(s, "X", HttpMethod.Get, s.BaseUrl + line[4..].Trim(), "bearer", null, ct).ConfigureAwait(false);
                            continue;
                        }
                        var sp = line.IndexOf(' ');
                        var route = sp < 0 ? line : line[..sp];
                        var json = sp < 0 ? "{}" : line[(sp + 1)..].Trim();
                        await SendAsync(s, "X", HttpMethod.Post, s.BaseUrl + route, "bearer", json, ct).ConfigureAwait(false);
                    }
            }

            // ---------------- report ----------------
            var sb = new StringBuilder();
            sb.AppendLine("group\tmethod\tstatus\tlen\tauth\turl\thint");
            foreach (var h in Hits) sb.AppendLine($"{h.Group}\t{h.Method}\t{h.Status}\t{h.Len}\t{h.Auth}\t{Mask(h.Url)}\t{h.Hint}");
            File.WriteAllText(Path.Combine(OutDir, "summary.tsv"), sb.ToString());

            Console.WriteLine();
            Console.WriteLine("=== interesting (status != 404) ===");
            foreach (var h in Hits.Where(h => h.Status != 404))
                Console.WriteLine($"[{h.Group,-14}] {h.Status,3} {h.Method,-4} {Mask(h.Url)}  {h.Hint}");
            Console.WriteLine($"\n{Hits.Count} requests · {Hits.Count(h => h.Status == 200)} × 200 · details in {OutDir}");
            return 0;
        }

        // ---------------------------------------------------------------------
        private static async Task<List<string>> ReconBundleAsync(Aquadat2Session s, CancellationToken ct)
        {
            var found = new SortedSet<string>(StringComparer.Ordinal);
            try
            {
                var html = await s.Http.GetStringAsync(s.BaseUrl + "/", ct).ConfigureAwait(false);
                var scripts = Regex.Matches(html, "src=\"(/[^\"]+\\.js)\"").Select(m => m.Groups[1].Value).ToList();
                var queue = new Queue<string>(scripts);
                var seen = new HashSet<string>(scripts);
                var all = new StringBuilder();
                while (queue.Count > 0 && seen.Count < 2000)
                {
                    var js = queue.Dequeue();
                    string text;
                    try { text = await s.Http.GetStringAsync(s.BaseUrl + js, ct).ConfigureAwait(false); }
                    catch { continue; }
                    all.AppendLine("// ==== " + js).AppendLine(text);
                    // Vite lazy chunks: "assets/xxx.js" / "./xxx.js"
                    foreach (Match m in Regex.Matches(text, "[\"'`](?:\\./|/?assets/)([\\w.\\-]+\\.js)[\"'`]"))
                    {
                        var chunk = "/assets/" + m.Groups[1].Value;
                        if (seen.Add(chunk)) queue.Enqueue(chunk);
                    }
                    foreach (Match m in Regex.Matches(text, @"/api/[A-Za-z0-9_]+/[A-Za-z0-9_]+"))
                        found.Add(m.Value);
                }
                File.WriteAllText(Path.Combine(OutDir, "bundle.js.txt"), all.ToString());
                File.WriteAllLines(Path.Combine(OutDir, "routes_from_bundle.txt"), found);
                SaveState("routes_from_bundle.txt", found);
                Console.WriteLine($"[R] bundle: {seen.Count} js files, {found.Count} distinct /api/<Ctrl>/<Action> strings → routes_from_bundle.txt");
                foreach (var r in found.Where(r => r.Contains("/Trans/", StringComparison.OrdinalIgnoreCase) || r.Contains("aquaDAT", StringComparison.OrdinalIgnoreCase)))
                    Console.WriteLine("    " + r);
            }
            catch (Exception ex) { Console.WriteLine("[R] bundle recon failed: " + ex.Message); }
            return found.Where(r => !MutatingVerb.IsMatch(r.Split('/').Last())).ToList();
        }

        private static async Task<Hit?> SendAsync(Aquadat2Session s, string group, HttpMethod method, string url,
                                                  string auth, string? json, CancellationToken ct)
        {
            var action = new Uri(url).AbsolutePath.Split('/').Last();
            if (MutatingVerb.IsMatch(action)) { Console.WriteLine($"[skip] mutating-looking: {action}"); return null; }

            using var req = new HttpRequestMessage(method, url);
            // "bearer"/"both" go through the session client (default Bearer header);
            // "query"/"none" go through a bare client so no Authorization header is sent.
            if (json is not null) req.Content = new StringContent(json, Encoding.UTF8, "application/json");

            int status; string body; string ctype = "";
            try
            {
                using var resp = await SendRawAsync(s, req, auth, ct).ConfigureAwait(false);
                status = (int)resp.StatusCode;
                ctype = resp.Content.Headers.ContentType?.MediaType ?? "";
                body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex) { status = 0; body = ex.GetType().Name + ": " + ex.Message; }

            var hint = Hint(status, ctype, body);
            var h = new Hit(group, method.Method, url, auth, json ?? "", status, body.Length, hint);
            Hits.Add(h);
            var file = Path.Combine(OutDir, $"{++Seq:000}_{group.Replace(':', '_')}_{status}.txt");
            File.WriteAllText(file, $"{method} {Mask(url)}\nauth={auth}\nbody={json}\n\n--- {status} {ctype}\n{body}");
            if (status != 404) Console.WriteLine($"  [{group}] {status} {method} {Mask(url)}  {hint}");
            if (DelayMs > 0) await Task.Delay(DelayMs, ct).ConfigureAwait(false);
            return h;
        }

        /// <summary>Sends without the session's default Bearer when the hypothesis says "no header".</summary>
        private static Task<HttpResponseMessage> SendRawAsync(Aquadat2Session s, HttpRequestMessage req, string auth, CancellationToken ct)
        {
            if (auth is "bearer" or "both") return s.Http.SendAsync(req, ct);
            // HttpClient.DefaultRequestHeaders always applies — use a bare client for header-less hypotheses.
            return Bare.SendAsync(req, ct);
        }

        private static readonly HttpClient Bare = new(new HttpClientHandler
        {
            AutomaticDecompression = DecompressionMethods.GZip | DecompressionMethods.Deflate,
            UseCookies = false,
        }) { Timeout = TimeSpan.FromSeconds(60) };

        private static string Hint(int status, string ctype, string body)
        {
            var b = body.Length > 400 ? body[..400] : body;
            b = b.Replace('\n', ' ').Replace('\r', ' ');
            return status switch
            {
                0 => "network: " + b,
                404 => "no route",
                405 => "ROUTE EXISTS (wrong verb)",
                400 or 415 => "ROUTE EXISTS, body rejected → " + ExtractFieldErrors(body),
                401 or 403 => "ROUTE EXISTS, auth rejected",
                200 => $"HIT {ctype} " + Shape(body),
                _ => b,
            };
        }

        private static string ExtractFieldErrors(string body)
        {
            try
            {
                using var doc = JsonDocument.Parse(body);
                if (doc.RootElement.TryGetProperty("errors", out var e) && e.ValueKind == JsonValueKind.Object)
                    return "fields: " + string.Join(", ", e.EnumerateObject().Select(p => p.Name));
            }
            catch { }
            return body.Length > 200 ? body[..200] : body;
        }

        private static string Shape(string body)
        {
            try
            {
                using var doc = JsonDocument.Parse(body);
                var r = doc.RootElement;
                if (r.ValueKind == JsonValueKind.Array)
                    return $"array[{r.GetArrayLength()}] keys0={Keys(r.EnumerateArray().FirstOrDefault())}";
                if (r.ValueKind == JsonValueKind.Object)
                {
                    var top = string.Join(",", r.EnumerateObject().Select(p => p.Name));
                    foreach (var k in new[] { "items", "data", "results" })
                        if (r.TryGetProperty(k, out var a) && a.ValueKind == JsonValueKind.Array)
                            return $"{{{top}}} {k}[{a.GetArrayLength()}] keys0={Keys(a.EnumerateArray().FirstOrDefault())}";
                    return "{" + top + "}";
                }
            }
            catch { }
            var first = body.Split('\n').FirstOrDefault() ?? "";
            return "non-json: " + (first.Length > 160 ? first[..160] : first);
        }

        private static string Keys(JsonElement el) =>
            el.ValueKind == JsonValueKind.Object ? string.Join(",", el.EnumerateObject().Select(p => p.Name)) : "-";

        private static string Mask(string url) => Regex.Replace(url, "token=[^&]+", "token=***");
    }
}
