#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    /// <summary>
    /// aquadat2 transaction READ — port of the old <c>GET :12007/api/aquaDATService/Data</c>
    /// (AquadatFast.FetchAPIData) following SOP_Aquadat2_Read_Write_Remark.docx §2 "การเรียกอ่านข้อมูล":
    ///
    ///   2.1 POST /apibackend/api/Mis/PMisStationList           {"plantIds":[plantId]}
    ///   2.2 POST /apibackend/api/Trans/PTransRemPatternList    {"stationId":s,"patternId":0}
    ///       → keep patterns whose transType ∈ wanted stationtype_codes and isFormula == false
    ///   2.3 POST /apibackend/api/Trans/PTransGetNestedheadersPattern
    ///       {"patternId":"20","transDate":"yyyy-MM-dd","dayshiftId":"0","shapeId":"","includeDatasPattern":true}
    ///       → data[0].datasPattern[0].varData (JSON text of rows, usually without the outer [ ])
    ///
    /// Output rows have exactly the old Data-API shape
    ///   { trans_type (UPPER), configparam_id, plant_id, trans_dtm (yyyy-MM-dd), trans_time (HH:mm), trans_value }
    /// so AquadatFast's pivot / 24:00 policy / DB upsert run unchanged.
    ///
    /// SOP rules honoured:
    ///   • every response checked for HTTP 2xx AND success == true (HTTP 200 alone is not enough)
    ///   • request dates are Gregorian (InvariantCulture) even on a Thai-calendar machine
    ///   • 00:00 cell with className "yesterday" = previous day's 24:00 → never emitted as today's 00:00
    ///     (it is re-labelled as (day-1, 24:00) only when day-1 is not itself fetched, so no duplicate)
    ///   • empty cells dropped; duplicates across patterns removed by (day, _id, _time)
    ///   • calls are spaced (AQ2_READ_DELAY_MS, default 150 ms) and patterns that carry none of the
    ///     needed configparam_ids are skipped (learned from the pattern's columns, cached per process)
    /// </summary>
    public static class Aquadat2TransReader
    {
        public const string RouteStationList = "/api/Mis/PMisStationList";
        public const string RoutePatternList = "/api/Trans/PTransRemPatternList";
        public const string RouteNested      = "/api/Trans/PTransGetNestedheadersPattern";

        /// <summary>Old plant text → plant_id (SOP §2: BK 1, MS 2, SS1 3, SS2 4, SS3 5, SS4 6, TB 7, WQ 8, SS 12).</summary>
        public static readonly IReadOnlyDictionary<string, int> PlantIdByCode =
            new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["BK"] = 1, ["MS"] = 2, ["SS1"] = 3, ["SS2"] = 4, ["SS3"] = 5,
                ["SS4"] = 6, ["TB"] = 7, ["WQ"] = 8, ["SS"] = 12,
            };

        /// <summary>
        /// True when the engine is on aquadat2. Now driven by the single <see cref="AquadatProfile"/>
        /// switch (admin API / AQUADAT_VERSION), which still honours legacy AQ2_READ=1 as V2.
        /// </summary>
        public static bool Enabled => AquadatProfile.UsesV2;

        // diagnostics: AQ2_READ_DIAG=1 lists every pattern; AQ2_READ_FORMULA=1 also reads formula patterns
        private static bool DiagPatterns => Environment.GetEnvironmentVariable("AQ2_READ_DIAG") == "1";
        private static bool IncludeFormula => Environment.GetEnvironmentVariable("AQ2_READ_FORMULA") == "1";

        public sealed record PatternInfo(int PatternId, string PatternName, string TransType, int StationId, bool IsFormula);

        // patternId → configparam ids seen in its columns/cells (process lifetime; pattern layouts are static).
        // Re-learned after PatternCacheTtl so a pattern that gains a configparam is picked up again.
        private static readonly ConcurrentDictionary<int, (HashSet<string> Cfg, DateTime AtUtc)> PatternCfgCache = new();
        private static readonly TimeSpan PatternCacheTtl = TimeSpan.FromHours(6);

        private static readonly Regex ColumnCfgRx = new("\"configparam_id\"\\s*:\\s*\"?(?<id>\\d+)", RegexOptions.Compiled);

        // ------------------------------------------------------------------------------------------
        // Pure parsing (unit-tested)
        // ------------------------------------------------------------------------------------------

        /// <summary>
        /// Parse the envelope {data, success, message, messageCode}. Throws unless success == true.
        /// Returns a clone of <c>data</c> (caller owns it).
        /// </summary>
        internal static JsonElement ParseEnvelope(string route, int httpStatus, string body)
        {
            if (httpStatus is < 200 or >= 300)
                throw new InvalidOperationException($"aquadat2 {route} HTTP {httpStatus}: {Trim(body, 300)}");

            JsonDocument doc;
            try { doc = JsonDocument.Parse(body); }
            catch (Exception ex) { throw new InvalidOperationException($"aquadat2 {route}: non-JSON response ({ex.Message}): {Trim(body, 200)}"); }

            using (doc)
            {
                var root = doc.RootElement;
                if (root.ValueKind != JsonValueKind.Object ||
                    !root.TryGetProperty("success", out var s) || s.ValueKind != JsonValueKind.True)
                {
                    var msg = root.ValueKind == JsonValueKind.Object && root.TryGetProperty("message", out var m) ? m.ToString() : "";
                    var mc = root.ValueKind == JsonValueKind.Object && root.TryGetProperty("messageCode", out var c) ? c.ToString() : "";
                    throw new InvalidOperationException($"aquadat2 {route}: success!=true (messageCode={mc}, message={msg})");
                }
                return root.TryGetProperty("data", out var d) ? d.Clone() : default;
            }
        }

        /// <summary>Patterns from a PTransRemPatternList <c>data</c> array.</summary>
        internal static List<PatternInfo> ParsePatterns(JsonElement data)
        {
            var list = new List<PatternInfo>();
            if (data.ValueKind != JsonValueKind.Array) return list;
            foreach (var p in data.EnumerateArray())
            {
                if (p.ValueKind != JsonValueKind.Object) continue;
                var id = Int(p, "patternId");
                if (id <= 0) continue;
                list.Add(new PatternInfo(
                    id,
                    Str(p, "patternName"),
                    Str(p, "transType").Trim().ToUpperInvariant(),
                    Int(p, "stationId"),
                    p.TryGetProperty("isFormula", out var f) && f.ValueKind == JsonValueKind.True));
            }
            return list;
        }

        /// <summary>
        /// Some patterns come back with an empty transType (seen live: every QWS lab pattern on station 20,
        /// the DPS daily-report pattern on station 19). Give them the station's dominant non-empty type so
        /// they are not silently dropped by the stationtype filter. Patterns that already have a type keep it.
        /// </summary>
        internal static List<PatternInfo> InheritStationType(IReadOnlyList<PatternInfo> stationPatterns)
        {
            var dominant = stationPatterns.Where(p => p.TransType.Length > 0)
                .GroupBy(p => p.TransType).OrderByDescending(g => g.Count()).ThenBy(g => g.Key, StringComparer.Ordinal)
                .Select(g => g.Key).FirstOrDefault() ?? "";
            return stationPatterns.Select(p => p.TransType.Length > 0 || dominant.Length == 0 ? p : p with { TransType = dominant }).ToList();
        }

        /// <summary>
        /// varData is the JSON text of the grid rows. The SOP notes it comes WITHOUT the outer brackets
        /// ("[{..},{..}], [{..}]"), so wrap it in [ ] unless it already is an array of arrays.
        /// </summary>
        internal static JsonDocument ParseVarDataGrid(string varData)
        {
            var t = (varData ?? "").Trim();
            if (t.Length == 0) return JsonDocument.Parse("[]");
            if (t.StartsWith("[[", StringComparison.Ordinal) || t.StartsWith("[ [", StringComparison.Ordinal))
            {
                try { return JsonDocument.Parse(t); } catch { /* fall through to wrapped form */ }
            }
            return JsonDocument.Parse("[" + t + "]");
        }

        /// <summary>
        /// Flatten one pattern×day grid into old-shape rows and record which configparam ids it carries.
        /// </summary>
        /// <param name="day">The requested transDate.</param>
        /// <param name="emitYesterdayAs2400">When true, the 00:00 "yesterday" cell is emitted as (day-1, 24:00)
        /// — used only when day-1 is not fetched itself. When false it is dropped (SOP default).</param>
        internal static List<Dictionary<string, object?>> FlattenGrid(
            string varData, DateTime day, string transTypeUpper, int plantId,
            bool emitYesterdayAs2400, HashSet<string>? cfgSeen = null)
        {
            var rows = new List<Dictionary<string, object?>>();
            var dayStr = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            var prevStr = day.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

            using var grid = ParseVarDataGrid(varData);
            foreach (var row in grid.RootElement.EnumerateArray())
            {
                if (row.ValueKind != JsonValueKind.Array) continue;
                foreach (var c in row.EnumerateArray())
                {
                    if (c.ValueKind != JsonValueKind.Object) continue;
                    if (!c.TryGetProperty("_id", out var idEl)) continue;        // time column has no _id
                    var cfg = idEl.ValueKind == JsonValueKind.Number ? idEl.GetRawText() : (idEl.GetString() ?? "");
                    cfg = cfg.Trim();
                    if (cfg.Length == 0 || !cfg.All(char.IsDigit)) continue;
                    cfgSeen?.Add(cfg);

                    var value = c.TryGetProperty("value", out var v) ? (v.ValueKind == JsonValueKind.String ? v.GetString() : v.ToString()) ?? "" : "";
                    value = value.Trim();
                    if (value.Length == 0) continue;                              // not entered yet

                    var time = NormalizeTime(Str(c, "_time"));
                    if (time.Length == 0) continue;

                    var dtm = dayStr;
                    if (string.Equals(Str(c, "className"), "yesterday", StringComparison.OrdinalIgnoreCase))
                    {
                        // previous day's 24:00 carried into this grid's 00:00 row
                        if (!emitYesterdayAs2400 || time != "00:00") continue;
                        dtm = prevStr;
                        time = "24:00";
                    }

                    rows.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["trans_type"] = transTypeUpper,
                        ["configparam_id"] = cfg,
                        ["plant_id"] = plantId.ToString(CultureInfo.InvariantCulture),
                        ["trans_dtm"] = dtm,
                        ["trans_time"] = time,
                        ["trans_value"] = value,
                    });
                }
            }
            return rows;
        }

        /// <summary>configparam ids declared in a pattern's <c>columns</c> text (present even when cells are empty).</summary>
        internal static void CollectColumnCfgIds(string? columns, HashSet<string> into)
        {
            if (string.IsNullOrEmpty(columns)) return;
            foreach (Match m in ColumnCfgRx.Matches(columns)) into.Add(m.Groups["id"].Value);
        }

        /// <summary>Remove duplicates by (trans_dtm, configparam_id, trans_time); first occurrence wins.</summary>
        internal static List<Dictionary<string, object?>> Dedup(IEnumerable<Dictionary<string, object?>> rows)
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            var outList = new List<Dictionary<string, object?>>();
            foreach (var r in rows)
            {
                var k = $"{r["trans_dtm"]}|{r["configparam_id"]}|{r["trans_time"]}|{r["plant_id"]}";
                if (seen.Add(k)) outList.Add(r);
            }
            return outList;
        }

        internal static string BuildNestedBody(int patternId, DateTime day) =>
            JsonSerializer.Serialize(new
            {
                patternId = patternId.ToString(CultureInfo.InvariantCulture), // SOP: string
                transDate = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), // ค.ศ.
                dayshiftId = "0",
                shapeId = "",
                includeDatasPattern = true,
            });

        // ------------------------------------------------------------------------------------------
        // HTTP
        // ------------------------------------------------------------------------------------------

        private static async Task<JsonElement> PostAsync(Aquadat2Session s, string route, string body, CancellationToken ct)
        {
            var (status, resp) = await s.PostJsonAsync(Aquadat2Session.ApiBackend, route, body, ct).ConfigureAwait(false);
            return ParseEnvelope(route, (int)status, resp);
        }

        public static async Task<List<int>> GetStationIdsAsync(Aquadat2Session s, int plantId, CancellationToken ct = default)
        {
            var data = await PostAsync(s, RouteStationList, JsonSerializer.Serialize(new { plantIds = new[] { plantId } }), ct).ConfigureAwait(false);
            var ids = new List<int>();
            if (data.ValueKind == JsonValueKind.Array)
                foreach (var st in data.EnumerateArray())
                {
                    var id = Int(st, "stationId");
                    if (id > 0 && !ids.Contains(id)) ids.Add(id);
                }
            return ids;
        }

        public static async Task<List<PatternInfo>> GetPatternsAsync(Aquadat2Session s, int stationId, CancellationToken ct = default)
        {
            var data = await PostAsync(s, RoutePatternList, JsonSerializer.Serialize(new { stationId, patternId = 0 }), ct).ConfigureAwait(false);
            return ParsePatterns(data);
        }

        /// <summary>
        /// Read one plant for the given station types over [begin..end] (inclusive days) and return old-shape rows.
        /// </summary>
        /// <param name="neededCfg">configparam ids the caller will use; patterns proven to carry none of them are
        /// skipped (null = fetch every matching pattern).</param>
        public static async Task<List<Dictionary<string, object?>>> FetchPlantAsync(
            Aquadat2Session session, int plantId, IEnumerable<string> stationTypes,
            DateTime begin, DateTime end, ISet<string>? neededCfg = null,
            Action<string>? log = null, CancellationToken ct = default)
        {
            var wanted = new HashSet<string>(stationTypes.Select(t => t.Trim().ToUpperInvariant()).Where(t => t.Length > 0));
            if (wanted.Count == 0) throw new ArgumentException("no stationtype_code given", nameof(stationTypes));
            begin = begin.Date; end = end.Date;
            if (end < begin) (begin, end) = (end, begin);

            var delayMs = ReadIntEnv("AQ2_READ_DELAY_MS", 150);

            // 2.1 + 2.2 — patterns of the wanted types, formulas excluded
            var patterns = new List<PatternInfo>();
            foreach (var st in await GetStationIdsAsync(session, plantId, ct).ConfigureAwait(false))
            {
                ct.ThrowIfCancellationRequested();
                var ps = await GetPatternsAsync(session, st, ct).ConfigureAwait(false);
                if (DiagPatterns)
                    foreach (var p in ps)
                        log?.Invoke($"  [diag] station {st} pattern {p.PatternId} '{p.PatternName}' type={p.TransType} formula={p.IsFormula}");
                patterns.AddRange(InheritStationType(ps)
                    .Where(p => (IncludeFormula || !p.IsFormula) && wanted.Contains(p.TransType)));
                if (delayMs > 0) await Task.Delay(delayMs, ct).ConfigureAwait(false);
            }
            patterns = patterns.GroupBy(p => p.PatternId).Select(g => g.First()).ToList();

            // 2.3 — newest day first so every pattern's configparam set is learned on the first pass
            var all = new List<Dictionary<string, object?>>();
            int calls = 0, skipped = 0;
            for (var day = end; day >= begin; day = day.AddDays(-1))
            {
                foreach (var p in patterns)
                {
                    ct.ThrowIfCancellationRequested();
                    if (neededCfg is { Count: > 0 } && PatternCfgCache.TryGetValue(p.PatternId, out var known)
                        && DateTime.UtcNow - known.AtUtc < PatternCacheTtl
                        && !known.Cfg.Overlaps(neededCfg))
                    { skipped++; continue; }

                    var data = await PostAsync(session, RouteNested, BuildNestedBody(p.PatternId, day), ct).ConfigureAwait(false);
                    calls++;

                    var cfgSeen = new HashSet<string>(StringComparer.Ordinal);
                    if (data.ValueKind == JsonValueKind.Array)
                    {
                        foreach (var d0 in data.EnumerateArray())
                        {
                            CollectColumnCfgIds(Str(d0, "columns"), cfgSeen);
                            if (!d0.TryGetProperty("datasPattern", out var dps) || dps.ValueKind != JsonValueKind.Array) continue;
                            foreach (var dp in dps.EnumerateArray())
                            {
                                var vd = Str(dp, "varData");
                                if (vd.Length == 0) continue;
                                all.AddRange(FlattenGrid(vd, day, p.TransType, plantId,
                                    emitYesterdayAs2400: day == begin, cfgSeen));
                            }
                        }
                    }
                    PatternCfgCache[p.PatternId] = (cfgSeen, DateTime.UtcNow);
                    if (delayMs > 0) await Task.Delay(delayMs, ct).ConfigureAwait(false);
                }
            }

            var rows = Dedup(all);
            log?.Invoke($"[AQ2 read] plant {plantId} [{string.Join(",", wanted)}] {begin:yyyy-MM-dd}..{end:yyyy-MM-dd}: " +
                        $"{patterns.Count} patterns, {calls} calls, {skipped} skipped, {rows.Count} rows");
            return rows;
        }

        // ------------------------------------------------------------------------------------------
        // Probe: --probe-aq2-read [plant] [types] [yyyyMMdd] [--compare]
        // ------------------------------------------------------------------------------------------

        /// <summary>
        /// Read-only probe: fetch one plant × station types × day via aquadat2 and print a sample in the old
        /// row shape. With --compare it also fetches the same day from the OLD aquaDATService/Data and diffs
        /// (trans_dtm, configparam_id, trans_time) → value. Nothing is written anywhere.
        /// </summary>
        public static async Task<int> RunProbeAsync(CancellationToken ct = default)
        {
            CalendarGuard.Ensure(_ => { });
            var args = Environment.GetCommandLineArgs();
            int idx = Array.FindIndex(args, a => a.Equals("--probe-aq2-read", StringComparison.OrdinalIgnoreCase));
            string Arg(int i, string def) => idx + i < args.Length && !args[idx + i].StartsWith("--") ? args[idx + i] : def;
            bool compare = args.Any(a => a.Equals("--compare", StringComparison.OrdinalIgnoreCase));

            var plantText = Arg(1, "MS");
            var types = Arg(2, "RWS").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            var dayArg = Arg(3, DateTime.Today.AddDays(-1).ToString("yyyyMMdd", CultureInfo.InvariantCulture));
            var day = DateTime.ParseExact(dayArg, "yyyyMMdd", CultureInfo.InvariantCulture);
            if (!PlantIdByCode.TryGetValue(plantText, out var plantId) && !int.TryParse(plantText, out plantId))
            { Console.WriteLine($"! unknown plant '{plantText}'"); return 1; }

            Console.WriteLine($"=== Aquadat2 READ probe — plant {plantText}({plantId}) types {string.Join(",", types)} day {day:yyyy-MM-dd} ===");
            var session = await Aquadat2Session.GetSharedAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false);
            if (session is null) { Console.WriteLine("! login failed."); return 2; }

            var sw = System.Diagnostics.Stopwatch.StartNew();
            var rows = await FetchPlantAsync(session, plantId, types, day, day, null, Console.WriteLine, ct).ConfigureAwait(false);
            Console.WriteLine($"  fetched in {sw.Elapsed.TotalSeconds:0.0}s");

            foreach (var r in rows.OrderBy(r => int.Parse((string)r["configparam_id"]!, CultureInfo.InvariantCulture))
                                  .ThenBy(r => (string)r["trans_dtm"]!).ThenBy(r => (string)r["trans_time"]!).Take(12))
                Console.WriteLine($"  {r["trans_type"],-4} cfg={r["configparam_id"],-6} plant={r["plant_id"]} {r["trans_dtm"]} {r["trans_time"]} = {r["trans_value"]}");

            // --e2e <db>: run the real AquadatFastQuery.ProcessMultiAsync (AQ2_READ path) into a scratch DB
            int e2eIdx = Array.FindIndex(args, a => a.Equals("--e2e", StringComparison.OrdinalIgnoreCase));
            if (e2eIdx >= 0 && e2eIdx + 1 < args.Length)
            {
                var dbPath = System.IO.Path.GetFullPath(args[e2eIdx + 1]);
                Environment.SetEnvironmentVariable("AQ2_READ", "1");
                var cfgs = rows.Select(r => r["configparam_id"]!.ToString()!).Distinct().ToList();
                var map = cfgs.Select(c => new Dictionary<string, string> { ["configID"] = c, ["plant"] = plantText, ["station"] = types[0] }).ToList();
                var req = new AquadatFastCli.MultiOutputRequest
                {
                    BeginDtString = day.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                    EndDtString = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                    Mode = AquadatFastCli.RunMode.WriteDbOnly,
                    IncludeDateTimeColumn = true,
                };
                req.ExternalJsonByKey["MAIN"] = JsonSerializer.Serialize(map);
                req.DbWriteByKey["MAIN"] = true;
                req.DbPathByKey["MAIN"] = dbPath;
                req.DbPrefixByKey["MAIN"] = "";
                AquadatFastCli.AQtable.Initialize(dbPath);
                sw.Restart();
                await new AquadatFastCli.AquadatFastQuery().ProcessMultiAsync(req, ct).ConfigureAwait(false);
                Console.WriteLine($"  e2e ProcessMultiAsync → {dbPath} in {sw.Elapsed.TotalSeconds:0.0}s ({cfgs.Count} cfgs)");
            }

            if (!compare) return 0;

            Console.WriteLine("\n--- compare with OLD aquaDATService/Data ---");
            var oldRows = await AquadatFastCli.AquadatFastQuery.FetchOldRowsAsync(
                plantId.ToString(CultureInfo.InvariantCulture), string.Join(",", types), day, day, ct).ConfigureAwait(false);
            static string K(Dictionary<string, object?> r)
            {
                var d = r.GetValueOrDefault("trans_dtm")?.ToString() ?? "";
                if (d.Length > 10) d = d[..10];
                return $"{d}|{r.GetValueOrDefault("configparam_id")}|{AquadatTimeNorm(r.GetValueOrDefault("trans_time")?.ToString())}";
            }
            var newMap = rows.GroupBy(K).ToDictionary(g => g.Key, g => g.First()["trans_value"]?.ToString() ?? "");
            var oldMap = oldRows.GroupBy(K).ToDictionary(g => g.Key, g => g.First().GetValueOrDefault("trans_value")?.ToString() ?? "");
            var newCfg = new HashSet<string>(rows.Select(r => r["configparam_id"]!.ToString()!));

            var dumpDir = Environment.GetEnvironmentVariable("AQ2_COMPARE_DUMP");
            if (!string.IsNullOrWhiteSpace(dumpDir))
            {
                System.IO.Directory.CreateDirectory(dumpDir);
                static string Line(Dictionary<string, object?> r) => string.Join(",",
                    new[] { "trans_type", "configparam_id", "plant_id", "trans_dtm", "trans_time", "trans_value" }
                        .Select(f => (r.GetValueOrDefault(f)?.ToString() ?? "").Replace(",", "")));
                System.IO.File.WriteAllLines(System.IO.Path.Combine(dumpDir, "aq2_new.csv"), rows.Select(Line));
                System.IO.File.WriteAllLines(System.IO.Path.Combine(dumpDir, "aq2_old.csv"), oldRows.Select(Line));
                Console.WriteLine($"  dumped raw rows to {dumpDir}");
            }

            int match = 0, diff = 0, onlyOld = 0, onlyOldInScope = 0, onlyNew = 0;
            foreach (var (k, ov) in oldMap)
            {
                if (newMap.TryGetValue(k, out var nv))
                {
                    if (SameValue(ov, nv)) match++;
                    else { diff++; if (diff <= 10) Console.WriteLine($"  DIFF {k}: old={ov} new={nv}"); }
                }
                else
                {
                    onlyOld++;
                    if (newCfg.Contains(k.Split('|')[1])) { onlyOldInScope++; if (onlyOldInScope <= 5) Console.WriteLine($"  ONLY-OLD {k} = {ov}"); }
                }
            }
            foreach (var k in newMap.Keys) if (!oldMap.ContainsKey(k)) { onlyNew++; if (onlyNew <= 5) Console.WriteLine($"  ONLY-NEW {k} = {newMap[k]}"); }

            Console.WriteLine($"  old={oldMap.Count} new={newMap.Count} match={match} diff={diff} onlyOld={onlyOld} (same cfg: {onlyOldInScope}) onlyNew={onlyNew}");
            return diff == 0 ? 0 : 3;
        }

        private static string AquadatTimeNorm(string? t)
        {
            var n = NormalizeTime(t ?? "");
            return n.Length == 0 ? (t ?? "") : n;
        }

        private static bool SameValue(string a, string b)
        {
            if (string.Equals(a.Trim(), b.Trim(), StringComparison.Ordinal)) return true;
            return double.TryParse(a.Replace(",", ""), NumberStyles.Float, CultureInfo.InvariantCulture, out var x)
                && double.TryParse(b.Replace(",", ""), NumberStyles.Float, CultureInfo.InvariantCulture, out var y)
                && Math.Abs(x - y) < 1e-9;
        }

        // ------------------------------------------------------------------------------------------
        // helpers
        // ------------------------------------------------------------------------------------------

        internal static string NormalizeTime(string t)
        {
            var m = Regex.Match((t ?? "").Trim(), "^(?<h>\\d{1,2}):(?<m>\\d{2})(:\\d{2})?$");
            if (!m.Success) return "";
            var hh = int.Parse(m.Groups["h"].Value, CultureInfo.InvariantCulture);
            var mm = int.Parse(m.Groups["m"].Value, CultureInfo.InvariantCulture);
            if (hh == 24 && mm == 0) return "24:00";
            if (hh > 23 || mm > 59) return "";
            return $"{hh:00}:{mm:00}";
        }

        private static int Int(JsonElement el, string name)
        {
            if (el.ValueKind != JsonValueKind.Object || !el.TryGetProperty(name, out var v)) return 0;
            if (v.ValueKind == JsonValueKind.Number && v.TryGetInt32(out var n)) return n;
            if (v.ValueKind == JsonValueKind.String && int.TryParse(v.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out n)) return n;
            return 0;
        }

        private static string Str(JsonElement el, string name) =>
            el.ValueKind == JsonValueKind.Object && el.TryGetProperty(name, out var v)
                ? v.ValueKind == JsonValueKind.String ? (v.GetString() ?? "") : v.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined ? "" : v.ToString()
                : "";

        private static int ReadIntEnv(string name, int def) =>
            int.TryParse(Environment.GetEnvironmentVariable(name), out var v) && v >= 0 ? v : def;

        private static string Trim(string s, int n) => s.Length <= n ? s : s.Substring(0, n) + "…";
    }
}
