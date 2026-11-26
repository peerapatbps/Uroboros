#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    /// <summary>
    /// aquadat2 remark fetch — part 3 of the Aquadat.refresh migration.
    ///
    /// Replaces the old aquadat GraphQL <c>get_transaction_remark</c> (AquadatRemarkHelper)
    /// with the aquadat2 REST list endpoint:
    ///   POST /apibackend/api/REM/PREM0101TransRemarkList
    /// Token + refresh are handled by <see cref="Aquadat2Session.PostJsonAsync"/> (part 1, already built).
    ///
    /// The parse + DB-write logic (<see cref="AquadatRemarkHelper.ParseRemarkDescription"/> and
    /// <c>ReplaceAllAsync</c>) is reused unchanged — only the fetch layer moves to aquadat2.
    ///
    /// NOTE: the response field names are not yet confirmed. Use <see cref="RunRemarkProbeAsync"/>
    /// (--probe-aq2-remark) to dump the raw JSON, then map the fields into RemarkItem.
    /// </summary>
    public static class Aquadat2RemarkCollector
    {
        public const string Route = "/api/REM/PREM0101TransRemarkList";

        /// <summary>
        /// Build the list-request body. Mirrors the browser call: gridCriteria paging + a
        /// transRemarkDate..transRemarkDateEnd window (ISO, no timezone), plantId, stationId
        /// (0 = all stations in the plant), remarkType/keyword left blank.
        /// </summary>
        public static string BuildListBody(
            int plantId, int stationId, DateTime start, DateTime end,
            int page = 1, int pageSize = 100)
        {
            var payload = new
            {
                gridCriteria = new
                {
                    pageSize,
                    page,
                    sortBy = "",
                    sortDir = "",
                    totalItems = 0,
                    totalPage = 0,
                },
                transRemarkId = 0,
                userId = "",
                plantId,
                stationId,
                transRemarkDate = start.ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture),
                transRemarkDateEnd = end.ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture),
                remarkType = "",
                keyword = "",
            };
            return JsonSerializer.Serialize(payload);
        }

        /// <summary>One row of PREM0101TransRemarkList (only the fields the parser needs).</summary>
        public sealed class RemarkRow
        {
            public int TransRemarkId { get; init; }
            public int PlantId { get; init; }
            public int StationId { get; init; }
            public string StationNameTh { get; init; } = "";
            public string Description { get; init; } = "";
            public string TransType { get; init; } = "";
            public string TransRemarkDate { get; init; } = "";

            /// <summary>Parse transRemarkDate ("MM/dd/yyyy HH:mm:ss"); DateTime.MinValue if unparseable
            /// (used only for ordering, so unknown dates sort first and keep a stable position).</summary>
            public DateTime SortKey =>
                DateTime.TryParseExact(TransRemarkDate, "MM/dd/yyyy HH:mm:ss",
                    CultureInfo.InvariantCulture, DateTimeStyles.None, out var d) ? d : DateTime.MinValue;
        }

        /// <summary>
        /// POST PREM0101TransRemarkList for a plant over [start,end), following gridCriteria paging,
        /// and return every row. stationId 0 = all stations in the plant (we filter client-side).
        /// Token + refresh are handled by <see cref="Aquadat2Session.PostJsonAsync"/>.
        /// </summary>
        public static async Task<List<RemarkRow>> FetchRowsAsync(
            Aquadat2Session session, int plantId, DateTime start, DateTime end,
            int pageSize = 100, int maxPages = 100, Action<string>? log = null, CancellationToken ct = default)
        {
            var rows = new List<RemarkRow>();
            int page = 1, totalPage = 1;
            do
            {
                if (page > maxPages) { log?.Invoke($"[AQ2 remark] page cap {maxPages} hit"); break; }

                var body = BuildListBody(plantId, 0, start, end, page, pageSize);
                var (status, resp) = await session.PostJsonAsync(
                    Aquadat2Session.ApiBackend, Route, body, ct).ConfigureAwait(false);
                if ((int)status is < 200 or >= 300)
                    throw new InvalidOperationException($"PREM0101TransRemarkList HTTP {(int)status}: {Trim(resp, 300)}");

                using var doc = JsonDocument.Parse(resp);
                var root = doc.RootElement;

                // SOP: HTTP 200 is not enough — the envelope must say success == true.
                if (root.ValueKind != JsonValueKind.Object ||
                    !root.TryGetProperty("success", out var okEl) || okEl.ValueKind != JsonValueKind.True)
                    throw new InvalidOperationException(
                        $"PREM0101TransRemarkList success!=true (page {page}): {Trim(resp, 300)}");

                if (root.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Array)
                {
                    foreach (var it in items.EnumerateArray())
                        rows.Add(new RemarkRow
                        {
                            TransRemarkId = Int(it, "transRemarkId"),
                            PlantId       = Int(it, "plantId"),
                            StationId     = Int(it, "stationId"),
                            StationNameTh = Str(it, "stationNameTh"),
                            Description   = Str(it, "description"),
                            TransType     = Str(it, "transType"),
                            TransRemarkDate = Str(it, "transRemarkDate"),
                        });
                }

                totalPage = 1;
                if (root.TryGetProperty("gridCriteria", out var gc) && gc.ValueKind == JsonValueKind.Object
                    && gc.TryGetProperty("totalPage", out var tp) && tp.ValueKind == JsonValueKind.Number)
                    totalPage = tp.GetInt32();

                page++;
            } while (page <= totalPage && totalPage > 0);

            log?.Invoke($"[AQ2 remark] plant {plantId}: {rows.Count} rows over {start:yyyy-MM-dd HH:mm}..{end:yyyy-MM-dd HH:mm}");
            return rows;
        }

        /// <summary>
        /// Fetch one day of remarks and build the CDS summary the old GraphQL path produced:
        /// keep only the CDS stations (15, 62), merge every remark for a station into one item,
        /// parse it with the shared <see cref="AquadatRemarkHelper"/> logic, and FillMissingUnload.
        /// Drop-in replacement for <see cref="AquadatRemarkHelper.FetchLatestRemarksForCdsAsync"/>.
        /// </summary>
        public static async Task<AquadatRemarkHelper.MultiStationRemarkSummary> FetchCdsRemarksAsync(
            Aquadat2Session session, string dateYmd8, int plantId = 2,
            Action<string>? log = null, CancellationToken ct = default)
        {
            // Same stations the old RefreshCdsRemarksAsync covered.
            var wantStations = new HashSet<int> { 15, 62 };

            var day = DateTime.ParseExact(dateYmd8, "yyyyMMdd", CultureInfo.InvariantCulture);
            var start = day.Date;                    // 00:00:00
            var end = day.Date.AddDays(1).AddSeconds(-1); // 23:59:59 same day

            var rows = await FetchRowsAsync(session, plantId, start, end, log: log, ct: ct).ConfigureAwait(false);

            var summary = new AquadatRemarkHelper.MultiStationRemarkSummary { DateYmd8 = dateYmd8 };

            foreach (var stationId in wantStations)
            {
                // Sort oldest→newest: the API returns rows newest-first, but the merged text must read
                // chronologically so ClassifyBareLiftLine's next-line heuristic works across entries.
                var stationRows = rows.Where(r => r.StationId == stationId)
                                      .OrderBy(r => r.SortKey)
                                      .ToList();
                if (stationRows.Count == 0) continue;

                // Merge the whole day's descriptions, then parse once (NormalizeDescription splits on
                // both '|' and '\n'), so a ยกลง in a separate remark still pairs up — matches the old merge.
                var mergedDesc = string.Join("\n", stationRows.Select(r => r.Description));
                var parsed = AquadatRemarkHelper.ParseRemarkDescription(mergedDesc);
                AquadatRemarkHelper.FillMissingUnload(parsed);

                var first = stationRows[0];
                summary.Items.Add(new AquadatRemarkHelper.RemarkItem
                {
                    TransRemarkId  = first.TransRemarkId,
                    PlantId        = first.PlantId,
                    StationId      = stationId,
                    StationNameTh  = first.StationNameTh,
                    DescriptionRaw = mergedDesc,
                    Parsed         = parsed,
                });
            }

            return summary;
        }

        private static int Int(JsonElement el, string name) =>
            el.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt32(out var n) ? n : 0;

        private static string Str(JsonElement el, string name) =>
            el.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? (v.GetString() ?? "") : "";

        /// <summary>
        /// --probe-aq2-remark [plantId stationId daysBack]: POST the remark list and dump the raw
        /// JSON so we can decode the response shape together. Read-only. Defaults: plant 2,
        /// station 0 (all), window = last 7 days → now.
        /// </summary>
        public static async Task<int> RunRemarkProbeAsync(CancellationToken ct = default)
        {
            var args = Environment.GetCommandLineArgs();
            int idx = Array.FindIndex(args, a => string.Equals(a, "--probe-aq2-remark", StringComparison.OrdinalIgnoreCase));
            int ArgInt(int i, int def) => idx + i < args.Length && int.TryParse(args[idx + i], out var v) ? v : def;

            int plantId = ArgInt(1, 2);
            int stationId = ArgInt(2, 0);
            int daysBack = ArgInt(3, 7);

            var end = DateTime.Now;
            var start = end.AddDays(-Math.Abs(daysBack));

            Console.WriteLine("=== Aquadat2 REMARK probe (PREM0101TransRemarkList) ===");
            Console.WriteLine($"  plantId={plantId} stationId={stationId} window={start:yyyy-MM-dd HH:mm}..{end:yyyy-MM-dd HH:mm}");

            using var session = await Aquadat2Session.OpenAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false);
            if (session is null) { Console.WriteLine("! login failed."); return 2; }
            Console.WriteLine("  login OK.\n");

            var body = BuildListBody(plantId, stationId, start, end);
            Console.WriteLine("  request body:");
            Console.WriteLine("  " + body + "\n");

            var (status, resp) = await session.PostJsonAsync(
                Aquadat2Session.ApiBackend, Route, body, ct).ConfigureAwait(false);

            Console.WriteLine($"  HTTP {(int)status}\n");
            if ((int)status is < 200 or >= 300)
            {
                Console.WriteLine(Trim(resp, 2000));
                return 4;
            }

            // Pretty-print + describe the top-level shape so the fields can be mapped.
            try
            {
                using var doc = JsonDocument.Parse(resp);
                var root = doc.RootElement;

                Console.WriteLine("  top-level keys: " + DescribeKeys(root));

                // Find the row array (items / data / result) and show the first row's keys.
                foreach (var arrName in new[] { "items", "data", "result", "rows", "list" })
                {
                    if (root.ValueKind == JsonValueKind.Object &&
                        root.TryGetProperty(arrName, out var arr) && arr.ValueKind == JsonValueKind.Array)
                    {
                        Console.WriteLine($"  row array = \"{arrName}\" ({arr.GetArrayLength()} rows)");
                        var first = arr.EnumerateArray().FirstOrDefault();
                        if (first.ValueKind == JsonValueKind.Object)
                            Console.WriteLine("  first row keys: " + DescribeKeys(first));
                        break;
                    }
                }

                Console.WriteLine("\n  --- raw JSON (pretty) ---");
                Console.WriteLine(JsonSerializer.Serialize(
                    doc.RootElement, new JsonSerializerOptions { WriteIndented = true }));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"  (not JSON: {ex.Message})");
                Console.WriteLine(Trim(resp, 4000));
            }

            return 0;
        }

        /// <summary>
        /// --probe-aq2-remark-cds [yyyyMMdd]: run the real CDS fetch+merge+parse for a day and print
        /// exactly what ReplaceAllAsync would write (station, per-type values). Read-only — does NOT
        /// touch the DB. Defaults to today.
        /// </summary>
        public static async Task<int> RunCdsRemarkProbeAsync(CancellationToken ct = default)
        {
            var args = Environment.GetCommandLineArgs();
            int idx = Array.FindIndex(args, a => string.Equals(a, "--probe-aq2-remark-cds", StringComparison.OrdinalIgnoreCase));
            string dateYmd8 = idx >= 0 && idx + 1 < args.Length && args[idx + 1].Length == 8 && args[idx + 1].All(char.IsDigit)
                ? args[idx + 1]
                : DateTime.Today.ToString("yyyyMMdd", CultureInfo.InvariantCulture);

            Console.WriteLine($"=== Aquadat2 CDS REMARK probe (date {dateYmd8}, stations 15 & 62) ===");

            using var session = await Aquadat2Session.OpenAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false);
            if (session is null) { Console.WriteLine("! login failed."); return 2; }
            Console.WriteLine("  login OK.\n");

            var summary = await FetchCdsRemarksAsync(session, dateYmd8, plantId: 2, log: Console.WriteLine, ct: ct)
                .ConfigureAwait(false);

            Console.WriteLine($"\n  stations with remarks: {summary.Items.Count}");
            foreach (var item in summary.Items)
            {
                Console.WriteLine($"\n  --- station {item.StationId} ({item.StationNameTh}) transRemarkId={item.TransRemarkId} ---");
                Console.WriteLine("  description (merged):");
                foreach (var line in AquadatRemarkHelper.NormalizeDescription(item.DescriptionRaw).Split('\n'))
                    Console.WriteLine("    " + line);
                Console.WriteLine("  parsed:");
                foreach (var kv in item.Parsed.Values)
                    Console.WriteLine($"    {kv.Key}: [{string.Join(", ", kv.Value)}]");
            }

            int totalRows = summary.Items.Sum(i => i.Parsed.Values.Sum(v => v.Value.Count));
            Console.WriteLine($"\n=== would write {totalRows} detail rows (DB untouched) ===");
            return 0;
        }

        private static string DescribeKeys(JsonElement obj)
        {
            if (obj.ValueKind != JsonValueKind.Object) return "(" + obj.ValueKind + ")";
            return string.Join(", ", obj.EnumerateObject().Select(p => $"{p.Name}:{p.Value.ValueKind}"));
        }

        private static string Trim(string s, int n) => s.Length <= n ? s : s.Substring(0, n) + "…";
    }
}
