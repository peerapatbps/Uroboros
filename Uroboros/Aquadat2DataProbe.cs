#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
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
    /// Aquadat2 (aquadat2.mwa.co.th) DATA endpoint probe — HTTP only. Step 2 of the migration.
    ///
    /// Run with:  Uroboros.exe --probe-aq2-data
    ///
    /// Logs in once via <see cref="Aquadat2LoginProbe.LoginAsync"/> (ADFS SAML, AD-lockout
    /// guarded) then exercises the read-only data/master endpoints the SPA uses, so the real
    /// collector can be built against verified request/response shapes. These are the aquadat2
    /// equivalents of the old AquadatFast "Data" read (plant/station/param meta + timeseries).
    ///
    /// Service prefixes come from the SPA env-config (window._env_):
    ///   AQDDATA ("/apidata")  hosts  /api/Master/PExport*      (master/meta)
    ///                                /api/AqdDataDim/PGenRawdataTagList  (tags)
    ///                                /api/AqdDataDim/PDim01RawDataList    (raw timeseries)
    /// Every call is  POST {baseUrl}{prefix}/api/...  with  Authorization: Bearer &lt;token&gt;
    /// and returns the axios envelope  { success, message, data }.
    ///
    /// NOTHING here mutates server state (all reads). Safe to run against PROD.
    /// </summary>
    public static class Aquadat2DataProbe
    {
        private const string DefaultBase = "https://aquadat2.mwa.co.th";
        private const string ApiData = "/apidata"; // VITE_API_AQDDATA

        public static async Task<int> RunAsync(CancellationToken ct = default)
        {
            var baseUrl = (Environment.GetEnvironmentVariable("AQ2_BASE") ?? DefaultBase).TrimEnd('/');

            // The host may run the Thai Buddhist calendar (พ.ศ.); force ค.ศ. so date strings
            // sent to the API are Gregorian (otherwise 2026 -> 2569 and the server finds no rows).
            Uroboros.CalendarGuard.Ensure(_ => { });

            Console.WriteLine("=== Aquadat2 DATA probe ===");
            Console.WriteLine($"SP base : {baseUrl}");
            Console.WriteLine("[*] logging in (ADFS SAML, one attempt set)…");

            HttpClient? client = null;
            try
            {
                string? token;
                (client, token) = await Aquadat2LoginProbe.LoginAsync(baseUrl, ct).ConfigureAwait(false);
                if (client is null || string.IsNullOrWhiteSpace(token))
                {
                    Console.WriteLine("! login failed — cannot probe data endpoints. "
                        + "Check media/aquadat2.ini [LOGIN] / AQ2_USER / AQ2_PASS.");
                    return 2;
                }
                client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
                Console.WriteLine("  login OK, bearer token acquired.\n");

                // ---- Master / meta exports (aqtable.db equivalents) ----
                // Bodies default to {}; adjust here if a filter turns out to be required.
                var plantCsv = await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportWtmPlant", "{}", ct);
                var stationCsv = await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportWtmStation", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportStationType", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportParam", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportEquipment", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportEquipmentType", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportTimeType", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportConfigParam", "{}", ct);
                await ProbeAsync(client, baseUrl, ApiData, "/api/Master/PExportMeasure", "{}", ct);

                // Pick a real plantId + a station belonging to it (ids are numeric for the data API).
                var plantId = CsvFirstCell(plantCsv, "PlantId");
                var stationId = CsvFindCell(stationCsv, "StationId", "PlantId", plantId);
                Console.WriteLine($"\n[*] using plantId = {plantId ?? "(none)"} , stationId = {stationId ?? "(none)"}");

                // ---- Tag list (what parameters a plant records) ----
                // plantId must be a NUMBER; a string 400s with $.plantId conversion error.
                var tagBody = $"{{\"plantId\":{NumOrNull(plantId)},\"tagId\":\"\"}}";
                await ProbeAsync(client, baseUrl, ApiData, "/api/AqdDataDim/PGenRawdataTagList", tagBody, ct);

                // ---- Raw timeseries (the actual old "Data" equivalent) ----
                // SPA grid columns: seq, rawdataDtm, tagId, value, units, quality, datatype, link.
                var now = DateTime.Now;
                var rawBody =
                    $"{{\"gridCriteria\":{{\"page\":1,\"pageSize\":50}}," +
                    $"\"keyword\":\"\"," +
                    $"\"plantId\":{NumOrNull(plantId)}," +
                    $"\"stationId\":{NumOrNull(stationId)}," +
                    $"\"datetimeStart\":\"{now.AddDays(-1).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)}\"," +
                    $"\"datetimeEnd\":\"{now.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)}\"}}";
                await ProbeAsync(client, baseUrl, ApiData, "/api/AqdDataDim/PDim01RawDataList", rawBody, ct);

                Console.WriteLine("\n=== DONE — capture the shapes above into handoff/Aquadat2/02_data_endpoints.md ===");
                return 0;
            }
            catch (OperationCanceledException) { Console.WriteLine("! cancelled."); return 1; }
            catch (Exception ex) { Console.WriteLine($"! data probe failed: {ex.GetType().Name}: {ex.Message}"); return 1; }
            finally { client?.Dispose(); }
        }

        /// <summary>POST one endpoint, print status + response envelope shape, return the raw body.</summary>
        private static async Task<string> ProbeAsync(
            HttpClient client, string baseUrl, string prefix, string route, string jsonBody, CancellationToken ct)
        {
            var url = $"{baseUrl}{prefix}{route}";
            Console.WriteLine($"--- POST {prefix}{route}");
            Console.WriteLine($"    body: {Trim(jsonBody, 200)}");
            try
            {
                using var content = new StringContent(jsonBody, Encoding.UTF8, "application/json");
                using var resp = await client.PostAsync(url, content, ct).ConfigureAwait(false);
                var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                Console.WriteLine($"    {(int)resp.StatusCode} {resp.StatusCode}  (len {body.Length})");
                Describe(body);
                return body;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"    ! {ex.GetType().Name}: {ex.Message}");
                return "";
            }
        }

        /// <summary>Print the envelope keys, data type, row count and first-row field names.</summary>
        private static void Describe(string body)
        {
            if (string.IsNullOrWhiteSpace(body)) { Console.WriteLine("    (empty body)"); return; }

            var trimmed = body.TrimStart();
            if (trimmed.Length > 0 && trimmed[0] != '{' && trimmed[0] != '[')
            {
                // CSV (the Master PExport* endpoints return text/csv, not JSON).
                var lines = body.Replace("\r\n", "\n").Split('\n', StringSplitOptions.RemoveEmptyEntries);
                Console.WriteLine($"    CSV: {lines.Length} line(s) (1 header + {Math.Max(0, lines.Length - 1)} rows)");
                if (lines.Length > 0) Console.WriteLine($"      header: {lines[0]}");
                if (lines.Length > 1) Console.WriteLine($"      row[0]: {Trim(lines[1], 200)}");
                return;
            }

            try
            {
                using var doc = JsonDocument.Parse(body);
                var root = doc.RootElement;
                if (root.ValueKind != JsonValueKind.Object)
                {
                    Console.WriteLine($"    root: {root.ValueKind}; snippet: {Trim(body, 200)}");
                    return;
                }

                var topKeys = root.EnumerateObject().Select(p => p.Name).ToList();
                Console.WriteLine($"    envelope keys: [{string.Join(", ", topKeys)}]");
                foreach (var k in new[] { "success", "message", "total", "totalRecord", "totalRecords", "code" })
                    if (root.TryGetProperty(k, out var v) && v.ValueKind is not JsonValueKind.Object and not JsonValueKind.Array)
                        Console.WriteLine($"      {k} = {Trim(v.ToString(), 120)}");

                // list endpoints nest rows under "data" (tag list) or "items" (paged raw data)
                if (root.TryGetProperty("data", out var data)) DescribeData(data);
                else if (root.TryGetProperty("items", out var items)) DescribeData(items);
                else Console.WriteLine($"    (no 'data'/'items' field) snippet: {Trim(body, 200)}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"    (not JSON: {ex.Message}) snippet: {Trim(body, 200)}");
            }
        }

        private static void DescribeData(JsonElement data)
        {
            switch (data.ValueKind)
            {
                case JsonValueKind.Array:
                    Console.WriteLine($"    data: array[{data.GetArrayLength()}]");
                    if (data.GetArrayLength() > 0) PrintRowKeys(data[0]);
                    break;
                case JsonValueKind.Object:
                    // paged result often nests the rows under data.records / data.items / data.list
                    var objKeys = data.EnumerateObject().Select(p => p.Name).ToList();
                    Console.WriteLine($"    data: object keys [{string.Join(", ", objKeys)}]");
                    foreach (var p in data.EnumerateObject())
                    {
                        if (p.Value.ValueKind == JsonValueKind.Array)
                        {
                            Console.WriteLine($"      data.{p.Name}: array[{p.Value.GetArrayLength()}]");
                            if (p.Value.GetArrayLength() > 0) PrintRowKeys(p.Value[0]);
                        }
                    }
                    break;
                default:
                    Console.WriteLine($"    data: {data.ValueKind} = {Trim(data.ToString(), 120)}");
                    break;
            }
        }

        private static void PrintRowKeys(JsonElement row)
        {
            if (row.ValueKind != JsonValueKind.Object) { Console.WriteLine($"        row: {row.ValueKind}"); return; }
            var keys = row.EnumerateObject().Select(p => $"{p.Name}:{p.Value.ValueKind}").ToList();
            Console.WriteLine($"        row[0] fields: {string.Join(", ", keys)}");
            // one sample value line to see formats (dates/units) — values may be real data, keep it short
            var sample = row.EnumerateObject().Take(10)
                .Select(p => $"{p.Name}={Trim(p.Value.ToString(), 24)}");
            Console.WriteLine($"        row[0] sample : {string.Join(", ", sample)}");
        }

        // ---- tiny CSV helpers for the Master PExport* responses ----

        private static string[]? CsvRows(string body, out Dictionary<string, int> headerIdx)
        {
            headerIdx = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            if (string.IsNullOrWhiteSpace(body)) return null;
            var lines = body.Replace("\r\n", "\n").Split('\n', StringSplitOptions.RemoveEmptyEntries);
            if (lines.Length < 2) return null;
            var hdr = SplitCsv(lines[0]);
            for (int i = 0; i < hdr.Length; i++) headerIdx[hdr[i].Trim()] = i;
            return lines;
        }

        private static string? CsvFirstCell(string body, string col)
        {
            var lines = CsvRows(body, out var idx);
            if (lines is null || !idx.TryGetValue(col, out var c)) return null;
            var cells = SplitCsv(lines[1]);
            return c < cells.Length ? cells[c].Trim() : null;
        }

        /// <summary>First value of <paramref name="wantCol"/> in a row where matchCol == matchVal.</summary>
        private static string? CsvFindCell(string body, string wantCol, string matchCol, string? matchVal)
        {
            var lines = CsvRows(body, out var idx);
            if (lines is null || !idx.TryGetValue(wantCol, out var wc) || !idx.TryGetValue(matchCol, out var mc))
                return null;
            for (int i = 1; i < lines.Length; i++)
            {
                var cells = SplitCsv(lines[i]);
                if (mc < cells.Length && wc < cells.Length &&
                    (matchVal is null || string.Equals(cells[mc].Trim(), matchVal, StringComparison.OrdinalIgnoreCase)))
                    return cells[wc].Trim();
            }
            return null;
        }

        /// <summary>Split one CSV line, honouring "double-quoted" fields.</summary>
        private static string[] SplitCsv(string line)
        {
            var outp = new List<string>();
            var sb = new StringBuilder();
            bool q = false;
            for (int i = 0; i < line.Length; i++)
            {
                var ch = line[i];
                if (ch == '"') { if (q && i + 1 < line.Length && line[i + 1] == '"') { sb.Append('"'); i++; } else q = !q; }
                else if (ch == ',' && !q) { outp.Add(sb.ToString()); sb.Clear(); }
                else sb.Append(ch);
            }
            outp.Add(sb.ToString());
            return outp.ToArray();
        }

        /// <summary>A JSON numeric literal from a string id, or null if not numeric.</summary>
        private static string NumOrNull(string? s) =>
            !string.IsNullOrWhiteSpace(s) && long.TryParse(s.Trim(), out var n)
                ? n.ToString(CultureInfo.InvariantCulture) : "null";

        private static string Trim(string s, int n) => s.Length <= n ? s : s.Substring(0, n) + "…";
    }
}
