using Microsoft.Data.Sqlite;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    public sealed class AquadatRemarkHelper
    {
        private readonly AquadatFastCli.AquadatFastQuery _aq;
        private readonly HttpClient _http;
        private readonly string _dbPath;

        private const string GraphqlUrl = "https://aquadat.mwa.co.th/graphql";

        public AquadatRemarkHelper(
            AquadatFastCli.AquadatFastQuery aq,
            string dbPath = "data.db",
            HttpClient? http = null)
        {
            _aq = aq ?? throw new ArgumentNullException(nameof(aq));
            _http = http ?? new HttpClient { Timeout = TimeSpan.FromSeconds(60) };
            _dbPath = string.IsNullOrWhiteSpace(dbPath) ? "data.db" : dbPath;
        }

        public sealed class RemarkFetchRequest
        {
            public int PlantId { get; set; } = 2;
            public int StationId { get; set; }
            public string DateYmd8 { get; set; } = "";
            public bool LoadFileData { get; set; } = true;
            public string TransType { get; set; } = "";
        }

        public sealed class RemarkItem
        {
            public int TransRemarkId { get; set; }
            public int PlantId { get; set; }
            public int StationId { get; set; }
            public string StationNameTh { get; set; } = "";
            public string DescriptionRaw { get; set; } = "";
            public RemarkParseResult Parsed { get; set; } = new();
        }

        public sealed class RemarkParseResult
        {
            public Dictionary<string, List<string>> Values { get; set; } = new(StringComparer.Ordinal)
            {
                ["Rec"] = new List<string>(),
                ["Ret"] = new List<string>(),
                ["Unl"] = new List<string>(),
                ["Tiu"] = new List<string>()
            };
        }

        public sealed class MultiStationRemarkSummary
        {
            public string DateYmd8 { get; set; } = "";
            public List<RemarkItem> Items { get; set; } = new();
        }

        public static void Initialize(string dbPath = "data.db")
        {
            EnsureWal(dbPath);

            using var conn = new SqliteConnection($"Data Source={dbPath};Cache=Shared;Pooling=True;");
            conn.Open();

            using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = @"DROP TABLE IF EXISTS AQ_transaction_remark_summary;";
                cmd.ExecuteNonQuery();
            }

            using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = @"
CREATE TABLE IF NOT EXISTS AQ_transaction_remark_detail(
    work_date_ymd8   TEXT    NOT NULL,
    plant_id         INTEGER NOT NULL,
    station_id       INTEGER NOT NULL,
    trans_remark_id  INTEGER NOT NULL DEFAULT 0,
    type             TEXT    NOT NULL,   -- Rec / Ret / Unl / Tiu
    value            TEXT    NOT NULL,   -- เช่น 5819
    updated_at       TEXT    NOT NULL DEFAULT (datetime('now', '+7 hours'))
);";
                cmd.ExecuteNonQuery();
            }

            using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = @"
CREATE INDEX IF NOT EXISTS idx_remark_detail_date_station_type
ON AQ_transaction_remark_detail(work_date_ymd8, station_id, type);

CREATE INDEX IF NOT EXISTS idx_remark_detail_value
ON AQ_transaction_remark_detail(value);";
                cmd.ExecuteNonQuery();
            }
        }

        public static void EnsureWal(string dbPath)
        {
            if (string.IsNullOrWhiteSpace(dbPath)) dbPath = "data.db";

            if (!File.Exists(dbPath))
            {
                var dir = Path.GetDirectoryName(dbPath);
                if (!string.IsNullOrEmpty(dir) && !Directory.Exists(dir))
                    Directory.CreateDirectory(dir);

                using (var c = new SqliteConnection($"Data Source={dbPath};Cache=Shared;"))
                {
                    c.Open();
                }
            }

            using var conn = new SqliteConnection($"Data Source={dbPath};Cache=Shared;Pooling=True;");
            conn.Open();

            using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = "PRAGMA journal_mode=WAL;";
                _ = cmd.ExecuteScalar();
            }

            using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = @"
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=3000;
PRAGMA wal_autocheckpoint=1000;";
                cmd.ExecuteNonQuery();
            }
        }

        public static async Task<int> ClearAllAsync(string dbPath = "data.db", CancellationToken ct = default)
        {
            await using var conn = new SqliteConnection($"Data Source={dbPath};Cache=Shared;Pooling=True;");
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var tx = conn.BeginTransaction();

            int affected = 0;

            await using (var cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM AQ_transaction_remark_detail;";
                affected += await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return affected;
        }

        public async Task<RemarkItem?> FetchLatestRemarkAsync(RemarkFetchRequest req, CancellationToken ct = default)
        {
            var token = await _aq.LoginToAPI(ct).ConfigureAwait(false);
            if (string.IsNullOrWhiteSpace(token))
                throw new InvalidOperationException("LoginToAPI failed. Token is empty.");

            var payload = BuildGraphqlPayload(req);

            using var httpReq = new HttpRequestMessage(HttpMethod.Post, GraphqlUrl);
            httpReq.Headers.Authorization =
                new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);
            httpReq.Content = new StringContent(payload, Encoding.UTF8, "application/json");

            using var resp = await _http.SendAsync(httpReq, ct).ConfigureAwait(false);
            var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);

            if (!resp.IsSuccessStatusCode)
                throw new InvalidOperationException($"GraphQL failed: {(int)resp.StatusCode} {resp.ReasonPhrase}\n{body}");

            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;

            if (!root.TryGetProperty("data", out var dataEl) || dataEl.ValueKind != JsonValueKind.Object)
                return null;

            if (!dataEl.TryGetProperty("get_transaction_remark", out var arrEl) || arrEl.ValueKind != JsonValueKind.Array)
                return null;

            RemarkItem? merged = null;
            foreach (var el in arrEl.EnumerateArray())
            {
                var desc = GetString(el, "description");
                var parsed = ParseRemarkDescription(desc);

                if (merged is null)
                {
                    merged = new RemarkItem
                    {
                        TransRemarkId = GetInt(el, "trans_remark_id"),
                        PlantId       = GetInt(el, "plant_id"),
                        StationId     = GetInt(el, "station_id"),
                        StationNameTh = GetString(el, "station_name_th"),
                        DescriptionRaw = desc,
                        Parsed        = parsed
                    };
                }
                else
                {
                    merged.DescriptionRaw += "\n" + desc;
                    foreach (var key in parsed.Values.Keys)
                    {
                        var list = merged.Parsed.Values[key];
                        foreach (var v in parsed.Values[key])
                            if (!list.Contains(v)) list.Add(v);
                    }
                }
            }

            // After merging the whole day, so a ยกลง written in a separate remark still counts as real.
            if (merged != null)
                FillMissingUnload(merged.Parsed);

            return merged;
        }

        public async Task<MultiStationRemarkSummary> FetchLatestRemarksForCdsAsync(string dateYmd8, CancellationToken ct = default)
        {
            var result = new MultiStationRemarkSummary
            {
                DateYmd8 = dateYmd8
            };

            var a = await FetchLatestRemarkAsync(new RemarkFetchRequest
            {
                PlantId = 2,
                StationId = 15,
                DateYmd8 = dateYmd8,
                LoadFileData = true
            }, ct).ConfigureAwait(false);

            if (a != null) result.Items.Add(a);

            var b = await FetchLatestRemarkAsync(new RemarkFetchRequest
            {
                PlantId = 2,
                StationId = 62,
                DateYmd8 = dateYmd8,
                LoadFileData = true
            }, ct).ConfigureAwait(false);

            if (b != null) result.Items.Add(b);

            return result;
        }

        public static string NormalizeDescription(string? rawDescription)
        {
            return (rawDescription ?? "")
                .Replace("|||||", "\n")
                .Replace("|", "\n")
                .Replace("\r", "")
                .Replace("Does", "Dose", StringComparison.OrdinalIgnoreCase)
                .Trim();
        }

        public static List<string> Extract4Or5DigitNumbers(string? text)
        {
            if (string.IsNullOrWhiteSpace(text))
                return new List<string>();

            var matches = Regex.Matches(text, @"(?<!\d)\d{4,5}(?!\d)", RegexOptions.CultureInvariant);
            return matches.Cast<Match>().Select(m => m.Value).ToList();
        }

        // New supplier cylinder IDs: TI051, "TK 081", tk071, short forms K147 / P183, typo PR044.
        // Optional T/P prefix + one letter + optional space + exactly 3 digits.
        private static readonly Regex CylinderIdRegex = new(
            @"(?<![A-Za-z0-9])(?:[TP](?=[A-Za-z]))?([A-Za-z])\s?(\d{3})(?!\d)",
            RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Compiled);

        /// <summary>Extracts cylinder IDs normalized to "T" + letter + 3 digits (e.g. "TK081").</summary>
        public static List<string> ExtractCylinderIds(string? text)
        {
            if (string.IsNullOrWhiteSpace(text))
                return new List<string>();

            return CylinderIdRegex.Matches(text)
                .Select(m => "T" + char.ToUpperInvariant(m.Groups[1].Value[0]) + m.Groups[2].Value)
                .ToList();
        }

        /// <summary>
        /// Which list a remark line belongs to, or null. One type per line, checked in priority order:
        /// Ret first (so "ส่งคืน"/"ส่งกลับ" never count as delivery), then Rec, Tiu, Unl.
        /// </summary>
        public static string? ClassifyRemarkLine(string line)
        {
            if (string.IsNullOrEmpty(line)) return null;

            // "คืน" inside "กลางคืน"/"เมื่อคืน" means night, not return.
            var forRet = line.Replace("กลางคืน", "").Replace("เมื่อคืน", "");
            if (ContainsAny(forRet, "คืน", "ตืน", "ส่งกลับ", "เปล่ากลับ", "หลอดเปล่า", "ท่อเปล่า"))
                return "Ret";

            // "บ.มาส่ง", plain "ส่ง tk071 ..." = supplier delivered full cylinders.
            if (ContainsAny(line, "รับ", "มาส่ง", "ส่ง"))
                return "Rec";

            if (ContainsAny(line, "ขึ้น", "ขึ่น"))
                return "Tiu";

            if (line.Contains("ลง", StringComparison.Ordinal))
                return "Unl";

            return null;
        }

        /// <summary>
        /// "ยกคลอรีน" line with cylinder IDs but no ขึ้น/ลง: infer from the next line.
        /// Next is ยกขึ้น -> these went down (Unl). Next is ส่งกลับ/คืน -> a delivery (Rec).
        /// History: 24/10 (then ยกขึ้น, IDs returned 25/10) and 9/10 08:00 (then ส่งกลับ, IDs lifted up 08:30).
        /// </summary>
        public static string? ClassifyBareLiftLine(string line, string? nextLine)
        {
            if (nextLine is null || !line.Contains("ยก", StringComparison.Ordinal)) return null;
            if (ExtractCylinderIds(line).Count == 0) return null;

            return ClassifyRemarkLine(nextLine) switch
            {
                "Tiu" => "Unl",
                "Ret" => "Rec",
                _ => null
            };
        }

        public const string DummyUnloadPrefix = "ZZ";

        /// <summary>
        /// Operator wrote only ยกขึ้น: fill Unl with one impossible ID per lifted cylinder
        /// (ZZ100, ZZ101, ...) so downstream counts stay paired. Real IDs never start with ZZ.
        /// </summary>
        public static void FillMissingUnload(RemarkParseResult parsed)
        {
            var tiu = parsed.Values["Tiu"];
            var unl = parsed.Values["Unl"];
            if (tiu.Count == 0 || unl.Count > 0) return;

            for (int i = 0; i < tiu.Count; i++)
                unl.Add(DummyUnloadPrefix + (100 + i).ToString(CultureInfo.InvariantCulture));
        }

        private static bool ContainsAny(string s, params string[] keys)
        {
            foreach (var k in keys)
                if (s.Contains(k, StringComparison.Ordinal)) return true;
            return false;
        }

        public static RemarkParseResult ParseRemarkDescription(string? description)
        {
            var normalized = NormalizeDescription(description);

            var lines = normalized
                .Split('\n', StringSplitOptions.RemoveEmptyEntries)
                .Select(x => x.Trim())
                .Where(x => !string.IsNullOrWhiteSpace(x))
                .ToList();

            var result = new RemarkParseResult();

            for (int i = 0; i < lines.Count; i++)
            {
                var line = lines[i];
                var type = ClassifyRemarkLine(line)
                           ?? ClassifyBareLiftLine(line, i + 1 < lines.Count ? lines[i + 1] : null);
                if (type is null) continue;

                // New supplier IDs first; old 4-5 digit numbers only when the line has none.
                var values = ExtractCylinderIds(line);
                if (values.Count == 0)
                    values = Extract4Or5DigitNumbers(line);

                var list = result.Values[type];
                foreach (var v in values)
                    if (!list.Contains(v)) list.Add(v);
            }

            return result;
        }

        public async Task<int> ReplaceAllAsync(MultiStationRemarkSummary multi, CancellationToken ct = default)
        {
            Initialize(_dbPath);

            await using var conn = new SqliteConnection($"Data Source={_dbPath};Cache=Shared;Pooling=True;");
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var tx = conn.BeginTransaction();

            int affected = 0;

            await using (var cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM AQ_transaction_remark_detail;";
                affected += await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            const string sql = @"
INSERT INTO AQ_transaction_remark_detail
(
    work_date_ymd8,
    plant_id,
    station_id,
    trans_remark_id,
    type,
    value,
    updated_at
)
VALUES
(
    $work_date_ymd8,
    $plant_id,
    $station_id,
    $trans_remark_id,
    $type,
    $value,
    datetime('now', '+7 hours')
);";

            await using (var cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = sql;

                var pDate = cmd.CreateParameter(); pDate.ParameterName = "$work_date_ymd8"; cmd.Parameters.Add(pDate);
                var pPlant = cmd.CreateParameter(); pPlant.ParameterName = "$plant_id"; cmd.Parameters.Add(pPlant);
                var pStation = cmd.CreateParameter(); pStation.ParameterName = "$station_id"; cmd.Parameters.Add(pStation);
                var pRemarkId = cmd.CreateParameter(); pRemarkId.ParameterName = "$trans_remark_id"; cmd.Parameters.Add(pRemarkId);
                var pType = cmd.CreateParameter(); pType.ParameterName = "$type"; cmd.Parameters.Add(pType);
                var pValue = cmd.CreateParameter(); pValue.ParameterName = "$value"; cmd.Parameters.Add(pValue);

                foreach (var item in multi.Items)
                {
                    ct.ThrowIfCancellationRequested();

                    affected += await InsertTypeValuesAsync(cmd, multi.DateYmd8, item, "Rec", item.Parsed.Values["Rec"], ct).ConfigureAwait(false);
                    affected += await InsertTypeValuesAsync(cmd, multi.DateYmd8, item, "Ret", item.Parsed.Values["Ret"], ct).ConfigureAwait(false);
                    affected += await InsertTypeValuesAsync(cmd, multi.DateYmd8, item, "Unl", item.Parsed.Values["Unl"], ct).ConfigureAwait(false);
                    affected += await InsertTypeValuesAsync(cmd, multi.DateYmd8, item, "Tiu", item.Parsed.Values["Tiu"], ct).ConfigureAwait(false);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return affected;
        }

        private static async Task<int> InsertTypeValuesAsync(
            SqliteCommand cmd,
            string dateYmd8,
            RemarkItem item,
            string type,
            List<string> values,
            CancellationToken ct)
        {
            int affected = 0;

            foreach (var value in values)
            {
                ct.ThrowIfCancellationRequested();

                cmd.Parameters["$work_date_ymd8"].Value = dateYmd8;
                cmd.Parameters["$plant_id"].Value = item.PlantId;
                cmd.Parameters["$station_id"].Value = item.StationId;
                cmd.Parameters["$trans_remark_id"].Value = item.TransRemarkId;
                cmd.Parameters["$type"].Value = type;
                cmd.Parameters["$value"].Value = value;

                affected += await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            return affected;
        }

        public async Task<int> RefreshCdsRemarksAsync(string dateYmd8, CancellationToken ct = default)
        {
            Initialize(_dbPath);
            var multi = await FetchLatestRemarksForCdsAsync(dateYmd8, ct).ConfigureAwait(false);
            return await ReplaceAllAsync(multi, ct).ConfigureAwait(false);
        }

        private static string BuildGraphqlPayload(RemarkFetchRequest req)
        {
            var query = $@"
{{
  get_transaction_remark(
    trans_remark_id: 0,
    user_id: 0,
    plant_id: {req.PlantId},
    station_id: {req.StationId},
    trans_remark_date: ""{req.DateYmd8}"",
    trans_remark_date_end: ""{req.DateYmd8}"",
    trans_type: ""{EscapeGraphql(req.TransType ?? "")}"",
    load_file_data: {(req.LoadFileData ? "true" : "false")}
  ) {{
    trans_remark_id
    plant_id
    station_id
    station_name_th
    description
  }}
}}";

            var payload = new
            {
                operationName = (string?)null,
                variables = new { },
                query
            };

            return JsonSerializer.Serialize(payload);
        }

        private static string EscapeGraphql(string s)
        {
            return s.Replace("\\", "\\\\").Replace("\"", "\\\"");
        }

        private static string GetString(JsonElement el, string name)
        {
            if (!el.TryGetProperty(name, out var p)) return "";
            return p.ValueKind switch
            {
                JsonValueKind.String => p.GetString() ?? "",
                JsonValueKind.Number => p.ToString(),
                JsonValueKind.True => "true",
                JsonValueKind.False => "false",
                _ => p.ToString()
            };
        }

        private static int GetInt(JsonElement el, string name)
        {
            if (!el.TryGetProperty(name, out var p)) return 0;
            if (p.ValueKind == JsonValueKind.Number && p.TryGetInt32(out var n)) return n;

            var s = GetString(el, name);
            return int.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out n) ? n : 0;
        }
    }
}