#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    /// <summary>
    /// Step 4 — the real aquadat2 collector (HTTP/REST), replacing the old aquadat
    /// JSON-Enroll + GraphQL collector in <c>AquadatFast</c>.
    ///
    /// Three pieces, matching the handoff (handoff/Aquadat2/00_handoff_step2-3.md):
    ///   • <see cref="Aquadat2Session"/>   — login once (ADFS SAML), carry the Bearer JWT, and
    ///                                        refresh it on expiry via /api/Authen/verify-refresh-token.
    ///   • <see cref="Aquadat2WriteCollector"/> — port of AquadatFast.AQtable.WritePendingToAquadatAsync:
    ///                                        GraphQL mutation → REST POST /apibackend/api/Trans/PTransJsonUpdate.
    ///   • <see cref="Aquadat2ReadCollector"/>  — cache the 10 PExport* master CSVs into aqtable.db
    ///                                        (join key ConfigParamId), resolve the raw-row tagId path
    ///                                        → ConfigParamId, and page PDim01RawDataList into
    ///                                        narrow_v2 / FWS_v2 like the old collector.
    ///
    /// Safety: aquadat2 is AD-backed — login once per run (LoginWithRefreshAsync honours AQ2_MAX_TRIES).
    /// Live writes mutate PROD, so <see cref="Aquadat2WriteCollector.WritePendingAsync"/> is only reached
    /// when the caller passes send:true (the sync loop gates it behind env AQ2_WRITE=1 = v2 only, or 2 = v1 primary + v2 mirror).
    /// </summary>
    public sealed class Aquadat2Session : IDisposable
    {
        public const string DefaultBase = "https://aquadat2.mwa.co.th";
        public const string ApiData = "/apidata";       // VITE_API_AQDDATA  (reads + masters)
        public const string ApiBackend = "/apibackend"; // VITE_API_AQDGEN   (transactions)

        public HttpClient Http { get; }
        public string BaseUrl { get; }
        public string AccessToken { get; private set; }
        public string? RefreshToken { get; private set; }

        private readonly SemaphoreSlim _refreshLock = new(1, 1);
        private readonly Action<string>? _log;

        private Aquadat2Session(HttpClient http, string baseUrl, string access, string? refresh, Action<string>? log)
        {
            Http = http;
            BaseUrl = baseUrl;
            AccessToken = access;
            RefreshToken = refresh;
            _log = log;
            ApplyBearer(access);
        }

        /// <summary>Log in once (ADFS SAML) and return a ready session, or null on failure.</summary>
        public static async Task<Aquadat2Session?> OpenAsync(
            string? baseUrlOverride = null, Action<string>? log = null, CancellationToken ct = default)
        {
            CalendarGuard.Ensure(_ => { });
            var baseUrl = (baseUrlOverride
                           ?? Environment.GetEnvironmentVariable("AQ2_BASE")
                           ?? DefaultBase).TrimEnd('/');

            var (client, access, refresh) =
                await Aquadat2LoginProbe.LoginWithRefreshAsync(baseUrl, ct).ConfigureAwait(false);
            if (client is null || string.IsNullOrWhiteSpace(access)) return null;
            return new Aquadat2Session(client, baseUrl, access!, refresh, log);
        }

        // ---- process-wide shared session (SOP: AD lockout → login once per run, reuse + refresh) ----
        private static readonly SemaphoreSlim _sharedLock = new(1, 1);
        private static Aquadat2Session? _shared;
        private static DateTime _sharedFailUntilUtc = DateTime.MinValue;
        private bool _isShared;

        /// <summary>
        /// One logged-in session for the whole process (read, remark and write all reuse it; the
        /// refresh token renews it). A failed login is not retried for AQ2_LOGIN_BACKOFF_MIN minutes
        /// (default 15) so a bad password cannot rack up AD lockout counts every task tick.
        /// The returned session must NOT be disposed by the caller (Dispose is a no-op for it).
        /// </summary>
        public static async Task<Aquadat2Session?> GetSharedAsync(Action<string>? log = null, CancellationToken ct = default)
        {
            await _sharedLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (_shared is not null) return _shared;
                if (DateTime.UtcNow < _sharedFailUntilUtc)
                {
                    log?.Invoke($"[AQ2] login suppressed until {_sharedFailUntilUtc.ToLocalTime():HH:mm} (previous failure)");
                    return null;
                }
                var s = await OpenAsync(log: log, ct: ct).ConfigureAwait(false);
                if (s is null)
                {
                    var mins = int.TryParse(Environment.GetEnvironmentVariable("AQ2_LOGIN_BACKOFF_MIN"), out var m) && m >= 0 ? m : 15;
                    _sharedFailUntilUtc = DateTime.UtcNow.AddMinutes(mins);
                    return null;
                }
                s._isShared = true;
                _shared = s;
                return s;
            }
            finally { _sharedLock.Release(); }
        }

        /// <summary>
        /// Drop the shared session (e.g. its refresh token died) so the next GetSharedAsync logs in again.
        /// When <paramref name="only"/> is given, it is dropped only if it is still the shared one (a newer
        /// login is left alone). Not disposed: other callers may still be mid-request on its HttpClient.
        /// </summary>
        public static void InvalidateShared(Aquadat2Session? only = null)
        {
            var s = only is null
                ? Interlocked.Exchange(ref _shared, null)
                : Interlocked.CompareExchange(ref _shared, null, only) == only ? only : null;
            if (s is null) return;
            s._isShared = false;
            s._log?.Invoke("[AQ2] shared session dropped (refresh failed) — next call logs in again");
        }

        /// <summary>True when this session is the current process-wide shared one.</summary>
        public bool IsShared => _isShared && ReferenceEquals(Volatile.Read(ref _shared), this);

        /// <summary>Test hook: a session over a fake handler, optionally installed as the shared one.</summary>
        internal static Aquadat2Session CreateForTest(HttpMessageHandler handler, string access, string? refresh,
            bool asShared, Action<string>? log = null)
        {
            var s = new Aquadat2Session(new HttpClient(handler), "https://aq2.test", access, refresh, log);
            if (asShared) { s._isShared = true; _shared = s; }
            return s;
        }

        private void ApplyBearer(string token) =>
            Http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);

        /// <summary>
        /// POST a JSON body to <paramref name="prefix"/>+<paramref name="route"/>, returning (status, body).
        /// On an auth failure (HTTP 401 or envelope messageCode 401/402/407) it refreshes the token once
        /// and retries. Does not throw on non-2xx — the caller inspects status/body.
        /// </summary>
        public async Task<(HttpStatusCode status, string body)> PostJsonAsync(
            string prefix, string route, string jsonBody, CancellationToken ct = default)
        {
            var (status, body) = await PostOnceAsync(prefix, route, jsonBody, ct).ConfigureAwait(false);
            if (NeedsRefresh(status, body))
            {
                if (await TryRefreshAsync(ct).ConfigureAwait(false))
                    (status, body) = await PostOnceAsync(prefix, route, jsonBody, ct).ConfigureAwait(false);

                // Refresh token dead too (e.g. after the 12 h JWT expired and refresh was rejected): without
                // this the process-wide session would answer 401 forever. Drop it so the next task tick logs
                // in once again (login failures are still rate-limited by GetSharedAsync's backoff).
                if (NeedsRefresh(status, body) && _isShared)
                    InvalidateShared(this);
            }
            return (status, body);
        }

        private async Task<(HttpStatusCode, string)> PostOnceAsync(
            string prefix, string route, string jsonBody, CancellationToken ct)
        {
            using var content = new StringContent(jsonBody, Encoding.UTF8, "application/json");
            using var resp = await Http.PostAsync($"{BaseUrl}{prefix}{route}", content, ct).ConfigureAwait(false);
            var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            return (resp.StatusCode, body);
        }

        internal static bool NeedsRefresh(HttpStatusCode status, string body)
        {
            if (status == HttpStatusCode.Unauthorized) return true;
            // SOP: renew on HTTP 401 or envelope messageCode 401/402/407 (sometimes sent with HTTP 200,
            // as a number or a numeric string).
            try
            {
                using var doc = JsonDocument.Parse(body);
                if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                    doc.RootElement.TryGetProperty("messageCode", out var mc))
                {
                    int code = 0;
                    if (mc.ValueKind == JsonValueKind.Number) mc.TryGetInt32(out code);
                    else if (mc.ValueKind == JsonValueKind.String)
                        int.TryParse(mc.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out code);
                    return code is 401 or 402 or 407;
                }
            }
            catch { /* non-JSON (e.g. CSV) — not an auth envelope */ }
            return false;
        }

        /// <summary>
        /// Exchange the embedded refresh token for a new access token:
        /// POST /api/Authen/verify-refresh-token { token: refreshToken } → { data:{ token, refreshToken } }.
        /// Serialised so concurrent callers refresh once. Returns false if no refresh token / call failed.
        /// </summary>
        public async Task<bool> TryRefreshAsync(CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(RefreshToken)) return false;
            await _refreshLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var payload = JsonSerializer.Serialize(new { token = RefreshToken });
                using var content = new StringContent(payload, Encoding.UTF8, "application/json");
                using var resp = await Http.PostAsync(
                    $"{BaseUrl}/api/Authen/verify-refresh-token", content, ct).ConfigureAwait(false);
                var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                if (!resp.IsSuccessStatusCode) { _log?.Invoke($"[AQ2] refresh failed {(int)resp.StatusCode}"); return false; }

                using var doc = JsonDocument.Parse(body);
                var root = doc.RootElement;
                var holder = root.TryGetProperty("data", out var d) && d.ValueKind == JsonValueKind.Object ? d : root;
                var newAccess = holder.TryGetProperty("token", out var t) && t.ValueKind == JsonValueKind.String
                    ? t.GetString() : null;
                if (string.IsNullOrWhiteSpace(newAccess)) { _log?.Invoke("[AQ2] refresh returned no token"); return false; }

                AccessToken = newAccess!;
                if (holder.TryGetProperty("refreshToken", out var rt) && rt.ValueKind == JsonValueKind.String)
                    RefreshToken = rt.GetString();
                ApplyBearer(AccessToken);
                _log?.Invoke("[AQ2] access token refreshed");
                return true;
            }
            catch (Exception ex) { _log?.Invoke($"[AQ2] refresh exception: {ex.Message}"); return false; }
            finally { _refreshLock.Release(); }
        }

        public void Dispose()
        {
            if (_isShared) return; // owned by GetSharedAsync / InvalidateShared
            try { Http.Dispose(); } catch { }
            _refreshLock.Dispose();
        }
    }

    // =====================================================================================
    // WRITE collector — port of AquadatFast.AQtable.WritePendingToAquadatAsync (GraphQL → REST)
    // =====================================================================================
    public static class Aquadat2WriteCollector
    {
        private const string Route = "/api/Trans/PTransJsonUpdate";

        /// <summary>
        /// Build { transUpdateItems:[…], apiPlantId:0 } from the pending rows and POST it.
        /// Per-item field set is identical to the old GraphQL write (date, time, value,
        /// configparam_id, trans_type, flag_value) — see handoff 03_trans_update.md §Porting.
        /// Throws unless the server returns success==true (and statusCode "C").
        /// </summary>
        public static async Task WritePendingAsync(
            Aquadat2Session session,
            IReadOnlyList<AquadatFastCli.AQtable.PendingRow> rows,
            CancellationToken ct = default)
        {
            if (rows.Count == 0) return;

            var items = rows.Select(r =>
            {
                // ts may be "yyyy-MM-dd HH:mm" or "yyyy-MM-dd HH:mm:ss"; the server wants a full ISO
                // datetime in `date` but keys the slot by `time` ("HH:mm") — mirror the capture.
                var datePart = r.Ts.Length >= 10 ? r.Ts[..10] : r.Ts;
                var time = r.Ts.Length >= 16 ? r.Ts.Substring(11, 5) : "00:00";
                // Full ISO datetime for `date`; the slot is keyed by `time` (HH:mm). Use the ts seconds
                // when present ("yyyy-MM-dd HH:mm:ss"), else default to :00.
                var hms = r.Ts.Length >= 19 ? r.Ts.Substring(11, 8)
                        : r.Ts.Length >= 16 ? r.Ts.Substring(11, 5) + ":00"
                        : "00:00:00";
                var dateIso = datePart + "T" + hms;
                var value = r.Value.HasValue
                    ? r.Value.Value.ToString(CultureInfo.InvariantCulture)
                    : (r.ValueText ?? "");
                return new Dictionary<string, object?>
                {
                    ["date"] = dateIso,
                    ["time"] = time,
                    ["value"] = value,                 // STRING
                    ["configparam_id"] = r.ConfigId,   // NUMBER
                    ["trans_type"] = r.TransType,
                    ["flag_value"] = "0",
                };
            }).ToList();

            var payload = JsonSerializer.Serialize(new { transUpdateItems = items, apiPlantId = 0 });

            var (status, body) = await session.PostJsonAsync(
                Aquadat2Session.ApiBackend, Route, payload, ct).ConfigureAwait(false);

            if ((int)status is < 200 or >= 300)
                throw new InvalidOperationException($"aquadat2 write HTTP {(int)status}: {Trim(body, 300)}");

            bool success = false;
            string? statusCode = null, statusMsg = null;
            try
            {
                using var doc = JsonDocument.Parse(body);
                var root = doc.RootElement;
                if (root.TryGetProperty("success", out var s)) success = s.ValueKind == JsonValueKind.True;
                if (root.TryGetProperty("data", out var d) && d.ValueKind == JsonValueKind.Object)
                {
                    if (d.TryGetProperty("statusCode", out var sc)) statusCode = sc.GetString();
                    if (d.TryGetProperty("statusMessage", out var sm)) statusMsg = sm.GetString();
                }
            }
            catch (Exception ex) { throw new InvalidOperationException($"aquadat2 write: bad response: {ex.Message}; body={Trim(body, 300)}"); }

            // SOP §การบันทึกข้อมูล: saved only when success == true AND data.statusCode == "C".
            if (!success || !string.Equals(statusCode, "C", StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException($"aquadat2 write rejected: statusCode={statusCode} msg={statusMsg} body={Trim(body, 300)}");
        }

        private static string Trim(string s, int n) => s.Length <= n ? s : s.Substring(0, n) + "…";
    }

    // =====================================================================================
    // READ collector — master CSV cache + tagId→ConfigParamId resolver + raw-data paging
    // =====================================================================================
    public static class Aquadat2ReadCollector
    {
        private static readonly string[] MasterEndpoints =
        {
            "PExportConfigParam", "PExportEquipment", "PExportParam", "PExportMeasure",
            "PExportWtmPlant", "PExportWtmStation", "PExportStationType",
            "PExportEquipmentType", "PExportTimeType", "PExportEquipmentGroup",
        };

        // ---------- master CSV cache → aqtable.db -------------------------------------------------

        /// <summary>
        /// Fetch the 10 PExport* master CSVs and rebuild the <c>aqtable</c> join table used by the
        /// engine's meta lookup (config_/aqtable.db). Mirrors the old join (key = ConfigParamId):
        ///   ConfigParam → Equipment → (Plant, Station → StationType), Param → Measure.
        /// Returns the number of aqtable rows written.
        /// </summary>
        public static async Task<int> RebuildAqtableDbAsync(
            Aquadat2Session session, string aqtableDbPath, Action<string>? log = null, CancellationToken ct = default)
        {
            var csv = new Dictionary<string, List<Dictionary<string, string>>>(StringComparer.OrdinalIgnoreCase);
            foreach (var ep in MasterEndpoints)
            {
                var (status, body) = await session.PostJsonAsync(
                    Aquadat2Session.ApiData, "/api/Master/" + ep, "{}", ct).ConfigureAwait(false);
                if ((int)status is < 200 or >= 300)
                {
                    log?.Invoke($"[AQ2] master {ep} HTTP {(int)status} — skipped");
                    csv[ep] = new();
                    continue;
                }
                csv[ep] = ParseCsv(body);
                log?.Invoke($"[AQ2] master {ep}: {csv[ep].Count} rows");
            }

            // Index the lookups by their primary key.
            var equipment = Index(csv["PExportEquipment"], "EquipmentId");
            var param = Index(csv["PExportParam"], "ParamId");
            var measure = Index(csv["PExportMeasure"], "MeasureId");
            var plant = Index(csv["PExportWtmPlant"], "PlantId");
            var station = Index(csv["PExportWtmStation"], "StationId");
            var stationType = Index(csv["PExportStationType"], "StationTypeId");

            Directory.CreateDirectory(Path.GetDirectoryName(aqtableDbPath)!);
            await using var conn = new SqliteConnection($"Data Source={aqtableDbPath};");
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using (var create = conn.CreateCommand())
            {
                create.CommandText = @"
DROP TABLE IF EXISTS aqtable;
CREATE TABLE aqtable(
    configparam_id  INTEGER PRIMARY KEY,
    equipment_id    INTEGER,
    param_id        INTEGER,
    plant_id        INTEGER,
    station_id      INTEGER,
    plant_en        TEXT,
    station_name    TEXT,
    station_code    TEXT,
    stationtype_code TEXT,
    Param_name      TEXT,
    equipment_name  TEXT,
    measure_th      TEXT
);";
                await create.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            int written = 0;
            await using var tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
            await using (var ins = conn.CreateCommand())
            {
                ins.Transaction = tx;
                ins.CommandText = @"
INSERT OR REPLACE INTO aqtable
(configparam_id, equipment_id, param_id, plant_id, station_id,
 plant_en, station_name, station_code, stationtype_code, Param_name, equipment_name, measure_th)
VALUES ($cfg,$eq,$pr,$pl,$st,$plen,$stn,$stc,$stt,$prn,$eqn,$meas);";
                var pCfg = ins.Parameters.Add("$cfg", SqliteType.Integer);
                var pEq = ins.Parameters.Add("$eq", SqliteType.Integer);
                var pPr = ins.Parameters.Add("$pr", SqliteType.Integer);
                var pPl = ins.Parameters.Add("$pl", SqliteType.Integer);
                var pSt = ins.Parameters.Add("$st", SqliteType.Integer);
                var pPlen = ins.Parameters.Add("$plen", SqliteType.Text);
                var pStn = ins.Parameters.Add("$stn", SqliteType.Text);
                var pStc = ins.Parameters.Add("$stc", SqliteType.Text);
                var pStt = ins.Parameters.Add("$stt", SqliteType.Text);
                var pPrn = ins.Parameters.Add("$prn", SqliteType.Text);
                var pEqn = ins.Parameters.Add("$eqn", SqliteType.Text);
                var pMeas = ins.Parameters.Add("$meas", SqliteType.Text);

                foreach (var cp in csv["PExportConfigParam"])
                {
                    var cfgId = cp.GetValueOrDefault("ConfigParamId", "");
                    if (string.IsNullOrWhiteSpace(cfgId)) continue;
                    var eqId = cp.GetValueOrDefault("EquipmentId", "");
                    var prId = cp.GetValueOrDefault("ParamId", "");

                    equipment.TryGetValue(eqId, out var eq);
                    param.TryGetValue(prId, out var pr);

                    var plId = eq?.GetValueOrDefault("PlantId", "") ?? "";
                    var stId = eq?.GetValueOrDefault("StationId", "") ?? "";
                    plant.TryGetValue(plId, out var pl);
                    station.TryGetValue(stId, out var st);
                    var sttId = st?.GetValueOrDefault("StationTypeId", "") ?? "";
                    stationType.TryGetValue(sttId, out var stt);
                    var measId = pr?.GetValueOrDefault("MeasureId", "") ?? "";
                    measure.TryGetValue(measId, out var meas);

                    pCfg.Value = LongOrNull(cfgId);
                    pEq.Value = LongOrNull(eqId);
                    pPr.Value = LongOrNull(prId);
                    pPl.Value = LongOrNull(plId);
                    pSt.Value = LongOrNull(stId);
                    pPlen.Value = (object?)pl?.GetValueOrDefault("PlantNameEn", "") ?? DBNull.Value;
                    pStn.Value = (object?)st?.GetValueOrDefault("StationNameTh", "") ?? DBNull.Value;
                    pStc.Value = (object?)st?.GetValueOrDefault("StationCode", "") ?? DBNull.Value;
                    pStt.Value = (object?)stt?.GetValueOrDefault("StationTypeCode", "") ?? DBNull.Value;
                    pPrn.Value = (object?)(pr?.GetValueOrDefault("ParamNameTh", "") ?? pr?.GetValueOrDefault("ParamNameEn", "")) ?? DBNull.Value;
                    pEqn.Value = (object?)(eq?.GetValueOrDefault("EquipmentNameEn", "") ?? eq?.GetValueOrDefault("EquipmentNameTh", "")) ?? DBNull.Value;
                    pMeas.Value = (object?)meas?.GetValueOrDefault("MeasureTh", "") ?? DBNull.Value;

                    await ins.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    written++;
                }
            }
            await tx.CommitAsync(ct).ConfigureAwait(false);
            log?.Invoke($"[AQ2] aqtable rebuilt: {written} rows → {aqtableDbPath}");
            return written;
        }

        // ---------- tagId path ↔ ConfigParamId resolver -------------------------------------------
        // Raw rows key on a tag PATH (e.g. "/Bangkhen/Redundant/DP1D..."); masters key on numeric
        // ConfigParamId. VERIFIED 2026-11-20 (RunResolveProbeAsync, plant 1): decoding the path against
        // EquipmentCode/ParamCode does NOT work (exact matches = 0). The mapping is instead supplied by
        // the per-plant tag catalogue PGenRawdataTagList, whose `id` field IS the ConfigParamId
        // (1412/1442 = 97.9% of plant-1 tags are valid ConfigParamIds). So the resolver is built per
        // plant from that endpoint: full tagId path → id → ConfigParamId.

        public sealed class TagResolver
        {
            // full tagId path  →  configparam_id (from PGenRawdataTagList)
            private readonly Dictionary<string, int> _byTag = new(StringComparer.OrdinalIgnoreCase);
            public int Count => _byTag.Count;

            /// <summary>
            /// Build the tagId→ConfigParamId map for a plant from PGenRawdataTagList. Only keeps ids
            /// that exist in <paramref name="validConfigParamIds"/> when that set is supplied (drops the
            /// ~2% of tags whose id has no config row); pass null to keep every id.
            /// </summary>
            public static async Task<TagResolver> BuildFromTagListAsync(
                Aquadat2Session session, int plantId, HashSet<int>? validConfigParamIds = null,
                CancellationToken ct = default)
            {
                var r = new TagResolver();
                var (status, body) = await session.PostJsonAsync(Aquadat2Session.ApiData,
                    "/api/AqdDataDim/PGenRawdataTagList",
                    $"{{\"plantId\":{plantId},\"tagId\":\"\"}}", ct).ConfigureAwait(false);
                if ((int)status is < 200 or >= 300) return r;
                using var doc = JsonDocument.Parse(body);
                if (!doc.RootElement.TryGetProperty("data", out var arr) || arr.ValueKind != JsonValueKind.Array)
                    return r;
                foreach (var t in arr.EnumerateArray())
                {
                    var tag = Str(t, "tagId");
                    if (string.IsNullOrWhiteSpace(tag)) continue;
                    if (!t.TryGetProperty("id", out var idv) || !idv.TryGetInt32(out var id)) continue;
                    if (validConfigParamIds != null && !validConfigParamIds.Contains(id)) continue;
                    r._byTag[tag] = id;
                }
                return r;
            }

            /// <summary>Resolve a raw-row tagId path to a ConfigParamId, or null if unknown.</summary>
            public int? Resolve(string tagId)
            {
                if (!string.IsNullOrWhiteSpace(tagId) && _byTag.TryGetValue(tagId, out var cfg)) return cfg;
                return null;
            }
        }

        // ---------- raw-data paging ----------------------------------------------------------------

        public sealed class RawRow
        {
            public string RawdataDtm = "";
            public string TagId = "";
            public string Value = "";
            public string Quality = "";
            public string Datatype = "";
        }

        /// <summary>
        /// Page PDim01RawDataList for a plant+station over [start,end) (Gregorian, yyyy-MM-dd HH:mm).
        /// Returns every row across all pages.
        /// </summary>
        public static async Task<List<RawRow>> FetchRawAsync(
            Aquadat2Session session, int plantId, int stationId,
            DateTime start, DateTime end, int pageSize = 500, CancellationToken ct = default,
            int maxPages = 200, Action<string>? log = null)
        {
            var rows = new List<RawRow>();
            int page = 1, totalPage = 1;
            do
            {
                if (page > maxPages) { log?.Invoke($"  [raw] page cap {maxPages} hit — stopping"); break; }
                log?.Invoke($"  [raw] fetching page {page} (have {rows.Count} rows)…");
                var body = string.Format(CultureInfo.InvariantCulture,
                    "{{\"gridCriteria\":{{\"page\":{0},\"pageSize\":{1}}},\"keyword\":\"\"," +
                    "\"plantId\":{2},\"stationId\":{3}," +
                    "\"datetimeStart\":\"{4:yyyy-MM-dd HH:mm}\",\"datetimeEnd\":\"{5:yyyy-MM-dd HH:mm}\"}}",
                    page, pageSize, plantId, stationId, start, end);

                var (status, resp) = await session.PostJsonAsync(
                    Aquadat2Session.ApiData, "/api/AqdDataDim/PDim01RawDataList", body, ct).ConfigureAwait(false);
                if ((int)status is < 200 or >= 300)
                    throw new InvalidOperationException($"PDim01RawDataList HTTP {(int)status}");

                using var doc = JsonDocument.Parse(resp);
                var root = doc.RootElement;
                if (root.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Array)
                {
                    foreach (var it in items.EnumerateArray())
                        rows.Add(new RawRow
                        {
                            RawdataDtm = Str(it, "rawdataDtm"),
                            TagId = Str(it, "tagId"),
                            Value = Str(it, "value"),
                            Quality = Str(it, "quality"),
                            Datatype = Str(it, "datatype"),
                        });
                }
                if (root.TryGetProperty("gridCriteria", out var gc) && gc.ValueKind == JsonValueKind.Object
                    && gc.TryGetProperty("totalPage", out var tp) && tp.ValueKind == JsonValueKind.Number)
                    totalPage = tp.GetInt32();
                page++;
            } while (page <= totalPage && totalPage > 0);
            return rows;
        }

        /// <summary>Quality code 192 is "good" on this system; feed only good samples to the alarm engine.</summary>
        public static bool IsGoodQuality(string? quality) =>
            string.IsNullOrEmpty(quality) || quality.Trim() == "192";

        // ---------- station meta from the rebuilt aqtable.db --------------------------------------

        /// <summary>configId → (plantId, stationtype_code, station_code) from config_/aqtable.db.</summary>
        public static Dictionary<int, (int PlantId, string StationType, string StationCode)> LoadConfigMeta(string aqtableDbPath)
        {
            var meta = new Dictionary<int, (int, string, string)>();
            if (!File.Exists(aqtableDbPath)) return meta;
            using var conn = new SqliteConnection($"Data Source={aqtableDbPath};");
            conn.Open();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT configparam_id, plant_id, stationtype_code, station_code FROM aqtable;";
            using var rdr = cmd.ExecuteReader();
            while (rdr.Read())
            {
                if (rdr.IsDBNull(0)) continue;
                var cfg = rdr.GetInt32(0);
                var pl = rdr.IsDBNull(1) ? 0 : rdr.GetInt32(1);
                var stt = rdr.IsDBNull(2) ? "" : rdr.GetString(2);
                var stc = rdr.IsDBNull(3) ? "" : rdr.GetString(3);
                meta[cfg] = (pl, stt, stc);
            }
            return meta;
        }

        // ---------- production ingest: raw rows → narrow_v2 / FWS_v2 ------------------------------

        /// <summary>
        /// Collect one plant+station window into data.db. Resolves each raw row's tagId → ConfigParamId
        /// via <paramref name="resolver"/>, drops bad-quality samples, routes FWS stations to
        /// AQ_readings_FWS_v2 and everything else to AQ_readings_narrow_v2 (synced=1 — server-sourced).
        /// Returns (inserted, skippedUnresolved, skippedBadQuality).
        /// </summary>
        public static async Task<(int inserted, int unresolved, int badQuality)> IngestStationAsync(
            Aquadat2Session session, string dataDbPath, TagResolver resolver,
            Dictionary<int, (int PlantId, string StationType, string StationCode)> meta,
            int plantId, int stationId, DateTime start, DateTime end,
            Action<string>? log = null, CancellationToken ct = default)
        {
            var raw = await FetchRawAsync(session, plantId, stationId, start, end, 500, ct, log: log).ConfigureAwait(false);
            int inserted = 0, unresolved = 0, bad = 0;

            await using var conn = new SqliteConnection($"Data Source={dataDbPath};Cache=Shared;Pooling=True;");
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await using var tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            async Task UpsertAsync(string table, string ts, string transType, int cfg, string station, double? val, string? valText)
            {
                // narrow_v2 carries a `synced` flag (server-sourced rows are already synced=1);
                // FWS_v2 has no such column.
                bool hasSynced = table == "AQ_readings_narrow_v2";
                var cols = hasSynced
                    ? "(ts, trans_type, plant_id, configID, station, header, value, value_text, updated_at, synced)"
                    : "(ts, trans_type, plant_id, configID, station, header, value, value_text, updated_at)";
                var vals = hasSynced
                    ? "($ts,$type,$plant,$cfg,$station,'',$val,$valtxt,datetime('now','+7 hours'),1)"
                    : "($ts,$type,$plant,$cfg,$station,'',$val,$valtxt,datetime('now','+7 hours'))";
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = $@"
INSERT INTO {table} {cols}
VALUES {vals}
ON CONFLICT(ts, configID, plant_id, trans_type) DO UPDATE SET
  value = COALESCE(excluded.value, value),
  value_text = COALESCE(excluded.value_text, value_text),
  updated_at = excluded.updated_at;";
                cmd.Parameters.AddWithValue("$ts", ts);
                cmd.Parameters.AddWithValue("$type", transType);
                cmd.Parameters.AddWithValue("$plant", plantId);
                cmd.Parameters.AddWithValue("$cfg", cfg);
                cmd.Parameters.AddWithValue("$station", station);
                cmd.Parameters.AddWithValue("$val", val.HasValue ? (object)val.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("$valtxt", (object?)valText ?? DBNull.Value);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            foreach (var r in raw)
            {
                ct.ThrowIfCancellationRequested();
                var cfg = resolver.Resolve(r.TagId);
                if (cfg is null) { unresolved++; continue; }
                if (!IsGoodQuality(r.Quality)) { bad++; continue; }

                meta.TryGetValue(cfg.Value, out var m);
                var stType = string.IsNullOrWhiteSpace(m.StationType) ? "" : m.StationType.ToUpperInvariant();
                var table = stType == "FWS" ? "AQ_readings_FWS_v2" : "AQ_readings_narrow_v2";
                var ts = NormalizeTs(r.RawdataDtm);
                double? num = double.TryParse(r.Value, NumberStyles.Any, CultureInfo.InvariantCulture, out var d) ? d : null;
                var valText = num.HasValue ? null : r.Value;
                await UpsertAsync(table, ts, stType, cfg.Value, m.StationCode ?? "", num, valText).ConfigureAwait(false);
                inserted++;
            }
            await tx.CommitAsync(ct).ConfigureAwait(false);
            log?.Invoke($"  station {stationId}: inserted {inserted}, unresolved {unresolved}, bad-quality {bad}");
            return (inserted, unresolved, bad);
        }

        /// <summary>ISO "yyyy-MM-ddTHH:mm:ss" → "yyyy-MM-dd HH:mm:ss" (narrow_v2 ts format).</summary>
        private static string NormalizeTs(string iso)
        {
            if (string.IsNullOrWhiteSpace(iso)) return iso;
            return iso.Replace('T', ' ');
        }

        // ---------- helpers ------------------------------------------------------------------------

        internal static List<Dictionary<string, string>> ParseCsv(string body)
        {
            var outRows = new List<Dictionary<string, string>>();
            if (string.IsNullOrWhiteSpace(body)) return outRows;
            var lines = body.Replace("\r\n", "\n").Split('\n', StringSplitOptions.RemoveEmptyEntries);
            if (lines.Length < 2) return outRows;
            var header = SplitCsv(lines[0]).Select(h => h.Trim()).ToArray();
            for (int i = 1; i < lines.Length; i++)
            {
                var cells = SplitCsv(lines[i]);
                var row = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                for (int c = 0; c < header.Length && c < cells.Length; c++)
                    row[header[c]] = cells[c].Trim();
                outRows.Add(row);
            }
            return outRows;
        }

        private static Dictionary<string, Dictionary<string, string>> Index(
            List<Dictionary<string, string>> rows, string keyCol)
        {
            var d = new Dictionary<string, Dictionary<string, string>>(StringComparer.OrdinalIgnoreCase);
            foreach (var r in rows)
            {
                var k = r.GetValueOrDefault(keyCol, "");
                if (!string.IsNullOrWhiteSpace(k)) d[k] = r;
            }
            return d;
        }

        private static object LongOrNull(string? s) =>
            long.TryParse((s ?? "").Trim(), out var n) ? n : (object)DBNull.Value;

        private static string Str(JsonElement o, string name) =>
            o.TryGetProperty(name, out var v) && v.ValueKind != JsonValueKind.Null ? (v.ToString() ?? "") : "";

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

        // =====================================================================================
        // Probes (reachable from Program.cs arg dispatch) — read-only unless --send is passed
        // =====================================================================================

        /// <summary>--probe-aq2-resolve: fetch the masters + a day of raw rows, build the tagId→config
        /// map, and report the match rate so the path grammar can be confirmed (handoff option 1+2).</summary>
        public static async Task<int> RunResolveProbeAsync(CancellationToken ct = default)
        {
            Console.WriteLine("=== Aquadat2 RESOLVE probe (tagId ↔ ConfigParamId) ===");
            using var session = await Aquadat2Session.OpenAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false);
            if (session is null) { Console.WriteLine("! login failed."); return 2; }
            Console.WriteLine("  login OK.\n");

            async Task<List<Dictionary<string, string>>> Master(string ep)
            {
                var (_, b) = await session.PostJsonAsync(Aquadat2Session.ApiData, "/api/Master/" + ep, "{}", ct).ConfigureAwait(false);
                var rows = ParseCsv(b);
                Console.WriteLine($"  {ep}: {rows.Count} rows");
                return rows;
            }

            var configParam = await Master("PExportConfigParam");
            var validCfg = new HashSet<int>(configParam
                .Select(c => int.TryParse(c.GetValueOrDefault("ConfigParamId", ""), out var n) ? n : -1)
                .Where(n => n > 0));

            // sample a plant/station from the station master and pull recent raw rows
            var stations = await Master("PExportWtmStation");
            var first = stations.FirstOrDefault();
            int plantId = int.TryParse(first?.GetValueOrDefault("PlantId", "1"), out var p) ? p : 1;
            int stationId = int.TryParse(first?.GetValueOrDefault("StationId", "1"), out var s) ? s : 1;

            // VERIFIED mapping: tagId path → PGenRawdataTagList.id → ConfigParamId (not path-decoding).
            var resolver = await TagResolver.BuildFromTagListAsync(session, plantId, validCfg, ct).ConfigureAwait(false);
            Console.WriteLine($"  resolver (tagId→configparam, plant {plantId}): {resolver.Count} tags\n");
            Console.WriteLine($"  sampling plantId={plantId} stationId={stationId} over last 2h");

            var now = DateTime.Now;
            List<RawRow> raw;
            try
            {
                raw = await FetchRawAsync(session, plantId, stationId, now.AddHours(-2), now, 200, ct,
                    maxPages: 20, log: Console.WriteLine).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"  ! raw fetch failed: {ex.GetType().Name}: {ex.Message}");
                return 4;
            }
            Console.WriteLine($"  raw rows: {raw.Count}");

            int matched = 0; var misses = new List<string>();
            foreach (var r in raw)
            {
                if (resolver.Resolve(r.TagId) is int) matched++;
                else if (misses.Count < 10) misses.Add(r.TagId);
            }
            double pct = raw.Count == 0 ? 0 : 100.0 * matched / raw.Count;
            Console.WriteLine($"\n  MATCHED {matched}/{raw.Count} raw tagIds to a ConfigParamId ({pct:F1}%)");
            if (misses.Count > 0)
            {
                Console.WriteLine("  sample unmatched tagIds (tag absent from PGenRawdataTagList or id not a ConfigParamId):");
                foreach (var m in misses) Console.WriteLine("    " + m);
            }
            Console.WriteLine("\n(Mapping = tagId path → PGenRawdataTagList.id → ConfigParamId.)");
            return 0;
        }

        /// <summary>--probe-aq2-collect: rebuild aqtable.db from the masters (read-only). Reports row counts.</summary>
        public static async Task<int> RunCollectProbeAsync(CancellationToken ct = default)
        {
            Console.WriteLine("=== Aquadat2 COLLECT probe (rebuild aqtable.db) ===");
            using var session = await Aquadat2Session.OpenAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false);
            if (session is null) { Console.WriteLine("! login failed."); return 2; }

            var outPath = Path.Combine(AppContext.BaseDirectory, "config_", "aqtable.db");
            var n = await RebuildAqtableDbAsync(session, outPath, Console.WriteLine, ct).ConfigureAwait(false);
            Console.WriteLine($"\n=== DONE — {n} aqtable rows at {outPath} ===");
            return n > 0 ? 0 : 3;
        }

        /// <summary>--probe-aq2-ingest [plantId stationId]: resolve + ingest a 2 h window into data.db
        /// (reads PROD, writes only the LOCAL data.db — no PROD mutation). Defaults to plant 1 station 6.</summary>
        public static async Task<int> RunIngestProbeAsync(CancellationToken ct = default)
        {
            var args = Environment.GetCommandLineArgs();
            int ArgInt(int i, int def) => i < args.Length && int.TryParse(args[i], out var v) ? v : def;
            int idx = Array.FindIndex(args, a => string.Equals(a, "--probe-aq2-ingest", StringComparison.OrdinalIgnoreCase));
            int plantId = ArgInt(idx + 1, 1), stationId = ArgInt(idx + 2, 6);

            Console.WriteLine($"=== Aquadat2 INGEST probe (plant {plantId}, station {stationId}) ===");
            using var session = await Aquadat2Session.OpenAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false);
            if (session is null) { Console.WriteLine("! login failed."); return 2; }

            var aqtablePath = Path.Combine(AppContext.BaseDirectory, "config_", "aqtable.db");
            if (!File.Exists(aqtablePath))
            {
                Console.WriteLine("  aqtable.db missing — rebuilding from masters first…");
                await RebuildAqtableDbAsync(session, aqtablePath, Console.WriteLine, ct).ConfigureAwait(false);
            }
            var meta = LoadConfigMeta(aqtablePath);
            Console.WriteLine($"  config meta: {meta.Count} entries");

            var validCfg = new HashSet<int>(meta.Keys);
            var resolver = await TagResolver.BuildFromTagListAsync(session, plantId, validCfg, ct).ConfigureAwait(false);
            Console.WriteLine($"  resolver: {resolver.Count} tags for plant {plantId}");

            var dataDb = Path.Combine(AppContext.BaseDirectory, "data.db");
            AquadatFastCli.AQtable.Initialize(dataDb);

            var now = DateTime.Now;
            var (ins, unres, bad) = await IngestStationAsync(session, dataDb, resolver, meta,
                plantId, stationId, now.AddMinutes(-20), now, Console.WriteLine, ct).ConfigureAwait(false);
            Console.WriteLine($"\n=== DONE — inserted {ins}, unresolved {unres}, bad-quality {bad} into {dataDb} ===");
            return ins > 0 ? 0 : 3;
        }
    }
}
