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
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — input box (design 07 §3.1, §8 step 3).
    // Value slots: aq2_latest, aq2_series, http, sqlite, const. Every endpoint, tag, URL, query and
    // JSON path comes from cb_source.params_json + cb_signal; nothing plant-specific lives here.
    // Sources return values in the source's own units; cb_signal.scale is applied by CbInputBox.
    // =====================================================================================

    /// <summary>One value. Status/Quality are passed through when the source has them (AQ2: status, q).</summary>
    public sealed record ValuePoint(DateTimeOffset T, double Value, string? Status = null, int? Quality = null);

    public interface IValueSource
    {
        string Code { get; }
        string SlotType { get; }
        /// <summary>Latest value for this signal at <paramref name="at"/>; null = not available (see LastError).</summary>
        Task<ValuePoint?> GetAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct);
        string? LastError { get; }
    }

    /// <summary>Sources that can return history (FSNL seed, averages for the checker).</summary>
    public interface ISeriesSource : IValueSource
    {
        Task<IReadOnlyList<ValuePoint>> GetSeriesAsync(CbSignalRow signal, DateTimeOffset from, DateTimeOffset to, CancellationToken ct);
        /// <summary>Last <c>seed_count</c> points before <paramref name="at"/> (inclusive).</summary>
        Task<IReadOnlyList<ValuePoint>> GetSeedAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct);
    }

    /// <summary>Runtime services for sources (injectable for tests).</summary>
    public sealed class CbSourceContext
    {
        private static readonly HttpClient SharedHttp = new(new SocketsHttpHandler
        {
            PooledConnectionLifetime = TimeSpan.FromMinutes(5),
        }) { Timeout = Timeout.InfiniteTimeSpan }; // per-request timeout from params

        public HttpClient Http { get; init; } = SharedHttp;
        public Func<DateTimeOffset> Now { get; init; } = () => DateTimeOffset.Now;
        public Func<TimeSpan, CancellationToken, Task> Delay { get; init; } = Task.Delay;
        /// <summary>sqlite slot: "data" / "history" → file path.</summary>
        public Func<string, string> DbPath { get; init; } = db => db switch
        {
            "data" => MetricsDb.DbPath,
            "history" => MetricHistoryStore.HistoryDbPath,
            _ => throw new ArgumentException($"unknown db '{db}'"),
        };
        public Action<string>? Log { get; init; }
    }

    // ------------------------------------------------------------------ shared helpers

    internal static class CbInputUtil
    {
        public static readonly string[] TsFormats =
        {
            "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm", "yyyy-MM-ddTHH:mm:ss", "yyyy-MM-ddTHH:mm:ss.FFFFFFF", "yyyy-MM-ddTHH:mm",
        };

        /// <summary>Timestamp without offset = source local time (utc_offset_min); with offset = as given.</summary>
        public static DateTimeOffset? ParseTs(string? s, TimeSpan offset)
        {
            if (string.IsNullOrWhiteSpace(s)) return null;
            s = s.Trim();
            if (DateTime.TryParseExact(s, TsFormats, CultureInfo.InvariantCulture, DateTimeStyles.None, out var local))
                return new DateTimeOffset(DateTime.SpecifyKind(local, DateTimeKind.Unspecified), offset);
            if (DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.None, out var dto))
                return dto;
            return null;
        }

        public static string FormatMinute(DateTimeOffset t, TimeSpan offset)
            => t.ToOffset(offset).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);

        public static double? Number(JsonElement e) => e.ValueKind switch
        {
            JsonValueKind.Number => e.GetDouble(),
            JsonValueKind.String when double.TryParse(e.GetString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) => d,
            JsonValueKind.True => 1,
            JsonValueKind.False => 0,
            _ => null,
        };

        public static string Join(string baseUrl, string path)
            => baseUrl.TrimEnd('/') + "/" + path.TrimStart('/');

        public static TimeSpan Offset(JsonElement p)
            => TimeSpan.FromMinutes(p.TryGetProperty("utc_offset_min", out var o) ? o.GetDouble() : 0);

        public static int Int(JsonElement p, string name, int fallback)
            => p.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetInt32() : fallback;

        public static double Dbl(JsonElement p, string name, double fallback)
            => p.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : fallback;

        public static string? Str(JsonElement p, string name)
            => p.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

        public static string Req(JsonElement p, string name, string slot)
            => Str(p, name) ?? throw new FormatException($"{slot} params: '{name}' is required");

        public static HashSet<string>? StrSet(JsonElement p, string name)
            => p.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Array
                ? v.EnumerateArray().Select(x => x.GetString() ?? "").ToHashSet(StringComparer.OrdinalIgnoreCase)
                : null;

        /// <summary>GET/POST with per-request timeout; retries network errors and 5xx, stops on 4xx.</summary>
        public static async Task<(int Status, string Body)> SendAsync(
            CbSourceContext ctx, HttpMethod method, string url, string? body, IReadOnlyDictionary<string, string>? headers,
            int timeoutMs, int maxRetries, CancellationToken ct)
        {
            Exception? lastEx = null;
            for (var attempt = 0; attempt <= maxRetries; attempt++)
            {
                if (attempt > 0) await ctx.Delay(TimeSpan.FromSeconds(2 * attempt), ct).ConfigureAwait(false);
                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                cts.CancelAfter(timeoutMs);
                try
                {
                    using var req = new HttpRequestMessage(method, url);
                    if (body != null) req.Content = new StringContent(body, Encoding.UTF8, "application/json");
                    if (headers != null) foreach (var (k, v) in headers) req.Headers.TryAddWithoutValidation(k, v);
                    using var resp = await ctx.Http.SendAsync(req, cts.Token).ConfigureAwait(false);
                    var text = await resp.Content.ReadAsStringAsync(cts.Token).ConfigureAwait(false);
                    var code = (int)resp.StatusCode;
                    if (code >= 500 && attempt < maxRetries) { lastEx = new HttpRequestException($"HTTP {code}"); continue; }
                    return (code, text);
                }
                catch (Exception ex) when (ex is HttpRequestException || (ex is OperationCanceledException && !ct.IsCancellationRequested))
                {
                    lastEx = ex is OperationCanceledException ? new TimeoutException($"timeout after {timeoutMs} ms") : ex;
                }
            }
            throw new HttpRequestException($"{method} {url} failed: {lastEx?.Message}", lastEx);
        }

        public static string ErrorText(int status, string body)
        {
            try
            {
                using var d = JsonDocument.Parse(body);
                if (d.RootElement.ValueKind == JsonValueKind.Object && d.RootElement.TryGetProperty("error", out var e))
                    return $"HTTP {status}: {e}";
            }
            catch (JsonException) { /* not JSON */ }
            return $"HTTP {status}: {(body.Length > 200 ? body[..200] : body)}";
        }
    }

    /// <summary>JSON path subset: $, .name, ['name'], [index].</summary>
    public static class CbJsonPath
    {
        private static readonly Regex Token = new(@"\G(?:\.(?<n>[A-Za-z_][A-Za-z0-9_]*)|\['(?<q>[^']*)'\]|\[(?<i>\d+)\])",
            RegexOptions.CultureInvariant);

        public static bool TrySelect(JsonElement root, string path, out JsonElement result)
        {
            result = root;
            if (!path.StartsWith("$", StringComparison.Ordinal)) return false;
            var pos = 1;
            while (pos < path.Length)
            {
                var m = Token.Match(path, pos);
                if (!m.Success) return false;
                pos += m.Length;
                if (m.Groups["i"].Success)
                {
                    var i = int.Parse(m.Groups["i"].Value, CultureInfo.InvariantCulture);
                    if (result.ValueKind != JsonValueKind.Array || i >= result.GetArrayLength()) return false;
                    result = result[i];
                }
                else
                {
                    var name = m.Groups["n"].Success ? m.Groups["n"].Value : m.Groups["q"].Value;
                    if (result.ValueKind != JsonValueKind.Object || !result.TryGetProperty(name, out result)) return false;
                }
            }
            return true;
        }

        public static bool IsValid(string path)
        {
            if (!path.StartsWith("$", StringComparison.Ordinal)) return false;
            var pos = 1;
            while (pos < path.Length)
            {
                var m = Token.Match(path, pos);
                if (!m.Success) return false;
                pos += m.Length;
            }
            return true;
        }
    }

    // ------------------------------------------------------------------ aq2_latest

    /// <summary>
    /// GET {base_url}/{path} once per poll_sec → every tag in one call; GetAsync picks cb_signal.tag from that snapshot.
    /// Filters (from params): accept_status, min_q, silent tags are rejected.
    /// </summary>
    public sealed class Aq2LatestSource : IValueSource
    {
        public const string SlotTypeCode = "aq2_latest";
        public string Code { get; }
        public string SlotType => SlotTypeCode;
        public string? LastError { get; private set; }
        public string? SeedSource { get; }

        private readonly CbSourceContext _ctx;
        private readonly string _url;
        private readonly int _pollSec, _timeoutMs;
        private readonly TimeSpan _offset;
        private readonly HashSet<string>? _acceptStatus;
        private readonly int? _minQ;
        private readonly SemaphoreSlim _gate = new(1, 1);
        private Dictionary<string, JsonElement>? _snap;
        private DateTimeOffset _fetchedAt = DateTimeOffset.MinValue;

        public Aq2LatestSource(string code, JsonElement p, CbSourceContext ctx)
        {
            Code = code;
            _ctx = ctx;
            _url = CbInputUtil.Join(CbInputUtil.Req(p, "base_url", SlotTypeCode), CbInputUtil.Req(p, "path", SlotTypeCode));
            _pollSec = CbInputUtil.Int(p, "poll_sec", 60);
            _timeoutMs = CbInputUtil.Int(p, "timeout_ms", 10000);
            _offset = CbInputUtil.Offset(p);
            _acceptStatus = CbInputUtil.StrSet(p, "accept_status");
            _minQ = p.TryGetProperty("min_q", out var q) ? q.GetInt32() : null;
            SeedSource = CbInputUtil.Str(p, "seed_source");
        }

        public int Fetches { get; private set; }

        /// <summary>
        /// Runner poll start: drop the cached snapshot if it is within <paramref name="slackSec"/> of poll_sec,
        /// so a runner ticking every poll_sec does not get a snapshot that is a few ms "too young" and skip a minute.
        /// </summary>
        public void ExpireForPoll(double slackSec)
        {
            if (_snap != null && (_ctx.Now() - _fetchedAt).TotalSeconds >= _pollSec - slackSec)
                _fetchedAt = DateTimeOffset.MinValue;
        }

        public async Task<ValuePoint?> GetAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct)
        {
            if (string.IsNullOrEmpty(signal.Tag)) { LastError = $"signal {signal.Code}: no tag"; return null; }
            var snap = await SnapshotAsync(ct).ConfigureAwait(false);
            if (snap is null) return null;
            if (!snap.TryGetValue(signal.Tag, out var t)) { LastError = $"tag {signal.Tag} not in latest"; return null; }

            var status = t.TryGetProperty("status", out var st) ? st.GetString() : null;
            int? qv = t.TryGetProperty("q", out var qe) && qe.ValueKind == JsonValueKind.Number ? qe.GetInt32() : null;
            if (t.TryGetProperty("silent", out var si) && si.ValueKind == JsonValueKind.True)
            { LastError = $"tag {signal.Tag} silent"; return null; }
            if (_acceptStatus != null && (status is null || !_acceptStatus.Contains(status)))
            { LastError = $"tag {signal.Tag} status '{status}' not accepted"; return null; }
            if (_minQ is { } mq && (qv is null || qv < mq))
            { LastError = $"tag {signal.Tag} q={qv} < {mq}"; return null; }

            var v = t.TryGetProperty("value", out var ve) ? CbInputUtil.Number(ve) : null;
            var ts = CbInputUtil.ParseTs(t.TryGetProperty("last_ts", out var le) ? le.GetString() : null, _offset);
            if (v is null || ts is null) { LastError = $"tag {signal.Tag}: no value/last_ts"; return null; }
            return new ValuePoint(ts.Value, v.Value, status, qv);
        }

        private async Task<Dictionary<string, JsonElement>?> SnapshotAsync(CancellationToken ct)
        {
            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var now = _ctx.Now();
                if (_snap != null && (now - _fetchedAt).TotalSeconds < _pollSec) return _snap;
                try
                {
                    var (code, body) = await CbInputUtil.SendAsync(_ctx, HttpMethod.Get, _url, null, null, _timeoutMs, 0, ct)
                        .ConfigureAwait(false);
                    Fetches++;
                    if (code != 200) { LastError = CbInputUtil.ErrorText(code, body); return Stale(now); }
                    using var d = JsonDocument.Parse(body);
                    if (!d.RootElement.TryGetProperty("tags", out var tags) || tags.ValueKind != JsonValueKind.Array)
                    { LastError = "latest: no tags[]"; return Stale(now); }
                    var map = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
                    foreach (var t in tags.EnumerateArray())
                        if (t.TryGetProperty("short", out var s) && s.GetString() is { } name) map[name] = t.Clone();
                    _snap = map;
                    _fetchedAt = now;
                    LastError = null;
                    return _snap;
                }
                catch (Exception ex) when (ex is HttpRequestException or JsonException)
                {
                    LastError = ex.Message;
                    _ctx.Log?.Invoke($"[cb:{Code}] {ex.Message}");
                    return Stale(now);
                }
            }
            finally { _gate.Release(); }
        }

        /// <summary>On a failed refresh keep serving the last snapshot; the values keep their own last_ts,
        /// so the detector sees "ts did not move" and goes FSNL after stale_sec.</summary>
        private Dictionary<string, JsonElement>? Stale(DateTimeOffset now)
        {
            _fetchedAt = now; // do not hammer the API: next try after poll_sec
            return _snap;
        }
    }

    // ------------------------------------------------------------------ aq2_series

    /// <summary>
    /// GET {base_url}/{path}?tag=&amp;from=&amp;to= in chunks of chunk_hours (per-minute only up to 48 h),
    /// checks step == expect_step, retries 5xx up to max_retries, stops on 400/404.
    /// </summary>
    public sealed class Aq2SeriesSource : ISeriesSource
    {
        public const string SlotTypeCode = "aq2_series";
        public string Code { get; }
        public string SlotType => SlotTypeCode;
        public string? LastError { get; private set; }

        private readonly CbSourceContext _ctx;
        private readonly string _url;
        private readonly int _seedCount, _maxRetries, _timeoutMs;
        private readonly double _rangeHours, _chunkHours;
        private readonly string? _expectStep;
        private readonly TimeSpan _offset;

        public Aq2SeriesSource(string code, JsonElement p, CbSourceContext ctx)
        {
            Code = code;
            _ctx = ctx;
            _url = CbInputUtil.Join(CbInputUtil.Req(p, "base_url", SlotTypeCode), CbInputUtil.Req(p, "path", SlotTypeCode));
            _seedCount = CbInputUtil.Int(p, "seed_count", 30);
            _rangeHours = CbInputUtil.Dbl(p, "range_hours", 6);
            _chunkHours = CbInputUtil.Dbl(p, "chunk_hours", 48);
            _maxRetries = CbInputUtil.Int(p, "max_retries", 3);
            _timeoutMs = CbInputUtil.Int(p, "timeout_ms", 15000);
            _expectStep = CbInputUtil.Str(p, "expect_step");
            _offset = CbInputUtil.Offset(p);
        }

        public int Requests { get; private set; }

        public async Task<IReadOnlyList<ValuePoint>> GetSeriesAsync(CbSignalRow signal, DateTimeOffset from, DateTimeOffset to, CancellationToken ct)
        {
            if (string.IsNullOrEmpty(signal.Tag)) throw new InvalidOperationException($"signal {signal.Code}: no tag");
            var outp = new List<ValuePoint>();
            var cur = from;
            while (cur < to)
            {
                var nxt = cur.AddHours(_chunkHours);
                if (nxt > to) nxt = to;
                var url = _url + "?tag=" + Uri.EscapeDataString(signal.Tag)
                        + "&from=" + Uri.EscapeDataString(CbInputUtil.FormatMinute(cur, _offset))
                        + "&to=" + Uri.EscapeDataString(CbInputUtil.FormatMinute(nxt, _offset));
                var (code, body) = await CbInputUtil.SendAsync(_ctx, HttpMethod.Get, url, null, null, _timeoutMs, _maxRetries, ct)
                    .ConfigureAwait(false);
                Requests++;
                if (code != 200)
                {
                    LastError = CbInputUtil.ErrorText(code, body);
                    throw new HttpRequestException($"series {signal.Tag}: {LastError}");
                }

                using var d = JsonDocument.Parse(body);
                var root = d.RootElement;
                var step = root.TryGetProperty("step", out var se) ? se.GetString() : null;
                if (_expectStep != null && !string.Equals(step, _expectStep, StringComparison.Ordinal))
                {
                    LastError = $"series {signal.Tag}: step '{step}' != expected '{_expectStep}'";
                    throw new InvalidDataException(LastError);
                }
                if (root.TryGetProperty("points", out var pts) && pts.ValueKind == JsonValueKind.Array)
                    foreach (var pt in pts.EnumerateArray())
                    {
                        if (pt.ValueKind != JsonValueKind.Array || pt.GetArrayLength() < 2) continue;
                        var ts = CbInputUtil.ParseTs(pt[0].GetString(), _offset);
                        var v = CbInputUtil.Number(pt[1]);
                        if (ts is null || v is null || double.IsNaN(v.Value)) continue;            // null value = gap
                        if (outp.Count > 0 && ts.Value <= outp[^1].T) continue;                   // chunk seam
                        outp.Add(new ValuePoint(ts.Value, v.Value));
                    }
                cur = nxt;
            }
            LastError = null;
            return outp;
        }

        public async Task<IReadOnlyList<ValuePoint>> GetSeedAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct)
        {
            // series is per minute: ask range_hours back and keep the last seed_count points ≤ at
            var pts = await GetSeriesAsync(signal, at.AddHours(-_rangeHours), at.AddMinutes(1), ct).ConfigureAwait(false);
            return pts.Where(p => p.T <= at).TakeLast(_seedCount).ToList();
        }

        public async Task<ValuePoint?> GetAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct)
        {
            try
            {
                var pts = await GetSeriesAsync(signal, at.AddHours(-_rangeHours), at.AddMinutes(1), ct).ConfigureAwait(false);
                return pts.LastOrDefault(p => p.T <= at);
            }
            catch (Exception ex) when (ex is HttpRequestException or InvalidDataException or JsonException)
            {
                LastError = ex.Message;
                return null;
            }
        }
    }

    // ------------------------------------------------------------------ http

    /// <summary>
    /// URL template + JSON path (user setpoint API etc.). {tag} in url (URL-encoded) and body_template (JSON-escaped)
    /// is replaced with cb_signal.tag. Value: number or numeric string at json_path. Time: ts_json_path or now.
    /// Cached per tag for poll_sec.
    /// </summary>
    public sealed class HttpValueSource : IValueSource
    {
        public const string SlotTypeCode = "http";
        public string Code { get; }
        public string SlotType => SlotTypeCode;
        public string? LastError { get; private set; }

        private readonly CbSourceContext _ctx;
        private readonly string _url, _jsonPath;
        private readonly string? _tsPath, _body;
        private readonly HttpMethod _method;
        private readonly Dictionary<string, string> _headers = new(StringComparer.OrdinalIgnoreCase);
        private readonly int _pollSec, _timeoutMs, _maxRetries;
        private readonly TimeSpan _offset;
        private readonly Dictionary<string, (DateTimeOffset At, ValuePoint? P)> _cache = new(StringComparer.Ordinal);
        private readonly SemaphoreSlim _gate = new(1, 1);

        public int Requests { get; private set; }

        public HttpValueSource(string code, JsonElement p, CbSourceContext ctx)
        {
            Code = code;
            _ctx = ctx;
            _url = CbInputUtil.Req(p, "url", SlotTypeCode);
            _jsonPath = CbInputUtil.Req(p, "json_path", SlotTypeCode);
            if (!CbJsonPath.IsValid(_jsonPath)) throw new FormatException($"http params: unsupported json_path '{_jsonPath}'");
            _tsPath = CbInputUtil.Str(p, "ts_json_path");
            if (_tsPath != null && !CbJsonPath.IsValid(_tsPath)) throw new FormatException($"http params: unsupported ts_json_path '{_tsPath}'");
            _body = CbInputUtil.Str(p, "body_template");
            _method = string.Equals(CbInputUtil.Str(p, "method"), "POST", StringComparison.OrdinalIgnoreCase) ? HttpMethod.Post : HttpMethod.Get;
            if (p.TryGetProperty("headers", out var h) && h.ValueKind == JsonValueKind.Object)
                foreach (var kv in h.EnumerateObject()) _headers[kv.Name] = kv.Value.GetString() ?? "";
            _pollSec = CbInputUtil.Int(p, "poll_sec", 60);
            _timeoutMs = CbInputUtil.Int(p, "timeout_ms", 5000);
            _maxRetries = CbInputUtil.Int(p, "max_retries", 0);
            _offset = CbInputUtil.Offset(p);
        }

        public async Task<ValuePoint?> GetAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct)
        {
            var tag = signal.Tag ?? "";
            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var now = _ctx.Now();
                if (_cache.TryGetValue(tag, out var c) && (now - c.At).TotalSeconds < _pollSec) return c.P;

                ValuePoint? p = null;
                try
                {
                    var url = _url.Replace("{tag}", Uri.EscapeDataString(tag), StringComparison.Ordinal);
                    var body = _body?.Replace("{tag}", JsonEncodedText.Encode(tag).ToString(), StringComparison.Ordinal);
                    var (code, text) = await CbInputUtil.SendAsync(_ctx, _method, url, body, _headers, _timeoutMs, _maxRetries, ct)
                        .ConfigureAwait(false);
                    Requests++;
                    if (code != 200) LastError = CbInputUtil.ErrorText(code, text);
                    else
                    {
                        using var d = JsonDocument.Parse(text);
                        if (!CbJsonPath.TrySelect(d.RootElement, _jsonPath, out var ve) || CbInputUtil.Number(ve) is not { } v)
                            LastError = $"{_jsonPath} not a number";
                        else
                        {
                            var ts = now;
                            if (_tsPath != null && CbJsonPath.TrySelect(d.RootElement, _tsPath, out var te)
                                && CbInputUtil.ParseTs(te.ValueKind == JsonValueKind.String ? te.GetString() : te.GetRawText(), _offset) is { } pt)
                                ts = pt;
                            p = new ValuePoint(ts, v);
                            LastError = null;
                        }
                    }
                }
                catch (Exception ex) when (ex is HttpRequestException or JsonException)
                {
                    LastError = ex.Message;
                    _ctx.Log?.Invoke($"[cb:{Code}] {ex.Message}");
                }
                _cache[tag] = (now, p);
                return p;
            }
            finally { _gate.Release(); }
        }
    }

    // ------------------------------------------------------------------ sqlite

    /// <summary>Read-only SELECT on an existing Uroboros DB. $tag = cb_signal.tag. First row is used.</summary>
    public sealed class SqliteValueSource : IValueSource
    {
        public const string SlotTypeCode = "sqlite";
        public string Code { get; }
        public string SlotType => SlotTypeCode;
        public string? LastError { get; private set; }

        private readonly CbSourceContext _ctx;
        private readonly string _db, _query;
        private readonly string? _valueCol, _tsCol;
        private readonly TimeSpan _offset;

        public SqliteValueSource(string code, JsonElement p, CbSourceContext ctx)
        {
            Code = code;
            _ctx = ctx;
            _db = CbInputUtil.Req(p, "db", SlotTypeCode);
            _query = CbInputUtil.Req(p, "query", SlotTypeCode);
            if (!Regex.IsMatch(_query, @"^\s*select\s", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant))
                throw new FormatException("sqlite params: query must be a SELECT");
            _valueCol = CbInputUtil.Str(p, "value_column");
            _tsCol = CbInputUtil.Str(p, "ts_column");
            _offset = CbInputUtil.Offset(p);
        }

        public async Task<ValuePoint?> GetAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct)
        {
            try
            {
                var path = _ctx.DbPath(_db);
                if (!File.Exists(path)) { LastError = $"db not found: {path}"; return null; }
                await using var c = new SqliteConnection(new SqliteConnectionStringBuilder
                { DataSource = path, Mode = SqliteOpenMode.ReadOnly, Pooling = false }.ToString());
                await c.OpenAsync(ct).ConfigureAwait(false);
                await using var cmd = c.CreateCommand();
                cmd.CommandText = _query;
                if (_query.Contains("$tag", StringComparison.Ordinal)) cmd.Parameters.AddWithValue("$tag", signal.Tag ?? (object)DBNull.Value);
                if (_query.Contains("$at", StringComparison.Ordinal))
                    cmd.Parameters.AddWithValue("$at", at.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss'Z'", CultureInfo.InvariantCulture));
                await using var r = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await r.ReadAsync(ct).ConfigureAwait(false)) { LastError = "no row"; return null; }

                var vi = _valueCol is null ? 0 : r.GetOrdinal(_valueCol);
                if (r.IsDBNull(vi)) { LastError = "value is NULL"; return null; }
                var raw = r.GetValue(vi);
                double v = raw is string s
                    ? double.Parse(s, NumberStyles.Float, CultureInfo.InvariantCulture)
                    : Convert.ToDouble(raw, CultureInfo.InvariantCulture);

                var ts = _ctx.Now();
                if (_tsCol != null)
                {
                    var ti = r.GetOrdinal(_tsCol);
                    if (!r.IsDBNull(ti) && CbInputUtil.ParseTs(Convert.ToString(r.GetValue(ti), CultureInfo.InvariantCulture), _offset) is { } t)
                        ts = t;
                }
                LastError = null;
                return new ValuePoint(ts, v);
            }
            catch (Exception ex) when (ex is SqliteException or FormatException or InvalidCastException or IndexOutOfRangeException or ArgumentException)
            {
                LastError = ex.Message;
                return null;
            }
        }
    }

    // ------------------------------------------------------------------ const

    public sealed class ConstValueSource : IValueSource
    {
        public const string SlotTypeCode = "const";
        public string Code { get; }
        public string SlotType => SlotTypeCode;
        public string? LastError { get; private set; }
        private readonly double? _value;
        private readonly CbSourceContext _ctx;

        public ConstValueSource(string code, JsonElement p, CbSourceContext ctx)
        {
            Code = code;
            _ctx = ctx;
            if (!p.TryGetProperty("value", out var v)) throw new FormatException("const params: 'value' is required");
            _value = CbInputUtil.Number(v);
            if (_value is null && v.ValueKind != JsonValueKind.Null)
                throw new FormatException($"const params: value {v.GetRawText()} is not numeric");
        }

        public Task<ValuePoint?> GetAsync(CbSignalRow signal, DateTimeOffset at, CancellationToken ct)
        {
            LastError = _value is null ? "const value is null" : null;
            return Task.FromResult(_value is { } v ? new ValuePoint(at, v) : null);
        }
    }

    // ------------------------------------------------------------------ factory + box

    /// <summary>cb_source slot type code → class. Adding a value slot = one class + one line + one cb_slot_type row.</summary>
    public static class CbSourceFactory
    {
        private static readonly Dictionary<string, Func<string, JsonElement, CbSourceContext, IValueSource>> Map =
            new(StringComparer.Ordinal)
            {
                [Aq2LatestSource.SlotTypeCode] = (c, p, x) => new Aq2LatestSource(c, p, x),
                [Aq2SeriesSource.SlotTypeCode] = (c, p, x) => new Aq2SeriesSource(c, p, x),
                [HttpValueSource.SlotTypeCode] = (c, p, x) => new HttpValueSource(c, p, x),
                [SqliteValueSource.SlotTypeCode] = (c, p, x) => new SqliteValueSource(c, p, x),
                [ConstValueSource.SlotTypeCode] = (c, p, x) => new ConstValueSource(c, p, x),
            };

        public static IReadOnlyCollection<string> SupportedSlotTypes => Map.Keys;

        public static IValueSource Create(string slotTypeCode, string code, string paramsJson, CbSourceContext ctx)
        {
            if (!Map.TryGetValue(slotTypeCode, out var f))
                throw new NotSupportedException(string.Format(CultureInfo.InvariantCulture,
                    "value slot type '{0}' has no implementation (supported: {1})", slotTypeCode, string.Join(", ", Map.Keys)));
            using var d = JsonDocument.Parse(paramsJson);
            return f(code, d.RootElement.Clone(), ctx);
        }
    }

    /// <summary>
    /// Input box: built from a registry snapshot. Reads a cb_signal through its cb_source, applies cb_signal.scale,
    /// and seeds from history (the signal's own source if it has series, else the source named by seed_source).
    /// </summary>
    public sealed class CbInputBox
    {
        private readonly Dictionary<long, IValueSource> _byId = new();
        private readonly Dictionary<string, CbSignalRow> _signals = new(StringComparer.Ordinal);
        private readonly Dictionary<string, IValueSource> _byCode = new(StringComparer.Ordinal);

        public CbInputBox(CbRegistrySnapshot s, CbSourceContext ctx)
        {
            var slot = s.SlotTypes.ToDictionary(x => x.Id);
            foreach (var src in s.Sources)
            {
                var st = slot[src.SlotTypeId];
                if (st.Kind != "value") continue; // tolerance sources belong to the checker
                var inst = CbSourceFactory.Create(st.Code, src.Code, src.ParamsJson, ctx);
                _byId[src.Id] = inst;
                _byCode[src.Code] = inst;
            }
            foreach (var sig in s.Signals) _signals[sig.Code] = sig;

            foreach (var inst in _byCode.Values.OfType<Aq2LatestSource>())
                if (inst.SeedSource is { } ss && (!_byCode.TryGetValue(ss, out var t) || t is not ISeriesSource))
                    throw new InvalidOperationException($"source {inst.Code}: seed_source '{ss}' is not a series source");
        }

        /// <summary>Scheduler jitter absorbed by <see cref="BeginPoll"/> (not plant-specific).</summary>
        public const double PollSlackSec = 5;

        /// <summary>Called once at the start of every runner tick (see <see cref="Aq2LatestSource.ExpireForPoll"/>).</summary>
        public void BeginPoll()
        {
            foreach (var l in _byCode.Values.OfType<Aq2LatestSource>()) l.ExpireForPoll(PollSlackSec);
        }

        public IValueSource Source(string code) => _byCode[code];
        public CbSignalRow Signal(string code) => _signals[code];

        public async Task<ValuePoint?> ReadAsync(string signalCode, DateTimeOffset at, CancellationToken ct)
        {
            var sig = _signals[signalCode];
            var p = await _byId[sig.SourceId].GetAsync(sig, at, ct).ConfigureAwait(false);
            return p is null ? null : p with { Value = p.Value * sig.Scale };
        }

        public string? LastError(string signalCode) => _byId[_signals[signalCode].SourceId].LastError;

        /// <summary>FSNL seed values (scaled, oldest first). Empty if the signal has no series path.</summary>
        public async Task<IReadOnlyList<ValuePoint>> SeedAsync(string signalCode, DateTimeOffset at, CancellationToken ct)
        {
            var sig = _signals[signalCode];
            var own = _byId[sig.SourceId];
            var series = own as ISeriesSource
                ?? (own is Aq2LatestSource l && l.SeedSource is { } ss ? _byCode[ss] as ISeriesSource : null);
            if (series is null) return Array.Empty<ValuePoint>();
            var pts = await series.GetSeedAsync(sig, at, ct).ConfigureAwait(false);
            return pts.Select(p => p with { Value = p.Value * sig.Scale }).ToList();
        }
    }
}
