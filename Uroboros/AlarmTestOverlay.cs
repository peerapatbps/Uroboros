#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    // ======================================================================
    // Test mode for lab alarms (LabVenture /config test panel).
    // A fake lab value is held IN MEMORY only (never written to data.db) and expires on its own.
    // While present it is served as the newest lab sample(s) of that configparam_id, so the whole
    // chain runs for real: Event Class rule -> evaluator -> BellBeast -> device -> LabVenture watcher.
    // Emitted items of an overlaid param carry "test": true. Restarting Uroboros clears everything.
    // ======================================================================

    /// <summary>
    /// Marks a test-mode item so every receiver (MHxView popup, annunciator) says it is a test:
    /// playlist gets "นี่เป็นสัญญาณทดสอบ" in front and "สิ้นสุดสัญญาณทดสอบ ไม่ใช่เหตุจริง" at the end,
    /// title gets "[ทดสอบ] ", fallback_text gets the same words. Safe to call twice.
    /// The two clips live in the BellBeast audio library (ids below).
    /// </summary>
    public static class TestSignal
    {
        public const string NoticeClip = "s_test_notice";
        public const string EndClip = "s_test_end";
        public const string TitlePrefix = "[ทดสอบ] ";
        public const string NoticeText = "นี่เป็นสัญญาณทดสอบ";
        public const string EndText = "สิ้นสุดสัญญาณทดสอบ ไม่ใช่เหตุจริง";

        public static void Apply(AlarmItem item)
        {
            item.Test = true;
            item.Playlist ??= new List<string>();
            if (item.Playlist.Count == 0 || item.Playlist[0] != NoticeClip) item.Playlist.Insert(0, NoticeClip);
            if (item.Playlist[^1] != EndClip) item.Playlist.Add(EndClip);
            if (!(item.Title ?? "").StartsWith(TitlePrefix)) item.Title = TitlePrefix + item.Title;
            var fb = item.FallbackText ?? "";
            if (!fb.StartsWith(NoticeText))
                item.FallbackText = string.IsNullOrWhiteSpace(fb) ? $"{NoticeText} {EndText}" : $"{NoticeText} — {fb} — {EndText}";
        }
    }

    public sealed class TestLabEntry
    {
        public int ConfigParamId { get; init; }
        public double Value { get; init; }
        public int Count { get; init; }
        public DateTimeOffset InjectedAt { get; init; }
        public DateTimeOffset ExpiresAt { get; init; }
        public string? Note { get; init; }
    }

    public static class TestLabOverlay
    {
        public const int MaxTtlMin = 240;
        public const int MaxCount = 10;

        private static readonly ConcurrentDictionary<int, TestLabEntry> Entries = new();

        public static TestLabEntry Set(int configParamId, double value, int count, int ttlMin, string? note, DateTimeOffset now)
        {
            var e = new TestLabEntry
            {
                ConfigParamId = configParamId,
                Value = value,
                Count = Math.Clamp(count, 1, MaxCount),
                InjectedAt = now,
                ExpiresAt = now.AddMinutes(Math.Clamp(ttlMin, 1, MaxTtlMin)),
                Note = note,
            };
            Entries[configParamId] = e;
            return e;
        }

        /// <summary>null = clear all. Returns how many entries were removed.</summary>
        public static int Clear(int? configParamId)
        {
            if (configParamId == null) { var n = Entries.Count; Entries.Clear(); return n; }
            return Entries.TryRemove(configParamId.Value, out _) ? 1 : 0;
        }

        public static TestLabEntry? Get(int configParamId, DateTimeOffset now)
        {
            if (!Entries.TryGetValue(configParamId, out var e)) return null;
            if (now < e.ExpiresAt) return e;
            Entries.TryRemove(configParamId, out _);
            return null;
        }

        public static IReadOnlyList<TestLabEntry> Snapshot(DateTimeOffset now)
            => Entries.Keys.Select(k => Get(k, now)).Where(e => e != null).Select(e => e!).OrderBy(e => e.ConfigParamId).ToList();
    }

    public sealed class TestRealtimeEntry
    {
        public string Stream { get; init; } = "";
        public string Param { get; init; } = "";
        public double Value { get; init; }
        public DateTimeOffset InjectedAt { get; init; }
        public DateTimeOffset ExpiresAt { get; init; }
        public string? Note { get; init; }
    }

    /// <summary>
    /// Fake realtime values (e.g. CHEM1.cl_S3) seen ONLY by the alarm evaluator via OverlayAlarmDataSource.GetCurrent.
    /// metrics_current / metric_history / /api/cldetector/summary keep the real values. In memory, expires on its own.
    /// The value is served with a fresh source time on every poll, so a for_polls N rule raises after N eval ticks.
    /// </summary>
    public static class TestRealtimeOverlay
    {
        public const int MaxTtlMin = 240;

        private static readonly ConcurrentDictionary<string, TestRealtimeEntry> Entries = new(StringComparer.OrdinalIgnoreCase);

        private static string Key(string stream, string param) => $"{stream.Trim().ToUpperInvariant()}.{param.Trim()}";

        public static TestRealtimeEntry Set(string stream, string param, double value, int ttlMin, string? note, DateTimeOffset now)
        {
            var e = new TestRealtimeEntry
            {
                Stream = stream.Trim().ToUpperInvariant(),
                Param = param.Trim(),
                Value = value,
                InjectedAt = now,
                ExpiresAt = now.AddMinutes(Math.Clamp(ttlMin, 1, MaxTtlMin)),
                Note = note,
            };
            Entries[Key(stream, param)] = e;
            return e;
        }

        /// <summary>stream+param = one; stream only = every param of that stream; neither = all. Returns removed count.</summary>
        public static int Clear(string? stream, string? param)
        {
            if (string.IsNullOrWhiteSpace(stream)) { var n = Entries.Count; Entries.Clear(); return n; }
            if (!string.IsNullOrWhiteSpace(param)) return Entries.TryRemove(Key(stream, param), out _) ? 1 : 0;
            var s = stream.Trim();
            var keys = Entries.Where(kv => string.Equals(kv.Value.Stream, s, StringComparison.OrdinalIgnoreCase)).Select(kv => kv.Key).ToList();
            return keys.Count(k => Entries.TryRemove(k, out _));
        }

        public static TestRealtimeEntry? Get(string stream, string param, DateTimeOffset now)
        {
            if (Entries.IsEmpty || string.IsNullOrEmpty(stream) || string.IsNullOrEmpty(param)) return null;
            var k = Key(stream, param);
            if (!Entries.TryGetValue(k, out var e)) return null;
            if (now < e.ExpiresAt) return e;
            Entries.TryRemove(k, out _);
            return null;
        }

        public static IReadOnlyList<TestRealtimeEntry> Snapshot(DateTimeOffset now)
            => Entries.Values.ToList().Select(e => Get(e.Stream, e.Param, now)).Where(e => e != null).Select(e => e!)
                      .OrderBy(e => e.Stream).ThenBy(e => e.Param).ToList();
    }

    /// <summary>Serves overlay samples (newest first) ahead of the real ones; everything else passes through.</summary>
    public sealed class OverlayAlarmDataSource : IAlarmDataSource
    {
        private readonly IAlarmDataSource _inner;
        private readonly Func<DateTimeOffset> _clock;

        public OverlayAlarmDataSource(IAlarmDataSource inner, Func<DateTimeOffset>? clock = null)
        {
            _inner = inner;
            _clock = clock ?? (() => DateTimeOffset.Now);
        }

        public MetricPoint? GetCurrent(string stream, string param)
        {
            var now = _clock();
            var e = TestRealtimeOverlay.Get(stream, param, now);
            return e != null ? new MetricPoint(e.Value, now) : _inner.GetCurrent(stream, param);   // fresh every poll
        }

        public IReadOnlyList<HistoryRow> GetHistory(string stream, string param, int count) => _inner.GetHistory(stream, param, count);

        public IReadOnlyList<LabSample> GetLabSamples(int configParamId, int count)
        {
            var e = TestLabOverlay.Get(configParamId, _clock());
            if (e == null) return _inner.GetLabSamples(configParamId, count);
            // sample time = inject time (local wall clock, like lab_import_daily), 1 s apart so they stay distinct
            var t0 = e.InjectedAt.ToOffset(TimeSpan.FromHours(7)).DateTime;
            var fake = Enumerable.Range(0, Math.Min(e.Count, count)).Select(i => new LabSample(t0.AddSeconds(-i), e.Value));
            return fake.Concat(_inner.GetLabSamples(configParamId, count)).Take(count).ToList();
        }
    }

    /// <summary>
    /// GET    /api/alarm/test/lab                      — active fake values
    /// POST   /api/alarm/test/lab  { configparam_id, value, count?, ttl_min?, note? }
    /// DELETE /api/alarm/test/lab[?configparam_id=N]   — one, or all when omitted
    /// </summary>
    public static class AlarmTestHandlers
    {
        private static readonly JsonSerializerOptions Opt = new()
        {
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        private static object View(TestLabEntry e) => new
        {
            configparam_id = e.ConfigParamId,
            value = e.Value,
            count = e.Count,
            injected_at = e.InjectedAt.ToOffset(TimeSpan.FromHours(7)),
            expires_at = e.ExpiresAt.ToOffset(TimeSpan.FromHours(7)),
            note = e.Note,
        };

        public static async Task HandleAsync(HttpListenerContext hc, CancellationToken ct)
        {
            var req = hc.Request;
            var now = DateTimeOffset.Now;
            try
            {
                if (req.HttpMethod == "GET")
                {
                    await WriteAsync(hc, 200, new { ok = true, items = TestLabOverlay.Snapshot(now).Select(View) }, ct);
                    return;
                }
                if (req.HttpMethod == "DELETE")
                {
                    int? id = int.TryParse(req.QueryString["configparam_id"], out var n) ? n : null;
                    var removed = TestLabOverlay.Clear(id);
                    Console.WriteLine($"[ALARM-TEST] clear {(id?.ToString() ?? "all")} -> {removed}");
                    await WriteAsync(hc, 200, new { ok = true, removed }, ct);
                    return;
                }
                if (req.HttpMethod == "POST")
                {
                    string body;
                    using (var sr = new System.IO.StreamReader(req.InputStream, Encoding.UTF8)) body = await sr.ReadToEndAsync(ct);
                    using var doc = JsonDocument.Parse(string.IsNullOrWhiteSpace(body) ? "{}" : body);
                    var root = doc.RootElement;
                    if (!root.TryGetProperty("configparam_id", out var idEl) || !idEl.TryGetInt32(out var cid) || cid <= 0)
                    { await WriteAsync(hc, 400, new { ok = false, error = "configparam_id required" }, ct); return; }
                    if (!root.TryGetProperty("value", out var vEl) || vEl.ValueKind != JsonValueKind.Number || !double.IsFinite(vEl.GetDouble()))
                    { await WriteAsync(hc, 400, new { ok = false, error = "value must be a number" }, ct); return; }
                    var count = root.TryGetProperty("count", out var cEl) && cEl.TryGetInt32(out var c) ? c : 1;
                    var ttl = root.TryGetProperty("ttl_min", out var tEl) && tEl.TryGetInt32(out var t) ? t : 30;
                    var note = root.TryGetProperty("note", out var nEl) && nEl.ValueKind == JsonValueKind.String ? nEl.GetString() : null;
                    var e = TestLabOverlay.Set(cid, vEl.GetDouble(), count, ttl, note, now);
                    Console.WriteLine($"[ALARM-TEST] inject lab:{cid} = {e.Value} x{e.Count} until {e.ExpiresAt:HH:mm:ss} {note}");
                    await WriteAsync(hc, 200, new { ok = true, item = View(e) }, ct);
                    return;
                }
                await WriteAsync(hc, 405, new { ok = false, error = "method not allowed" }, ct);
            }
            catch (OperationCanceledException) { }
            catch (JsonException ex) { await WriteAsync(hc, 400, new { ok = false, error = ex.Message }, ct); }
            catch (Exception ex) { await WriteAsync(hc, 500, new { ok = false, error = ex.Message }, ct); }
        }

        private static object ViewRt(TestRealtimeEntry e) => new
        {
            stream = e.Stream,
            param = e.Param,
            value = e.Value,
            injected_at = e.InjectedAt.ToOffset(TimeSpan.FromHours(7)),
            expires_at = e.ExpiresAt.ToOffset(TimeSpan.FromHours(7)),
            note = e.Note,
        };

        private static bool ValidName(string? s) => !string.IsNullOrWhiteSpace(s) && s.Length <= 64 && s.All(ch => char.IsAsciiLetterOrDigit(ch) || ch == '_');

        /// <summary>
        /// GET    /api/alarm/test/realtime                               — active fake values
        /// POST   /api/alarm/test/realtime  { stream, param, value, ttl_min?, note? }
        /// DELETE /api/alarm/test/realtime[?stream=CHEM1[&amp;param=cl_S3]] — one / one stream / all
        /// Only the alarm evaluator sees these values (OverlayAlarmDataSource.GetCurrent).
        /// </summary>
        public static async Task HandleRealtimeAsync(HttpListenerContext hc, CancellationToken ct)
        {
            var req = hc.Request;
            var now = DateTimeOffset.Now;
            try
            {
                if (req.HttpMethod == "GET")
                {
                    await WriteAsync(hc, 200, new { ok = true, items = TestRealtimeOverlay.Snapshot(now).Select(ViewRt) }, ct);
                    return;
                }
                if (req.HttpMethod == "DELETE")
                {
                    var s = req.QueryString["stream"];
                    var p = req.QueryString["param"];
                    var removed = TestRealtimeOverlay.Clear(s, p);
                    Console.WriteLine($"[ALARM-TEST] clear realtime {(string.IsNullOrWhiteSpace(s) ? "all" : $"{s}.{(string.IsNullOrWhiteSpace(p) ? "*" : p)}")} -> {removed}");
                    await WriteAsync(hc, 200, new { ok = true, removed }, ct);
                    return;
                }
                if (req.HttpMethod == "POST")
                {
                    string body;
                    using (var sr = new System.IO.StreamReader(req.InputStream, Encoding.UTF8)) body = await sr.ReadToEndAsync(ct);
                    using var doc = JsonDocument.Parse(string.IsNullOrWhiteSpace(body) ? "{}" : body);
                    var root = doc.RootElement;
                    var stream = root.TryGetProperty("stream", out var sEl) && sEl.ValueKind == JsonValueKind.String ? sEl.GetString() : null;
                    var param = root.TryGetProperty("param", out var pEl) && pEl.ValueKind == JsonValueKind.String ? pEl.GetString() : null;
                    if (!ValidName(stream) || !ValidName(param))
                    { await WriteAsync(hc, 400, new { ok = false, error = "stream and param required (letters, digits, _)" }, ct); return; }
                    if (!root.TryGetProperty("value", out var vEl) || vEl.ValueKind != JsonValueKind.Number || !double.IsFinite(vEl.GetDouble()))
                    { await WriteAsync(hc, 400, new { ok = false, error = "value must be a number" }, ct); return; }
                    var ttl = root.TryGetProperty("ttl_min", out var tEl) && tEl.TryGetInt32(out var t) ? t : 15;
                    var note = root.TryGetProperty("note", out var nEl) && nEl.ValueKind == JsonValueKind.String ? nEl.GetString() : null;
                    var e = TestRealtimeOverlay.Set(stream!, param!, vEl.GetDouble(), ttl, note, now);
                    Console.WriteLine($"[ALARM-TEST] inject realtime {e.Stream}.{e.Param} = {e.Value} until {e.ExpiresAt:HH:mm:ss} {note}");
                    await WriteAsync(hc, 200, new { ok = true, item = ViewRt(e) }, ct);
                    return;
                }
                await WriteAsync(hc, 405, new { ok = false, error = "method not allowed" }, ct);
            }
            catch (OperationCanceledException) { }
            catch (JsonException ex) { await WriteAsync(hc, 400, new { ok = false, error = ex.Message }, ct); }
            catch (Exception ex) { await WriteAsync(hc, 500, new { ok = false, error = ex.Message }, ct); }
        }

        private static async Task WriteAsync(HttpListenerContext hc, int status, object payload, CancellationToken ct)
        {
            var resp = hc.Response;
            try
            {
                var bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload, Opt));
                resp.StatusCode = status;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Cache-Control"] = "no-store";
                resp.ContentLength64 = bytes.Length;
                await resp.OutputStream.WriteAsync(bytes, 0, bytes.Length, ct).ConfigureAwait(false);
            }
            finally { try { resp.OutputStream.Close(); } catch { } }
        }
    }
}
