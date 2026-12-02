#nullable enable
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    // ======================================================================
    // Shared runtime state, sink (BellBeast room) and the three engine tasks.
    // Tasks are created fresh per run by the registry, so state lives here.
    // ======================================================================

    public static class AlarmEngine
    {
        public static readonly object EvalLock = new();

        public static string RulesPath => Path.Combine(AppContext.BaseDirectory, "alarm_rules.json");

        private static AlarmRulesConfig _cfg = new();
        private static DateTime _cfgStamp = DateTime.MinValue;

        public static readonly AlarmEvaluator Evaluator =
            new(new OverlayAlarmDataSource(new SqliteAlarmDataSource(MetricsDb.DbPath, MetricHistoryStore.HistoryDbPath)));   // test-mode lab values (AlarmTestOverlay.cs)

        public static IReadOnlyList<AlarmItem> LastItems { get; private set; } = Array.Empty<AlarmItem>();
        public static DateTimeOffset? LastEvalAt { get; private set; }
        public static string? LastPublishResult { get; set; }

        public static void SetLast(IReadOnlyList<AlarmItem> items, DateTimeOffset at)
        {
            LastItems = items;
            LastEvalAt = at;
        }

        /// <summary>Reloads alarm_rules.json when it changes on disk; keeps the previous config on a parse error.</summary>
        public static AlarmRulesConfig LoadRules(ILogger? log = null)
        {
            try
            {
                if (!File.Exists(RulesPath)) return _cfg;
                var stamp = File.GetLastWriteTimeUtc(RulesPath);
                if (stamp == _cfgStamp) return _cfg;

                _cfg = AlarmRulesConfig.Parse(File.ReadAllText(RulesPath));
                _cfgStamp = stamp;
                log?.Info($"[ALARM] rules loaded: {_cfg.Rules.Count} rules ({_cfg.Rules.Count(r => r.Enabled)} enabled)");
            }
            catch (Exception ex)
            {
                _cfgStamp = File.Exists(RulesPath) ? File.GetLastWriteTimeUtc(RulesPath) : DateTime.MinValue;
                log?.Warn($"[ALARM] alarm_rules.json invalid, keeping previous config: {ex.Message}");
            }
            return _cfg;
        }
    }

    // ---------------------------------------------------------- event classes

    public static class EventClassCache
    {
        private static readonly object L = new();
        private static List<EventClass>? _items;

        public static string CachePath => Path.Combine(AppContext.BaseDirectory, "eventclass_cache.json");
        public static DateTimeOffset? LastSyncAt { get; private set; }
        public static string? LastError { get; set; }

        public static IReadOnlyList<EventClass> Items
        {
            get
            {
                lock (L)
                {
                    if (_items == null)
                    {
                        try { _items = File.Exists(CachePath) ? EventClass.ParseList(File.ReadAllText(CachePath)) : new(); }
                        catch { _items = new(); }
                    }
                    return _items;
                }
            }
        }

        public static IReadOnlyList<LabRule> LabRules()
            => Items.Select(e => e.ToLabRule()).Where(r => r != null).Select(r => r!).ToList();

        /// <summary>Realtime Event Classes (source_metric "STREAM.param") as threshold rules, ids "ec:…".</summary>
        public static IReadOnlyList<AlarmRule> RealtimeRules()
            => Items.Select(e => e.ToRealtimeRule()).Where(r => r != null).Select(r => r!).ToList();

        /// <summary>Parse + store. Throws on invalid JSON so the previous cache is kept.</summary>
        public static int Update(string rawJson)
        {
            var list = EventClass.ParseList(rawJson);
            lock (L)
            {
                _items = list;
                LastSyncAt = DateTimeOffset.UtcNow;
                LastError = null;
            }
            try { File.WriteAllText(CachePath, rawJson); } catch { /* cache file is best-effort */ }
            return list.Count;
        }
    }

    // ------------------------------------------------------------------ sink

    public interface IAlarmSink
    {
        Task<bool> SendAsync(string payloadJson, ILogger log, CancellationToken ct);
    }

    /// <summary>
    /// Posts the level-based payload to BellBeast. Default channel is the existing IoT room
    /// (/api/iot/room/data, same join/key/poll pattern as AquadatPingTask). Set ALARM_EMIT_PATH
    /// to use a dedicated endpoint instead (payload is then posted as-is, no room key).
    /// </summary>
    public sealed class BellBeastAlarmSink : IAlarmSink
    {
        private const string RoomDataPath = "/api/iot/room/data";

        private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(6) };
        private readonly string _baseUrl =
            Environment.GetEnvironmentVariable("BELLBEAST_URL") ?? "http://localhost:443";
        private readonly string _path =
            Environment.GetEnvironmentVariable("ALARM_EMIT_PATH") ?? RoomDataPath;

        private string? _key;

        private bool UseRoom => string.Equals(_path, RoomDataPath, StringComparison.OrdinalIgnoreCase);

        public async Task<bool> SendAsync(string payloadJson, ILogger log, CancellationToken ct)
        {
            try
            {
                if (!UseRoom)
                    return await PostAsync(_path, payloadJson, ct).ConfigureAwait(false) < 300;

                if (_key == null) await JoinAsync(log, ct).ConfigureAwait(false);
                if (_key == null) { log.Warn($"[ALARM] room join failed ({_baseUrl})"); return false; }

                var code = await PostRoomDataAsync(payloadJson, ct).ConfigureAwait(false);
                if (code == (int)HttpStatusCode.NotFound)
                {
                    _key = null; // room key expired
                    await JoinAsync(log, ct).ConfigureAwait(false);
                    if (_key == null) return false;
                    code = await PostRoomDataAsync(payloadJson, ct).ConfigureAwait(false);
                }

                // poll = heartbeat so the room does not expire us
                try { await PostAsync("/api/iot/room/poll", JsonSerializer.Serialize(new { Key = _key }), ct).ConfigureAwait(false); }
                catch { }

                return code < 300;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                log.Warn($"[ALARM] emit failed: {ex.Message}");
                return false;
            }
        }

        private Task<int> PostRoomDataAsync(string payloadJson, CancellationToken ct)
        {
            var body = new JsonObject { ["Key"] = _key, ["Data"] = JsonNode.Parse(payloadJson) };
            return PostAsync(RoomDataPath, body.ToJsonString(), ct);
        }

        private async Task<int> PostAsync(string path, string json, CancellationToken ct)
        {
            using var req = new HttpRequestMessage(HttpMethod.Post, _baseUrl + path)
            {
                Content = new StringContent(json, Encoding.UTF8, "application/json")
            };
            using var resp = await Http.SendAsync(req, ct).ConfigureAwait(false);
            return (int)resp.StatusCode;
        }

        private async Task JoinAsync(ILogger log, CancellationToken ct)
        {
            var body = JsonSerializer.Serialize(new
            {
                DeviceName = Environment.GetEnvironmentVariable("ALARM_DEVICE_NAME") ?? "uroboros-alarm",
                DeviceType = "alarm-engine"
            });
            using var req = new HttpRequestMessage(HttpMethod.Post, _baseUrl + "/api/iot/room/join")
            {
                Content = new StringContent(body, Encoding.UTF8, "application/json")
            };
            using var resp = await Http.SendAsync(req, ct).ConfigureAwait(false);
            var text = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            if (!resp.IsSuccessStatusCode) { log.Warn($"[ALARM] join {(int)resp.StatusCode}: {text}"); return; }

            using var doc = JsonDocument.Parse(text);
            if (doc.RootElement.TryGetProperty("key", out var kv)) _key = kv.GetString();
            else log.Warn($"[ALARM] join ok but no 'key': {text}");
        }
    }

    public static class AlarmPublisher
    {
        public static IAlarmSink Sink { get; set; } = new BellBeastAlarmSink();

        private static readonly SemaphoreSlim Gate = new(1, 1);

        private static readonly JsonSerializerOptions Opt = new()
        {
            DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull,
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping, // keep Thai readable
        };

        public static string PayloadPath => Path.Combine(AppContext.BaseDirectory, "alarm_last_payload.json");

        /// <summary><see cref="CbAlarmBoard.Version"/> at the last publish (cb.runner publishes right away when it moved).</summary>
        public static long LastPublishedCbVersion { get; private set; } = -1;

        public static bool DryRun
        {
            get
            {
                var v = Environment.GetEnvironmentVariable("ALARM_EMIT_DRYRUN");
                return v == "1" || string.Equals(v, "true", StringComparison.OrdinalIgnoreCase);
            }
        }

        public static string BuildPayload(AlarmMode mode, IReadOnlyList<AlarmItem> items, DateTimeOffset now)
            => JsonSerializer.Serialize(new
            {
                alarm_mode = mode.ToString(),
                // InvariantCulture: the plant PC runs a Thai locale (Buddhist calendar -> year 2569)
                emitted_at = now.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd'T'HH:mm:sszzz", System.Globalization.CultureInfo.InvariantCulture),
                alarms = items,
            }, Opt);

        /// <summary>Level-based: always sends the full current state (mode + every active/just-cleared alarm).</summary>
        /// <returns>false when the sink rejected / could not be reached.</returns>
        public static async Task<bool> PublishAsync(ILogger log, CancellationToken ct)
        {
            await Gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var now = DateTimeOffset.UtcNow;
                // alarm engine items + connector box alarms (alarm_feed sink) in one level-based payload
                var items = AlarmEngine.LastItems.Concat(CbAlarmBoard.Active(now)).ToList();
                LastPublishedCbVersion = CbAlarmBoard.Version;
                var json = BuildPayload(AlarmModeManager.Current, items, now);
                try { File.WriteAllText(PayloadPath, json, new UTF8Encoding(false)); } catch { }

                if (DryRun)
                {
                    AlarmEngine.LastPublishResult = "dry-run";
                    log.Info($"[ALARM] DRYRUN payload: {json}");
                    return true;
                }

                var ok = await Sink.SendAsync(json, log, ct).ConfigureAwait(false);
                AlarmEngine.LastPublishResult = ok ? "ok" : "failed";
                return ok;
            }
            finally { Gate.Release(); }
        }
    }

    // ----------------------------------------------------------------- tasks

    /// <summary>
    /// Alarm.warmup — keeps alarm_mode FSNL/SYNC (like Aquadat.ping keeps stage). After the FSNL
    /// warm-up and with at least one ready anomaly window it flips to SYNC and publishes.
    /// </summary>
    public sealed class AlarmWarmupTask : IEngineTask
    {
        public TaskSpec Spec { get; } = new TaskSpec(
            Name: "Alarm.warmup",
            Group: "ALARM",
            Priority: TaskPriority.High,
            Policy: RunPolicy.SkipIfRunning,
            Timeout: TimeSpan.FromSeconds(20));

        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            var cfg = AlarmEngine.LoadRules(ctx.Log);
            var now = DateTimeOffset.UtcNow;

            int ready, total;
            lock (AlarmEngine.EvalLock)
                (ready, total) = AlarmEngine.Evaluator.CountAnomalyReady(cfg, now);

            var mode = AlarmModePolicy.Decide(now - AlarmModeManager.StartedAt, cfg.Mode.WarmupMinutes, ready, total);
            var changed = AlarmModeManager.Set(mode);

            ctx.Log.Info($"[WARMUP] mode={mode} ready={ready}/{total} sinceStart={(now - AlarmModeManager.StartedAt).TotalMinutes:F1}m");

            if (changed && !await AlarmPublisher.PublishAsync(ctx.Log, ct).ConfigureAwait(false))
                throw new InvalidOperationException("alarm publish failed (sink unreachable or rejected).");
        }
    }

    /// <summary>alarm.eval — evaluates all rules and publishes the level-based state every tick.</summary>
    public sealed class AlarmEvalTask : IEngineTask
    {
        public TaskSpec Spec { get; } = new TaskSpec(
            Name: "alarm.eval",
            Group: "ALARM",
            Priority: TaskPriority.High,
            Policy: RunPolicy.DropIfRunning,
            Timeout: TimeSpan.FromSeconds(25));

        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            var cfg = AlarmEngine.LoadRules(ctx.Log);
            var lab = EventClassCache.LabRules();
            var rt = EventClassCache.RealtimeRules();
            var now = DateTimeOffset.UtcNow;

            IReadOnlyList<AlarmItem> items;
            lock (AlarmEngine.EvalLock)
            {
                items = AlarmEngine.Evaluator.Evaluate(cfg, lab, AlarmModeManager.Current, now, rt);
                AlarmEngine.SetLast(items, now);
            }

            var active = items.Count(i => i.Active);
            ctx.Log.Info($"[ALARM] mode={AlarmModeManager.Name} rules={cfg.Rules.Count(r => r.Enabled)} lab={lab.Count} ec_rt={rt.Count} active={active} sent={items.Count}");

            if (!await AlarmPublisher.PublishAsync(ctx.Log, ct).ConfigureAwait(false))
                throw new InvalidOperationException("alarm publish failed (sink unreachable or rejected).");
        }
    }

    /// <summary>eventclass.sync — pulls enabled Event Classes from LabVenture, keeps last good copy on failure.</summary>
    public sealed class EventClassSyncTask : IEngineTask
    {
        private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(12) };

        public TaskSpec Spec { get; } = new TaskSpec(
            Name: "eventclass.sync",
            Group: "ALARM",
            Priority: TaskPriority.Normal,
            Policy: RunPolicy.DropIfRunning,
            Timeout: TimeSpan.FromSeconds(15));

        // GET /labventure/api/eventclass is in LabVenture's apiGate ALLOW only from loopback (LABVENTURE_URL =
        // localhost:8889). The service key (LABVENTURE_SERVICE_KEY) also lets it pass when LabVenture is elsewhere.
        internal static HttpRequestMessage BuildRequest() =>
            LabVentureClient.NewRequest(HttpMethod.Get, LabVentureClient.BaseUrl + "/labventure/api/eventclass?enabled=true");

        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            try
            {
                using var req = BuildRequest();
                using var resp = await Http.SendAsync(req, ct).ConfigureAwait(false);
                var json = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                if (!resp.IsSuccessStatusCode)
                    throw new HttpRequestException($"HTTP {(int)resp.StatusCode}" +
                        (resp.StatusCode == HttpStatusCode.Unauthorized ? $" (LabVenture apiGate — not loopback and {LabVentureClient.ServiceKeyEnv} {(LabVentureClient.HasServiceKey ? "rejected" : "not set")})" : ""));
                var n = EventClassCache.Update(json);
                ctx.Log.Info($"[EVENTCLASS] synced {n} classes ({EventClassCache.LabRules().Count} lab rules)");
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // cache keeps the last good copy, but the run itself failed -> report fail
                EventClassCache.LastError = ex.Message;
                ctx.Log.Warn($"[EVENTCLASS] sync failed, using cached {EventClassCache.Items.Count} classes: {ex.Message}");
                throw new InvalidOperationException($"eventclass sync failed (using cached {EventClassCache.Items.Count}): {ex.Message}", ex);
            }
        }
    }
}
