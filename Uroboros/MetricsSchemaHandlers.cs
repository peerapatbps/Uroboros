#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    /// <summary>
    /// GET /api/metrics/schema — what LabVenture can bind an Event Class to (+ placeholders).
    /// GET /api/alarm/state    — mode, rule diagnostics and the last published payload (for on-site testing).
    /// </summary>
    public static class MetricsSchemaHandlers
    {
        private static readonly JsonSerializerOptions Opt = new()
        {
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        public static async Task HandleSchemaAsync(HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            try
            {
                var dbPath = MetricsDb.DbPath;
                var realtime = new List<object>();
                var lab = new List<object>();

                if (File.Exists(dbPath))
                {
                    using var conn = new SqliteConnection($"Data Source={dbPath};Mode=ReadOnly;");
                    conn.Open();

                    try
                    {
                        using var cmd = conn.CreateCommand();
                        cmd.CommandText = "SELECT stream, param, unit, ts_utc FROM metrics_current ORDER BY stream, param";
                        using var r = cmd.ExecuteReader();
                        while (r.Read())
                        {
                            var stream = r.GetString(0);
                            var param = r.GetString(1);
                            realtime.Add(new
                            {
                                source_kind = "realtime",
                                source_metric = $"{stream}.{param}",
                                stream,
                                param,
                                unit = r.IsDBNull(2) ? null : r.GetString(2),
                                last_ts = r.IsDBNull(3) ? null : r.GetString(3),
                            });
                        }
                    }
                    catch (SqliteException) { /* table not created yet */ }

                    try
                    {
                        using var cmd = conn.CreateCommand();
                        cmd.CommandText = @"SELECT configparam_id, MAX(equipment_name), MAX(param_name), MAX(measure_th),
                                                   MAX(sample_date || ' ' || sample_time)
                                            FROM lab_import_daily GROUP BY configparam_id ORDER BY configparam_id";
                        using var r = cmd.ExecuteReader();
                        while (r.Read())
                        {
                            lab.Add(new
                            {
                                source_kind = "lab_sample",
                                source_metric = new { kind = "lab_sample", configparam_id = r.GetInt32(0) },
                                configparam_id = r.GetInt32(0),
                                equipment_name = r.IsDBNull(1) ? null : r.GetString(1),
                                param_name = r.IsDBNull(2) ? null : r.GetString(2),
                                unit = r.IsDBNull(3) ? null : r.GetString(3),
                                last_sample = r.IsDBNull(4) ? null : r.GetString(4),
                            });
                        }
                    }
                    catch (SqliteException) { /* table not created yet */ }
                }

                await WriteAsync(hc, 200, new
                {
                    ok = true,
                    server_ts = DateTimeOffset.UtcNow.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    realtime,
                    lab,
                    placeholders = new[] { "{value}", "{limit}", "{unit}", "{title}" },
                    note = "lab Event Class: source_metric = { kind: 'lab_sample', configparam_id }, rule evaluated once per NEW sample (for_polls = N consecutive samples)",
                }, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                try { ctx.Log.Warn($"[SCHEMA] /api/metrics/schema error: {ex.Message}"); } catch { }
                await WriteAsync(hc, 500, new { ok = false, error = ex.Message }, ct).ConfigureAwait(false);
            }
        }

        public static async Task HandleStateAsync(HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            try
            {
                var cfg = AlarmEngine.LoadRules();
                Dictionary<string, string> reasons;
                lock (AlarmEngine.EvalLock) reasons = AlarmEngine.Evaluator.Reasons.ToDictionary(k => k.Key, v => v.Value);

                await WriteAsync(hc, 200, new
                {
                    ok = true,
                    alarm_mode = AlarmModeManager.Name,
                    started_at = AlarmModeManager.StartedAt,
                    warmup_minutes = cfg.Mode.WarmupMinutes,
                    last_eval_at = AlarmEngine.LastEvalAt,
                    last_publish = AlarmEngine.LastPublishResult,
                    dry_run = AlarmPublisher.DryRun,
                    rules = cfg.Rules.Select(r => new { r.Id, r.Type, r.Enabled, state = reasons.GetValueOrDefault(r.Id) }),
                    event_classes = new
                    {
                        count = EventClassCache.Items.Count,
                        lab_rules = EventClassCache.LabRules().Count,
                        realtime_rules = EventClassCache.RealtimeRules().Select(r => new { r.Id, r.Stream, r.Param, r.Op, r.Value, r.ForPolls, state = reasons.GetValueOrDefault(r.Id) }),
                        last_sync = EventClassCache.LastSyncAt,
                        last_error = EventClassCache.LastError,
                    },
                    test_overlay = TestLabOverlay.Snapshot(DateTimeOffset.Now).Select(e => new { configparam_id = e.ConfigParamId, value = e.Value, count = e.Count, expires_at = e.ExpiresAt.ToOffset(TimeSpan.FromHours(7)) }),
                    test_overlay_realtime = TestRealtimeOverlay.Snapshot(DateTimeOffset.Now).Select(e => new { stream = e.Stream, param = e.Param, value = e.Value, expires_at = e.ExpiresAt.ToOffset(TimeSpan.FromHours(7)) }),
                    alarms = AlarmEngine.LastItems,
                }, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                await WriteAsync(hc, 500, new { ok = false, error = ex.Message }, ct).ConfigureAwait(false);
            }
        }

        /// <summary>GET /api/alarm/monitor — one row per enabled rule: value, mean/σ/z, ±kσ band, status, reason.</summary>
        public static async Task HandleMonitorAsync(HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            try
            {
                var cfg = AlarmEngine.LoadRules();
                var now = DateTimeOffset.UtcNow;
                IReadOnlyList<MonitorRow> rows;
                lock (AlarmEngine.EvalLock)
                    rows = AlarmEngine.Evaluator.Monitor(cfg, AlarmModeManager.Current, now);

                await WriteAsync(hc, 200, new
                {
                    ok = true,
                    server_ts = now.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    alarm_mode = AlarmModeManager.Name,
                    warmup_minutes = cfg.Mode.WarmupMinutes,
                    started_at = AlarmModeManager.StartedAt,
                    interval_sec = cfg.Mode.IntervalSec,
                    rules = rows,
                }, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                try { ctx.Log.Warn($"[MONITOR] /api/alarm/monitor error: {ex.Message}"); } catch { }
                await WriteAsync(hc, 500, new { ok = false, error = ex.Message }, ct).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// GET /api/metrics/history?stream=RWP1&amp;param=rwp1_flowp1&amp;n=120
        /// Oldest-first points from history.db; when an anomaly rule exists for the param each point also
        /// carries rolling mean/sigma/z/upper/lower so the page can draw the band and the z line.
        /// </summary>
        public static async Task HandleHistoryAsync(HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            try
            {
                var qs = hc.Request.QueryString;
                var stream = qs["stream"];
                var param = qs["param"];
                if (string.IsNullOrWhiteSpace(stream) || string.IsNullOrWhiteSpace(param))
                {
                    await WriteAsync(hc, 400, new { ok = false, error = "stream and param are required" }, ct).ConfigureAwait(false);
                    return;
                }

                var n = int.TryParse(qs["n"], out var nn) ? Math.Clamp(nn, 1, 5000) : 120;

                var cfg = AlarmEngine.LoadRules();
                var rule = cfg.Rules.FirstOrDefault(r =>
                    string.Equals(r.Type, "anomaly", StringComparison.OrdinalIgnoreCase)
                    && string.Equals(r.Stream, stream, StringComparison.OrdinalIgnoreCase)
                    && string.Equals(r.Param, param, StringComparison.OrdinalIgnoreCase));

                var window = rule?.Window ?? 30;
                var src = new SqliteAlarmDataSource(MetricsDb.DbPath, MetricHistoryStore.HistoryDbPath);
                var rows = src.GetHistory(stream!, param!, n + window);
                var points = HistorySeries.Build(rows, n, window, rule?.SigmaFloor ?? 0, rule?.K, rule?.PctFloor ?? 0);

                await WriteAsync(hc, 200, new
                {
                    ok = true,
                    stream = stream!.ToUpperInvariant(),
                    param,
                    interval_sec = cfg.Mode.IntervalSec,
                    rule = rule == null ? null : new { rule.Id, rule.K, rule.Window, rule.SigmaFloor, rule.PctFloor, rule.Unit, rule.Title },
                    count = points.Count,
                    points,
                }, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                try { ctx.Log.Warn($"[MONITOR] /api/metrics/history error: {ex.Message}"); } catch { }
                await WriteAsync(hc, 500, new { ok = false, error = ex.Message }, ct).ConfigureAwait(false);
            }
        }

        private static async Task WriteAsync(HttpListenerContext hc, int status, object payload, CancellationToken ct)
        {
            var resp = hc.Response;
            try
            {
                var bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload, Opt));
                resp.StatusCode = status;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                resp.Headers["Cache-Control"] = "no-store";
                resp.ContentLength64 = bytes.Length;
                await resp.OutputStream.WriteAsync(bytes, 0, bytes.Length, ct).ConfigureAwait(false);
            }
            finally
            {
                try { resp.OutputStream.Close(); } catch { }
            }
        }
    }
}
