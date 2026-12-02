using System;
using System.Collections.Generic;
using System.Globalization;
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
    /// <summary>
    /// labventure.dailyreport (beta) — builds yesterday's LabVenture Daily Report by itself.
    /// Same as a person on /labventure/op-record?station=DAILY: QUERY DATA → no red box → SAVE DB.
    /// Today = N (Thai time). Each tick (interval from task_settings, 10 min on site) asks LabVenture
    /// GET /daily-report/saved?date=N-1: already in its DB (auto or a person) → nothing to do;
    /// not there → one attempt (POST /daily-report/auto-run). A failed attempt is simply tried again on the next
    /// tick, all day, until LabVenture has the day. Nothing runs before 00:05 (AquaDAT 24:00 values come in late).
    /// Attempts per day go to labventure_daily_state.json, logs/dailyreport/{date}.json and dailyreport.log.
    /// LabVenture side: routes/dailyReport.js (/saved, /auto-run, /auto-run/last).
    /// Env: LABVENTURE_URL (default http://localhost:8889), LABVENTURE_AUTO_KEY (= DAILY_AUTO_KEY in LabVenture .env),
    /// LABVENTURE_SERVICE_KEY (= BELLBEAST_SERVICE_KEY in LabVenture .env) — /saved is not in LabVenture's apiGate
    /// ALLOW list, so without the service key it answers 401 and the task never runs. Every call carries it.
    /// </summary>
    internal static class JsonNodeIntExt
    {
        public static int? AsInt(this JsonNode? n) => n is JsonValue v && v.TryGetValue<int>(out var i) ? i : null;
    }

    public sealed class LabVentureDailyReportTask : IEngineTask
    {
        public const string TaskName = "labventure.dailyreport";
        public const int DefaultIntervalMs = 600_000;   // 10 min (seed for a new row only; task_settings wins)

        /// <summary>Earliest Thai time of day an attempt for N-1 may start.</summary>
        public static readonly TimeSpan DayStart = new(0, 5, 0);
        private static readonly TimeSpan HttpTimeout = TimeSpan.FromMinutes(5);

        public enum Step { Wait, Run, Done }

        /// <summary>
        /// What to do this tick. nowTh = Thai time of day; saved = LabVenture already has N-1 in its DB
        /// (null = could not ask → wait for the next tick).
        /// </summary>
        public static Step Decide(TimeSpan nowTh, bool? saved)
        {
            if (nowTh < DayStart) return Step.Wait;
            return saved switch { true => Step.Done, false => Step.Run, null => Step.Wait };
        }

        private static string BaseUrl => LabVentureClient.BaseUrl + "/labventure/api/daily-report";

        // Request builders (also used by tests to check the headers LabVenture's apiGate needs)
        internal static HttpRequestMessage SavedRequest(string date) =>
            LabVentureClient.NewRequest(HttpMethod.Get, $"{BaseUrl}/saved?date={Uri.EscapeDataString(date)}");

        internal static HttpRequestMessage AutoRunRequest(string date, int attempt, string autoKey, string aquadatToken)
        {
            var req = LabVentureClient.NewRequest(HttpMethod.Post, BaseUrl + "/auto-run");
            req.Content = new StringContent(JsonSerializer.Serialize(new { date, attempt }), Encoding.UTF8, "application/json");
            req.Headers.Add("X-Auto-Key", autoKey);
            req.Headers.TryAddWithoutValidation("Authorization", "Bearer " + aquadatToken);
            return req;
        }

        internal static HttpRequestMessage LastRequest(string date, string autoKey)
        {
            var req = LabVentureClient.NewRequest(HttpMethod.Get, $"{BaseUrl}/auto-run/last?date={Uri.EscapeDataString(date)}");
            req.Headers.Add("X-Auto-Key", autoKey);
            return req;
        }

        private static readonly HttpClient Http = new() { Timeout = Timeout.InfiniteTimeSpan };
        private static readonly string StatePath = Path.Combine(AppContext.BaseDirectory, "labventure_daily_state.json");
        private static readonly string ReportDir = Path.Combine(AppContext.BaseDirectory, "logs", "dailyreport");
        private static readonly JsonSerializerOptions JsonOpt = new() { WriteIndented = true };

        public TaskSpec Spec { get; } = new TaskSpec(
            Name: TaskName,
            Group: "LABVENTURE",
            Priority: TaskPriority.Normal,
            Policy: RunPolicy.DropIfRunning,
            Timeout: TimeSpan.FromMinutes(7));   // saved check + login + 5 min HTTP + read last result

        // Manual test: put this file beside Uroboros.exe with a date (YYYY-MM-DD) inside → one run for that date
        // on the next tick, whether or not it is saved. The file is deleted when picked up.
        private static readonly string ForcePath = Path.Combine(AppContext.BaseDirectory, "labventure_daily_force.txt");

        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            if (File.Exists(ForcePath)) { await RunForcedAsync(ctx, ct).ConfigureAwait(false); return; }

            var nowTh = DateTime.UtcNow.AddHours(7);
            var reportDate = nowTh.Date.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

            if (nowTh.TimeOfDay < DayStart) return;

            // source of truth = LabVenture DB (summary_table), not our state file
            var (saved, why) = await IsSavedAsync(reportDate, ct).ConfigureAwait(false);
            var step = Decide(nowTh.TimeOfDay, saved);
            if (step == Step.Done) return;
            if (step == Step.Wait)
            {
                LogWarn(ctx, $"[DAILYRPT] {reportDate} cannot ask LabVenture if saved ({why}) → next tick");
                return;
            }

            var st = LoadState();
            if (st.Date != reportDate) st = new DailyState { Date = reportDate };

            var attempt = await RunAttemptAsync(ctx, reportDate, st.Attempts.Count + 1, ct).ConfigureAwait(false);
            attempt.FinishedUtc = DateTime.UtcNow;
            st.Attempts.Add(attempt);
            st.Done = attempt.Result is "OK" or "SKIPPED";
            SaveState(st);
            var file = WriteReport(st, attempt);

            if (st.Done)
            {
                LogInfo(ctx, $"[DAILYRPT] {reportDate} #{attempt.No} {attempt.Result} · {attempt.Message}");
                return;
            }

            // still not in LabVenture DB → the next tick asks /saved again and retries
            var sb = new StringBuilder($"[DAILYRPT] {reportDate} #{attempt.No} {attempt.Result} missing={attempt.MissingCount}");
            if (!string.IsNullOrEmpty(attempt.Message)) sb.Append($" · {attempt.Message}");
            foreach (var line in attempt.MissingLines()) sb.Append("\n    ").Append(line);
            sb.Append($"\n    → retry next tick · {file}");
            LogWarn(ctx, sb.ToString());
        }

        /// <summary>GET /daily-report/saved?date= → (true|false, null), or (null, reason) when LabVenture can't be asked.</summary>
        private static async Task<(bool? Saved, string? Why)> IsSavedAsync(string date, CancellationToken ct)
        {
            try
            {
                using var t = CancellationTokenSource.CreateLinkedTokenSource(ct);
                t.CancelAfter(TimeSpan.FromSeconds(20));
                using var req = SavedRequest(date);
                using var resp = await Http.SendAsync(req, t.Token).ConfigureAwait(false);
                var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                if (resp.StatusCode == HttpStatusCode.Unauthorized)
                    return (null, $"HTTP 401 — LabVenture apiGate rejected the call; set {LabVentureClient.ServiceKeyEnv} (= BELLBEAST_SERVICE_KEY in LabVenture .env)" +
                                  (LabVentureClient.HasServiceKey ? " — key is set but does not match" : " — key not set"));
                if (!resp.IsSuccessStatusCode) return (null, $"HTTP {(int)resp.StatusCode}: {Trim(body)}");
                return JsonNode.Parse(body)?["saved"] is JsonValue v && v.TryGetValue<bool>(out var b)
                    ? (b, null)
                    : (null, $"bad response: {Trim(body)}");
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (Exception ex) { return (null, ex.Message); }
        }

        // ── manual run (force file) ────────────────────────────────────────

        private static async Task RunForcedAsync(EngineContext ctx, CancellationToken ct)
        {
            string text = "";
            try { text = File.ReadAllText(ForcePath).Trim(); File.Delete(ForcePath); } catch { }
            var date = text.Length > 0 ? text : DateTime.UtcNow.AddHours(7).Date.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            if (!DateTime.TryParseExact(date, "yyyy-MM-dd", CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.None, out _))
                throw new InvalidOperationException($"[DAILYRPT] force file: bad date '{date}' (want YYYY-MM-DD)");

            LogInfo(ctx, $"[DAILYRPT] MANUAL run date={date}");
            var a = await RunAttemptAsync(ctx, date, 0, ct).ConfigureAwait(false);   // attempt 0 = manual
            a.FinishedUtc = DateTime.UtcNow;
            bool ok = a.Result is "OK" or "SKIPPED";
            var file = WriteReport(new DailyState { Date = date, Done = ok, Attempts = { a } }, a, "_manual");

            var sb = new StringBuilder($"[DAILYRPT] MANUAL date={date} result={a.Result} missing={a.MissingCount}");
            if (!string.IsNullOrEmpty(a.Message)) sb.Append($" · {a.Message}");
            foreach (var line in a.MissingLines()) sb.Append("\n    ").Append(line);
            sb.Append($"\n    → {file}");
            if (ok) LogInfo(ctx, sb.ToString());
            else { LogWarn(ctx, sb.ToString()); throw new InvalidOperationException($"manual daily report {date}: {a.Result} (missing={a.MissingCount})"); }
        }

        // ── one attempt ────────────────────────────────────────────────────

        private static async Task<Attempt> RunAttemptAsync(EngineContext ctx, string date, int no, CancellationToken ct)
        {
            var a = new Attempt { No = no, StartedAt = DateTime.UtcNow.AddHours(7).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) };
            var baseUrl = BaseUrl;
            var key = Environment.GetEnvironmentVariable("LABVENTURE_AUTO_KEY") ?? "";

            try
            {
                if (string.IsNullOrWhiteSpace(key))
                    return a.Fail("ERROR", "LABVENTURE_AUTO_KEY not set");
                if (StageManager.Current != 1)
                    return a.Fail("ERROR", $"AquaDAT not ready (stage={StageManager.Current})");

                var token = await new AquadatFastCli.AquadatFastQuery().LoginToAPI(ct).ConfigureAwait(false);
                if (string.IsNullOrWhiteSpace(token))
                    return a.Fail("ERROR", "AquaDAT login failed (empty token)");

                LogInfo(ctx, $"[DAILYRPT] {date} attempt #{no} → {baseUrl}/auto-run");
                using var req = AutoRunRequest(date, no, key, token);

                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeout.CancelAfter(HttpTimeout);
                HttpResponseMessage resp;
                try
                {
                    resp = await Http.SendAsync(req, timeout.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    // LabVenture keeps going and records the result → read what it has so far
                    return await FromLastAsync(a, baseUrl, key, date, $"timeout {HttpTimeout.TotalMinutes:0} min", ct).ConfigureAwait(false);
                }

                using (resp)
                {
                    var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                    if (resp.StatusCode == HttpStatusCode.Conflict)   // previous attempt still running there
                        return await FromLastAsync(a, baseUrl, key, date, "previous run still running", ct).ConfigureAwait(false);
                    if (!resp.IsSuccessStatusCode)
                        return a.Fail("ERROR", $"HTTP {(int)resp.StatusCode}: {Trim(body)}");
                    a.Apply(JsonNode.Parse(body));
                    return a;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                return a.Fail("ERROR", ex.Message);
            }
        }

        // Timed out / busy: take the parameter list from the latest finished attempt LabVenture recorded
        private static async Task<Attempt> FromLastAsync(Attempt a, string baseUrl, string key, string date, string why, CancellationToken ct)
        {
            a.Result = "TIMEOUT";
            a.Message = why;
            try
            {
                using var req = LastRequest(date, key);
                using var t = CancellationTokenSource.CreateLinkedTokenSource(ct);
                t.CancelAfter(TimeSpan.FromSeconds(20));
                using var resp = await Http.SendAsync(req, t.Token).ConfigureAwait(false);
                var node = JsonNode.Parse(await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false));
                var fin = node?["lastFinished"];
                if (fin != null)
                {
                    a.Missing = fin["missing"]?.ToJsonString();
                    a.MissingCount = fin["missing_count"].AsInt();
                    a.Message = $"{why} · last finished: #{fin["attempt"]} {fin["result"]} {fin["finished_at"]}";
                }
            }
            catch (Exception ex) { a.Message = $"{why} · read last failed: {ex.Message}"; }
            return a;
        }

        private static string Trim(string s) => s.Length > 300 ? s[..300] + "…" : s;

        // Uroboros' logger only writes to the console (hidden in fullscale) → also append to logs/dailyreport/dailyreport.log
        private static void LogInfo(EngineContext ctx, string msg) { ctx.Log.Info(msg); AppendLog("INFO", msg); }
        private static void LogWarn(EngineContext ctx, string msg) { ctx.Log.Warn(msg); AppendLog("WARN", msg); }
        private static void AppendLog(string level, string msg)
        {
            try
            {
                Directory.CreateDirectory(ReportDir);
                var ts = DateTime.UtcNow.AddHours(7).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
                File.AppendAllText(Path.Combine(ReportDir, "dailyreport.log"), $"{ts} {level} {msg}{Environment.NewLine}", Encoding.UTF8);
            }
            catch { }
        }

        // ── state + report file ───────────────────────────────────────────

        private static DailyState LoadState()
        {
            try { return File.Exists(StatePath) ? JsonSerializer.Deserialize<DailyState>(File.ReadAllText(StatePath)) ?? new() : new(); }
            catch { return new(); }
        }

        private static void SaveState(DailyState st)
        {
            try { File.WriteAllText(StatePath, JsonSerializer.Serialize(st, JsonOpt)); } catch { }
        }

        private static string WriteReport(DailyState st, Attempt? last, string suffix = "")
        {
            var file = Path.Combine(ReportDir, st.Date + suffix + ".json");
            try
            {
                Directory.CreateDirectory(ReportDir);
                File.WriteAllText(file, JsonSerializer.Serialize(new
                {
                    date = st.Date,
                    status = st.Done ? last?.Result : "NOT_SAVED",   // NOT_SAVED = last attempt failed, next tick retries
                    attempts = st.Attempts.Select(x => new
                    {
                        x.No, x.StartedAt, x.Result, x.Message, x.MissingCount,
                        missing = x.Missing != null ? JsonNode.Parse(x.Missing) : null,
                    }),
                }, new JsonSerializerOptions { WriteIndented = true, Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping }));
            }
            catch { }
            return file;
        }

        public sealed class DailyState
        {
            public string Date { get; set; } = "";
            public bool Done { get; set; }
            public List<Attempt> Attempts { get; set; } = new();
        }

        public sealed class Attempt
        {
            public int No { get; set; }
            public string StartedAt { get; set; } = "";
            public string Result { get; set; } = "";       // OK | SKIPPED | INCOMPLETE | ERROR | TIMEOUT
            public string? Message { get; set; }
            public int? MissingCount { get; set; }
            public string? Missing { get; set; }           // JSON [{ section, items: [label] }]
            public DateTime FinishedUtc { get; set; }

            public Attempt Fail(string result, string msg) { Result = result; Message = msg; return this; }

            public void Apply(JsonNode? n)
            {
                Result = n?["result"]?.ToString() ?? "ERROR";
                Message = n?["message"]?.ToString();
                MissingCount = n?["missing_count"].AsInt();
                var m = n?["missing"];
                Missing = m is JsonArray ? m.ToJsonString() : null;
            }

            // "section · item" per red box
            public IEnumerable<string> MissingLines()
            {
                if (Missing == null) yield break;
                JsonArray? arr = null;
                try { arr = JsonNode.Parse(Missing) as JsonArray; } catch { }
                if (arr == null) yield break;
                foreach (var sec in arr)
                {
                    var name = sec?["section"]?.ToString() ?? "";
                    if (sec?["items"] is JsonArray items)
                        foreach (var it in items) yield return $"{name} · {it}";
                }
            }
        }
    }
}
