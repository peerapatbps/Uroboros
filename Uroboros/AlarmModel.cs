#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    // ======================================================================
    // Alarm engine core (pure logic + sqlite sources). No network here.
    // Design: docs in plan file grill-me-grill-me-hashed-hopper.md
    //  - threshold  : absolute limit, active in FSNL and SYNC
    //  - anomaly    : |z| of latest vs moving window (30 x 30s), SYNC only
    //  - lab_sample : Event Class rule evaluated per NEW lab sample
    //  - level-based output, no ack (ack is the device's job)
    // ======================================================================

    public enum AlarmMode { FSNL, SYNC }

    // ---------------------------------------------------------------- config

    public sealed class AlarmModeConfig
    {
        public double WarmupMinutes { get; set; } = 30;   // FSNL length after engine start (= window × interval)
        public double MinFreshRatio { get; set; } = 0.9;  // fresh samples / window needed for a param to be "ready"
        public int StaleSec { get; set; } = 300;          // source not updated for this long = stale
        public int IntervalSec { get; set; } = 60;        // history sampling interval (must match metric.history.sample)
        public int ClearGraceSec { get; set; } = 120;     // keep sending active:false this long after a clear
    }

    public sealed class AlarmRule
    {
        public string Id { get; set; } = "";
        public string Type { get; set; } = "threshold";   // threshold | anomaly
        public bool Enabled { get; set; } = true;
        public string Stream { get; set; } = "";
        public string Param { get; set; } = "";
        public string Zone { get; set; } = "";
        public string Severity { get; set; } = "warning"; // info | warning | critical
        public string Title { get; set; } = "";
        public string Unit { get; set; } = "";
        public int Decimals { get; set; } = 0;
        public int ForPolls { get; set; } = 1;

        // anomaly
        public double K { get; set; } = 2.0;
        public int Window { get; set; } = 30;
        public double SigmaFloor { get; set; } = 0.0;
        public double PctFloor { get; set; } = 0.0;       // min band half-width as % of mean (3 = ±3%)

        // threshold
        public string Op { get; set; } = ">";
        public double Value { get; set; }
        public double Hysteresis { get; set; }

        public List<string> MessageTemplate { get; set; } = new();
        public string? FallbackText { get; set; }
        public int Repeat { get; set; } = 2;
        public int TtlSec { get; set; } = 300;
        /// <summary>Passed through to the feed as-is (annunciator layout: map / value / status).</summary>
        public JsonElement? Ui { get; set; }
    }

    public sealed class AlarmRulesConfig
    {
        public AlarmModeConfig Mode { get; set; } = new();
        public List<AlarmRule> Rules { get; set; } = new();

        private static readonly JsonSerializerOptions Opt = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            PropertyNameCaseInsensitive = true,
            ReadCommentHandling = JsonCommentHandling.Skip,
            AllowTrailingCommas = true,
        };

        public static AlarmRulesConfig Parse(string json)
            => JsonSerializer.Deserialize<AlarmRulesConfig>(json, Opt) ?? new AlarmRulesConfig();

        public static AlarmRulesConfig Load(string path)
            => File.Exists(path) ? Parse(File.ReadAllText(path)) : new AlarmRulesConfig();
    }

    /// <summary>Rule derived from a LabVenture Event Class (source kind lab_sample).</summary>
    public sealed class LabRule
    {
        public string Id { get; set; } = "";
        public int ConfigParamId { get; set; }
        public string Op { get; set; } = ">";
        public double Value { get; set; }
        public double Hysteresis { get; set; }
        public int ForPolls { get; set; } = 1;
        public int MaxAgeMin { get; set; } = 480;
        public string Severity { get; set; } = "warning";
        public string Zone { get; set; } = "";
        public string Title { get; set; } = "";
        public string Unit { get; set; } = "";
        public int Decimals { get; set; } = 2;
        public List<string> MessageTemplate { get; set; } = new();
        public string? FallbackText { get; set; }
        public JsonElement? Ui { get; set; }
    }

    // ------------------------------------------------------------ event class

    /// <summary>
    /// Event Class as published by LabVenture (Overview §3.1). source_metric may be
    /// an object { kind, configparam_id } or a string like "lab:123".
    /// </summary>
    public sealed class EventClass
    {
        public string EventClassId { get; set; } = "";
        public string? Category { get; set; }
        public string Severity { get; set; } = "warning";
        public JsonElement? SourceMetric { get; set; }
        public int? ConfigParamId { get; set; }
        public EventClassRule? Rule { get; set; }
        public string? AudioMode { get; set; }
        public List<string>? MessageTemplate { get; set; }
        public string? FallbackText { get; set; }
        public string? Title { get; set; }
        public JsonElement? Ui { get; set; }
        public string? Zone { get; set; }
        public bool Enabled { get; set; } = true;

        private static readonly JsonSerializerOptions Opt = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            PropertyNameCaseInsensitive = true,
            NumberHandling = JsonNumberHandling.AllowReadingFromString,
        };

        /// <summary>Accepts a bare array or an object wrapping it in items / event_classes / data.</summary>
        public static List<EventClass> ParseList(string json)
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            JsonElement arr = root;
            if (root.ValueKind == JsonValueKind.Object)
            {
                arr = default;
                foreach (var name in new[] { "items", "event_classes", "eventclasses", "data" })
                    if (root.TryGetProperty(name, out var a) && a.ValueKind == JsonValueKind.Array) { arr = a; break; }
            }
            var list = new List<EventClass>();
            if (arr.ValueKind != JsonValueKind.Array) return list;
            foreach (var el in arr.EnumerateArray())
            {
                try
                {
                    var ec = el.Deserialize<EventClass>(Opt);
                    if (ec != null && !string.IsNullOrWhiteSpace(ec.EventClassId)) list.Add(ec);
                }
                catch (JsonException) { /* skip malformed entry, keep the rest */ }
            }
            return list;
        }

        public int? ResolveConfigParamId()
        {
            if (ConfigParamId.HasValue) return ConfigParamId;
            if (SourceMetric is not { } sm) return null;

            if (sm.ValueKind == JsonValueKind.Object)
            {
                if (sm.TryGetProperty("configparam_id", out var c))
                {
                    if (c.ValueKind == JsonValueKind.Number && c.TryGetInt32(out var i)) return i;
                    if (c.ValueKind == JsonValueKind.String && int.TryParse(c.GetString(), out var j)) return j;
                }
                return null;
            }
            if (sm.ValueKind == JsonValueKind.String)
            {
                var s = sm.GetString() ?? "";
                foreach (var prefix in new[] { "lab:", "lab.", "configparam:" })
                    if (s.StartsWith(prefix, StringComparison.OrdinalIgnoreCase)
                        && int.TryParse(s.AsSpan(prefix.Length), out var id)) return id;
            }
            return null;
        }

        /// <summary>
        /// Realtime source: "STREAM.param" (e.g. "CHEM1.cl_S3") or { stream, param }.
        /// Lab sources ("lab:123", { configparam_id }) return null.
        /// </summary>
        public (string Stream, string Param)? ResolveRealtime()
        {
            if (ResolveConfigParamId() != null || SourceMetric is not { } sm) return null;
            string? stream = null, param = null;
            if (sm.ValueKind == JsonValueKind.String)
            {
                var s = (sm.GetString() ?? "").Trim();
                var dot = s.IndexOf('.');
                if (dot > 0 && dot < s.Length - 1 && !s.Contains(':')) { stream = s[..dot]; param = s[(dot + 1)..]; }
            }
            else if (sm.ValueKind == JsonValueKind.Object
                     && sm.TryGetProperty("stream", out var st) && st.ValueKind == JsonValueKind.String
                     && sm.TryGetProperty("param", out var pa) && pa.ValueKind == JsonValueKind.String)
            {
                stream = st.GetString(); param = pa.GetString();
            }
            if (string.IsNullOrWhiteSpace(stream) || string.IsNullOrWhiteSpace(param)) return null;
            return (stream.Trim().ToUpperInvariant(), param.Trim());
        }

        /// <summary>Threshold rule on metrics_current for a realtime Event Class. Id = "ec:&lt;event_class_id&gt;".</summary>
        public AlarmRule? ToRealtimeRule()
        {
            if (!Enabled || Rule == null) return null;
            var rt = ResolveRealtime();
            if (rt == null) return null;
            return new AlarmRule
            {
                Id = "ec:" + EventClassId,
                Type = "threshold",
                Enabled = true,
                Stream = rt.Value.Stream,
                Param = rt.Value.Param,
                Zone = Zone ?? "",
                Severity = Severity,
                Title = Title ?? EventClassId,
                Unit = Rule.Unit ?? "",
                Decimals = Math.Clamp(Rule.Decimals ?? 2, 0, 6),
                ForPolls = Math.Max(1, Rule.ForPolls ?? 1),
                Op = Rule.Op ?? ">",
                Value = Rule.Value,
                Hysteresis = Rule.Hysteresis,
                MessageTemplate = MessageTemplate ?? new(),
                FallbackText = FallbackText,
                Ui = Ui,
            };
        }

        public LabRule? ToLabRule()
        {
            if (!Enabled || Rule == null) return null;
            var id = ResolveConfigParamId();
            if (id == null) return null;
            return new LabRule
            {
                Id = EventClassId,
                ConfigParamId = id.Value,
                Op = Rule.Op ?? ">",
                Value = Rule.Value,
                Hysteresis = Rule.Hysteresis,
                ForPolls = Math.Max(1, Rule.ForPolls ?? 1),
                MaxAgeMin = Rule.MaxAgeMin ?? 480,
                Severity = Severity,
                Zone = Zone ?? "",
                Title = Title ?? EventClassId,
                Unit = Rule.Unit ?? "",
                Decimals = Math.Clamp(Rule.Decimals ?? 2, 0, 6),
                MessageTemplate = MessageTemplate ?? new(),
                FallbackText = FallbackText,
                Ui = Ui,
            };
        }
    }

    public sealed class EventClassRule
    {
        public string? Op { get; set; }
        public double Value { get; set; }
        public string? Unit { get; set; }
        public double Hysteresis { get; set; }
        public int? ForPolls { get; set; }
        public int? MaxAgeMin { get; set; }
        public int? Decimals { get; set; }   // precision of {value}/{limit}; null = 2
    }

    // ------------------------------------------------------------------ math

    /// <summary>EffSigma = the σ actually used for z and the ±k band (after sigma_floor / pct_floor).</summary>
    public readonly record struct AnomalyResult(double Latest, double Mean, double Sigma, double Z, double EffSigma);

    public static class AnomalyMath
    {
        /// <summary>
        /// z of <paramref name="latest"/> against a baseline of the PREVIOUS samples (latest not included,
        /// so a step is not diluted and z is not capped at (n-1)/√n). Population σ.
        /// Effective σ = max(σ, sigmaFloor, pctFloor% × |mean| / k), so
        /// |z| ≥ k  ⇔  |latest − mean| ≥ max(k·σ, k·sigmaFloor, pctFloor% × |mean|).
        /// pctFloor stops a quiet signal (tiny σ) from alarming on small, harmless moves.
        /// </summary>
        public static AnomalyResult Evaluate(
            IReadOnlyList<double> baselineOldestFirst, double latest, double sigmaFloor, double pctFloor = 0, double k = 0)
        {
            var n = baselineOldestFirst.Count;
            if (n == 0) return new AnomalyResult(latest, latest, 0, 0, Math.Max(sigmaFloor, 1e-12));

            double sum = 0;
            for (var i = 0; i < n; i++) sum += baselineOldestFirst[i];
            var mean = sum / n;

            double sq = 0;
            for (var i = 0; i < n; i++) { var d = baselineOldestFirst[i] - mean; sq += d * d; }
            var sigma = Math.Sqrt(sq / n);

            var pctSigma = pctFloor > 0 && k > 0 ? pctFloor / 100.0 * Math.Abs(mean) / k : 0;
            var eff = Math.Max(Math.Max(Math.Max(sigma, sigmaFloor), pctSigma), 1e-12);
            return new AnomalyResult(latest, mean, sigma, (latest - mean) / eff, eff);
        }

        public static bool Breach(string op, double v, double thr, double hyst, bool wasActive)
        {
            hyst = Math.Abs(hyst);
            return op switch
            {
                ">" => wasActive ? v > thr - hyst : v > thr,
                ">=" => wasActive ? v >= thr - hyst : v >= thr,
                "<" => wasActive ? v < thr + hyst : v < thr,
                "<=" => wasActive ? v <= thr + hyst : v <= thr,
                "==" => Math.Abs(v - thr) < 1e-9,
                "!=" => Math.Abs(v - thr) >= 1e-9,
                _ => false,
            };
        }
    }

    public sealed class HistoryPoint
    {
        [JsonPropertyName("ts")] public string Ts { get; set; } = "";
        [JsonPropertyName("value")] public double Value { get; set; }
        [JsonPropertyName("src_ts")] public string? SrcTs { get; set; }
        [JsonPropertyName("mean")] public double? Mean { get; set; }
        [JsonPropertyName("sigma")] public double? Sigma { get; set; }
        [JsonPropertyName("z")] public double? Z { get; set; }
        [JsonPropertyName("upper")] public double? Upper { get; set; }
        [JsonPropertyName("lower")] public double? Lower { get; set; }
    }

    public static class HistorySeries
    {
        /// <summary>
        /// Oldest-first series for charting. When k is supplied each point also carries the rolling
        /// mean/σ/z/±kσ computed exactly like alarm.eval does (baseline = the window samples before that point).
        /// Pass newest-first rows holding up to n + window entries.
        /// </summary>
        public static List<HistoryPoint> Build(
            IReadOnlyList<HistoryRow> rowsNewestFirst, int n, int window, double sigmaFloor, double? k, double pctFloor = 0)
        {
            var asc = rowsNewestFirst.Reverse().ToList();
            var points = new List<HistoryPoint>(asc.Count);

            for (var i = 0; i < asc.Count; i++)
            {
                var p = new HistoryPoint
                {
                    Ts = asc[i].Ts.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    Value = asc[i].Value,
                    SrcTs = asc[i].SrcTs?.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                };

                if (k.HasValue && window >= 2 && i >= window)
                {
                    var w = new List<double>(window);
                    for (var j = i - window; j < i; j++) w.Add(asc[j].Value);
                    var res = AnomalyMath.Evaluate(w, asc[i].Value, sigmaFloor, pctFloor, k.Value);
                    p.Mean = res.Mean;
                    p.Sigma = res.Sigma;
                    p.Z = res.Z;
                    p.Upper = res.Mean + k.Value * res.EffSigma;
                    p.Lower = res.Mean - k.Value * res.EffSigma;
                }
                points.Add(p);
            }

            // only the newest n points are returned; the extra head rows existed to warm the window
            return points.Count > n ? points.GetRange(points.Count - n, n) : points;
        }
    }

    // --------------------------------------------------------------- sources

    public readonly record struct MetricPoint(double Value, DateTimeOffset? SrcTs);
    public readonly record struct HistoryRow(DateTimeOffset Ts, double Value, DateTimeOffset? SrcTs);
    public readonly record struct LabSample(DateTime SampleTime, double Value);

    public interface IAlarmDataSource
    {
        MetricPoint? GetCurrent(string stream, string param);
        /// <summary>Newest first.</summary>
        IReadOnlyList<HistoryRow> GetHistory(string stream, string param, int count);
        /// <summary>Distinct (date,time) samples, newest first.</summary>
        IReadOnlyList<LabSample> GetLabSamples(int configParamId, int count);
    }

    public static class AlarmTime
    {
        // metrics_current / metric_history store 'yyyy-MM-dd HH:mm:ss' already shifted to UTC+7
        public static DateTimeOffset? ParseTs(string? s)
        {
            if (string.IsNullOrWhiteSpace(s)) return null;
            if (!DateTime.TryParseExact(s, "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture,
                    DateTimeStyles.None, out var dt)) return null;
            return new DateTimeOffset(dt, TimeSpan.FromHours(7));
        }
    }

    public sealed class SqliteAlarmDataSource : IAlarmDataSource
    {
        private readonly string _dataDb;
        private readonly string _historyDb;

        public SqliteAlarmDataSource(string dataDbPath, string historyDbPath)
        {
            _dataDb = dataDbPath;
            _historyDb = historyDbPath;
        }

        private static SqliteConnection OpenRo(string path)
        {
            var c = new SqliteConnection($"Data Source={path};Mode=ReadOnly;");
            c.Open();
            return c;
        }

        public MetricPoint? GetCurrent(string stream, string param)
        {
            if (!File.Exists(_dataDb)) return null;
            try
            {
                using var c = OpenRo(_dataDb);
                using var cmd = c.CreateCommand();
                cmd.CommandText = "SELECT value_real, ts_utc FROM metrics_current WHERE stream=$s AND param=$p";
                cmd.Parameters.AddWithValue("$s", stream.ToUpperInvariant());
                cmd.Parameters.AddWithValue("$p", param);
                using var r = cmd.ExecuteReader();
                if (!r.Read() || r.IsDBNull(0)) return null;
                return new MetricPoint(r.GetDouble(0), AlarmTime.ParseTs(r.IsDBNull(1) ? null : r.GetString(1)));
            }
            catch (SqliteException) { return null; }
        }

        public IReadOnlyList<HistoryRow> GetHistory(string stream, string param, int count)
        {
            var list = new List<HistoryRow>();
            if (!File.Exists(_historyDb)) return list;
            try
            {
                using var c = OpenRo(_historyDb);
                using var cmd = c.CreateCommand();
                cmd.CommandText = @"SELECT ts, value, src_ts FROM metric_history
                                    WHERE stream=$s AND param=$p ORDER BY ts DESC LIMIT $n";
                cmd.Parameters.AddWithValue("$s", stream.ToUpperInvariant());
                cmd.Parameters.AddWithValue("$p", param);
                cmd.Parameters.AddWithValue("$n", count);
                using var r = cmd.ExecuteReader();
                while (r.Read())
                {
                    var ts = AlarmTime.ParseTs(r.GetString(0));
                    if (ts == null) continue;
                    list.Add(new HistoryRow(ts.Value, r.GetDouble(1),
                        AlarmTime.ParseTs(r.IsDBNull(2) ? null : r.GetString(2))));
                }
            }
            catch (SqliteException) { }
            return list;
        }

        public IReadOnlyList<LabSample> GetLabSamples(int configParamId, int count)
        {
            var list = new List<LabSample>();
            if (!File.Exists(_dataDb)) return list;
            try
            {
                using var c = OpenRo(_dataDb);
                using var cmd = c.CreateCommand();
                cmd.CommandText = @"SELECT sample_date, sample_time, MAX(value_real)
                                    FROM lab_import_daily
                                    WHERE configparam_id=$id AND value_real IS NOT NULL
                                    GROUP BY sample_date, sample_time
                                    ORDER BY sample_date DESC, sample_time DESC LIMIT $n";
                cmd.Parameters.AddWithValue("$id", configParamId);
                cmd.Parameters.AddWithValue("$n", count);
                using var r = cmd.ExecuteReader();
                while (r.Read())
                {
                    var txt = $"{r.GetString(0)} {r.GetString(1)}";
                    if (!DateTime.TryParse(txt, CultureInfo.InvariantCulture, DateTimeStyles.None, out var dt)) continue;
                    list.Add(new LabSample(dt, r.GetDouble(2)));
                }
            }
            catch (SqliteException) { }
            return list;
        }
    }

    // ------------------------------------------------------------- readiness

    public static class AnomalyReadiness
    {
        /// <summary>
        /// rowsNewestFirst must hold up to window+1 rows. A param is ready when the window is
        /// contiguous in time, the source really updated (src_ts moved) for >= minFreshRatio of
        /// the samples, and the newest sample/source is not stale.
        /// </summary>
        public static (bool Ready, string Reason) Check(
            IReadOnlyList<HistoryRow> rowsNewestFirst, int window, AlarmModeConfig cfg, DateTimeOffset now)
        {
            if (rowsNewestFirst.Count < window + 1)
                return (false, $"history {rowsNewestFirst.Count}/{window + 1} rows");

            var newest = rowsNewestFirst[0];
            if ((now - newest.Ts).TotalSeconds > cfg.StaleSec)
                return (false, "history stale (sampler not running?)");
            if (newest.SrcTs == null || (now - newest.SrcTs.Value).TotalSeconds > cfg.StaleSec)
                return (false, "source stale");

            var oldestInWindow = rowsNewestFirst[window - 1];
            var maxSpan = window * cfg.IntervalSec * 1.5;
            if ((newest.Ts - oldestInWindow.Ts).TotalSeconds > maxSpan)
                return (false, "gap inside window");

            var fresh = 0;
            for (var i = 0; i < window; i++)
            {
                var cur = rowsNewestFirst[i].SrcTs;
                var prev = rowsNewestFirst[i + 1].SrcTs;
                if (cur != null && cur != prev) fresh++;
            }
            var ratio = (double)fresh / window;
            return ratio >= cfg.MinFreshRatio
                ? (true, $"fresh {fresh}/{window}")
                : (false, $"fresh {fresh}/{window} < {cfg.MinFreshRatio:P0}");
        }
    }

    public static class AlarmModePolicy
    {
        /// <summary>
        /// SYNC only after the FSNL warm-up period AND at least one anomaly param has a ready window
        /// (or there are no anomaly rules at all). Otherwise stay / fall back to FSNL.
        /// </summary>
        public static AlarmMode Decide(TimeSpan sinceStart, double warmupMinutes, int readyCount, int totalAnomalyRules)
        {
            if (sinceStart.TotalMinutes < warmupMinutes) return AlarmMode.FSNL;
            if (totalAnomalyRules == 0 || readyCount > 0) return AlarmMode.SYNC;
            return AlarmMode.FSNL;
        }
    }

    public static class AlarmModeManager
    {
        private static int _mode; // 0 FSNL, 1 SYNC
        public static readonly DateTimeOffset StartedAt = ProcessStart();

        public static AlarmMode Current => (AlarmMode)Volatile.Read(ref _mode);
        public static string Name => Current.ToString();

        /// <returns>true when the mode changed.</returns>
        public static bool Set(AlarmMode m)
            => Interlocked.Exchange(ref _mode, (int)m) != (int)m;

        private static DateTimeOffset ProcessStart()
        {
            try { return new DateTimeOffset(System.Diagnostics.Process.GetCurrentProcess().StartTime.ToUniversalTime(), TimeSpan.Zero); }
            catch { return DateTimeOffset.UtcNow; }
        }
    }

    // -------------------------------------------------------------- resolver

    public static class ClipResolver
    {
        /// <summary>
        /// Fixed precision, except an all-zero fraction is dropped: (22, 2) -> "22" but (22.8, 2) -> "22.80".
        /// </summary>
        public static string FormatNumber(double v, int decimals)
        {
            var s = v.ToString("F" + Math.Max(0, decimals), CultureInfo.InvariantCulture);
            var dot = s.IndexOf('.');
            if (dot >= 0 && s[(dot + 1)..].All(ch => ch == '0')) s = s[..dot];
            // "-0" -> "0"
            if (s.StartsWith('-') && s.All(ch => ch == '-' || ch == '0')) s = s[1..];
            return s;
        }

        /// <summary>
        /// Thai reading. Integer part with place values, decimals digit by digit (fixed precision = deterministic,
        /// but an all-zero fraction is not spoken): 8650 -> n_8,p_phan,n_6,p_roi,n_5,p_sip ; 21 -> n_yi,p_sip,n_et ;
        /// 1.40 -> n_1,dot,n_4,n_0 ; 22.00 -> n_yi,p_sip,n_2 ; -2.5 -> neg,n_2,dot,n_5
        /// </summary>
        public static List<string> NumberToClips(double v, int decimals)
        {
            var clips = new List<string>();
            var s = FormatNumber(v, decimals);
            if (s.StartsWith('-')) { clips.Add("neg"); s = s[1..]; }

            var dot = s.IndexOf('.');
            ReadInteger(dot < 0 ? s : s[..dot], clips);
            if (dot >= 0)
            {
                clips.Add("dot");
                foreach (var ch in s[(dot + 1)..]) clips.Add("n_" + ch);
            }
            return clips;
        }

        private static readonly string[] Places = { "", "p_sip", "p_roi", "p_phan", "p_muen", "p_saen" };

        private static void ReadInteger(string digits, List<string> clips)
        {
            digits = digits.TrimStart('0');
            if (digits.Length == 0) { clips.Add("n_0"); return; }
            if (digits.Length > 6)
            {
                // millions repeat the pattern: 2,500,001 -> สองล้าน ห้าแสน เอ็ด
                ReadInteger(digits[..^6], clips);
                clips.Add("p_lan");
                var rest = digits[^6..].TrimStart('0');
                if (rest.Length > 0) ReadGroup(rest, clips, hasHigher: true);
                return;
            }
            ReadGroup(digits, clips, hasHigher: false);
        }

        /// <param name="d">1–6 digits without leading zeros</param>
        private static void ReadGroup(string d, List<string> clips, bool hasHigher)
        {
            for (var i = 0; i < d.Length; i++)
            {
                var digit = d[i] - '0';
                var pos = d.Length - 1 - i;
                if (digit == 0) continue;
                if (pos == 0)
                    clips.Add(digit == 1 && (hasHigher || d.Length > 1) ? "n_et" : "n_" + digit);   // 11 สิบเอ็ด, 101 ร้อยเอ็ด
                else if (pos == 1)
                {
                    if (digit == 2) clips.Add("n_yi");                                               // 20 ยี่สิบ
                    else if (digit != 1) clips.Add("n_" + digit);                                    // 10 สิบ (no หนึ่ง)
                    clips.Add("p_sip");
                }
                else
                {
                    clips.Add("n_" + digit);
                    clips.Add(Places[pos]);
                }
            }
        }

        /// <summary>
        /// Template tokens are clip ids, except "{name}" placeholders which expand to number clips
        /// using the supplied (value, decimals). Unknown placeholders are dropped.
        /// </summary>
        public static List<string> BuildPlaylist(
            IEnumerable<string> template, IReadOnlyDictionary<string, (double Value, int Decimals)> numbers)
        {
            var playlist = new List<string>();
            foreach (var tok in template)
            {
                if (tok.Length > 2 && tok[0] == '{' && tok[^1] == '}')
                {
                    var key = tok[1..^1];
                    if (numbers.TryGetValue(key, out var n)) playlist.AddRange(NumberToClips(n.Value, n.Decimals));
                    continue;
                }
                playlist.Add(tok);
            }
            return playlist;
        }

        public static string BuildFallback(string? template, IReadOnlyDictionary<string, string> texts)
        {
            var s = template ?? "{title} ค่าล่าสุด {value} {unit}";
            foreach (var kv in texts) s = s.Replace("{" + kv.Key + "}", kv.Value);
            return s.Trim();
        }
    }

    // ------------------------------------------------------------- evaluator

    public sealed class AlarmItem
    {
        [JsonPropertyName("alarm_id")] public string AlarmId { get; set; } = "";
        [JsonPropertyName("kind")] public string Kind { get; set; } = "";
        [JsonPropertyName("active")] public bool Active { get; set; }
        [JsonPropertyName("severity")] public string Severity { get; set; } = "warning";
        [JsonPropertyName("zone")] public string Zone { get; set; } = "";
        [JsonPropertyName("title")] public string Title { get; set; } = "";
        [JsonPropertyName("value")] public double Value { get; set; }
        [JsonPropertyName("unit")] public string Unit { get; set; } = "";
        [JsonPropertyName("z")] public double? Z { get; set; }
        [JsonPropertyName("horn")] public string Horn { get; set; } = "warning";
        [JsonPropertyName("playlist")] public List<string> Playlist { get; set; } = new();
        [JsonPropertyName("fallback_text")] public string FallbackText { get; set; } = "";
        [JsonPropertyName("repeat")] public int Repeat { get; set; } = 2;
        [JsonPropertyName("ttl_sec")] public int TtlSec { get; set; } = 300;
        [JsonPropertyName("since")] public string? Since { get; set; }
        [JsonPropertyName("ui")] public JsonElement? Ui { get; set; }
        /// <summary>true = driven by a test-mode fake lab value (AlarmTestOverlay); omitted otherwise.</summary>
        [JsonPropertyName("test")] public bool? Test { get; set; }
    }

    /// <summary>One line of the monitoring page (BellBeast z-score chart / debug view).</summary>
    public sealed class MonitorRow
    {
        [JsonPropertyName("id")] public string Id { get; set; } = "";
        [JsonPropertyName("kind")] public string Kind { get; set; } = "";
        [JsonPropertyName("stream")] public string Stream { get; set; } = "";
        [JsonPropertyName("param")] public string Param { get; set; } = "";
        [JsonPropertyName("title")] public string Title { get; set; } = "";
        [JsonPropertyName("zone")] public string Zone { get; set; } = "";
        [JsonPropertyName("unit")] public string Unit { get; set; } = "";
        [JsonPropertyName("severity")] public string Severity { get; set; } = "";
        [JsonPropertyName("mode")] public string Mode { get; set; } = "";
        /// <summary>alerting | near | normal | not_ready | fsnl (anomaly) · alerting | normal | stale | no_data (threshold)</summary>
        [JsonPropertyName("status")] public string Status { get; set; } = "";
        [JsonPropertyName("active")] public bool Active { get; set; }
        [JsonPropertyName("ready")] public bool Ready { get; set; }
        [JsonPropertyName("reason")] public string Reason { get; set; } = "";
        [JsonPropertyName("value")] public double? Value { get; set; }
        [JsonPropertyName("last_ts")] public string? LastTs { get; set; }
        [JsonPropertyName("src_ts")] public string? SrcTs { get; set; }

        // anomaly
        [JsonPropertyName("mean")] public double? Mean { get; set; }
        [JsonPropertyName("sigma")] public double? Sigma { get; set; }
        [JsonPropertyName("z")] public double? Z { get; set; }
        [JsonPropertyName("k")] public double? K { get; set; }
        [JsonPropertyName("window")] public int? Window { get; set; }
        [JsonPropertyName("sigma_floor")] public double? SigmaFloor { get; set; }
        [JsonPropertyName("pct_floor")] public double? PctFloor { get; set; }
        [JsonPropertyName("upper")] public double? Upper { get; set; }
        [JsonPropertyName("lower")] public double? Lower { get; set; }

        // threshold
        [JsonPropertyName("op")] public string? Op { get; set; }
        [JsonPropertyName("limit")] public double? Limit { get; set; }
        [JsonPropertyName("hysteresis")] public double? Hysteresis { get; set; }
    }

    public sealed class AlarmEvaluator
    {
        private sealed class RuleState
        {
            public int Consecutive;
            public bool Active;
            public DateTimeOffset? Since;
            public DateTimeOffset? ClearedAt;
            public double LastValue;
            public double? LastZ;
            /// <summary>Raised/held by a test-mode realtime value (TestRealtimeOverlay); cleared once the episode is over.</summary>
            public bool TestDriven;
        }

        private readonly IAlarmDataSource _src;
        private readonly Dictionary<string, RuleState> _state = new();
        private readonly Dictionary<string, string> _reasons = new();

        public AlarmEvaluator(IAlarmDataSource src) => _src = src;

        /// <summary>Why a rule currently produces no evaluation (for /api/alarm/state & logs).</summary>
        public IReadOnlyDictionary<string, string> Reasons => _reasons;

        private readonly record struct Obs(bool HasData, bool Breach, double Value, double? Z = null);

        private sealed record Meta(
            string Id, string Kind, string Severity, string Zone, string Title, string Unit, int Decimals,
            IReadOnlyList<string> Template, string? Fallback, int Repeat, int TtlSec,
            double? Limit, JsonElement? Ui);

        /// <summary>Anomaly readiness count used by the mode policy.</summary>
        public (int Ready, int Total) CountAnomalyReady(AlarmRulesConfig cfg, DateTimeOffset now)
        {
            int ready = 0, total = 0;
            foreach (var r in cfg.Rules.Where(x => x.Enabled && IsAnomaly(x)))
            {
                total++;
                var rows = _src.GetHistory(r.Stream, r.Param, r.Window + 1);
                var (ok, why) = AnomalyReadiness.Check(rows, r.Window, cfg.Mode, now);
                _reasons[r.Id] = ok ? "ready" : why;
                if (ok) ready++;
            }
            return (ready, total);
        }

        /// <summary>
        /// Read-only snapshot of every enabled threshold/anomaly rule for the monitoring page:
        /// current value, window mean/σ, z, ±kσ band and why a param is (not) being evaluated.
        /// Does not touch rule state. Call under AlarmEngine.EvalLock.
        /// </summary>
        public IReadOnlyList<MonitorRow> Monitor(AlarmRulesConfig cfg, AlarmMode mode, DateTimeOffset now)
        {
            var list = new List<MonitorRow>();
            foreach (var r in cfg.Rules.Where(x => x.Enabled && !string.IsNullOrWhiteSpace(x.Id)))
            {
                var active = _state.TryGetValue(r.Id, out var st) && st.Active;
                var row = new MonitorRow
                {
                    Id = r.Id, Kind = IsAnomaly(r) ? "anomaly" : "threshold", Stream = r.Stream, Param = r.Param,
                    Title = string.IsNullOrWhiteSpace(r.Title) ? r.Id : r.Title, Zone = r.Zone, Unit = r.Unit,
                    Severity = r.Severity, Mode = mode.ToString(), Active = active,
                };

                if (IsAnomaly(r))
                {
                    var rows = _src.GetHistory(r.Stream, r.Param, r.Window + 1);
                    var (ready, why) = AnomalyReadiness.Check(rows, r.Window, cfg.Mode, now);
                    row.Ready = ready;
                    row.Reason = why;
                    row.K = r.K;
                    row.Window = r.Window;
                    row.SigmaFloor = r.SigmaFloor;
                    row.PctFloor = r.PctFloor;

                    if (rows.Count >= 3)
                    {
                        var take = Math.Min(r.Window, rows.Count - 1);
                        var w = rows.Skip(1).Take(take).Reverse().Select(x => x.Value).ToList();
                        var res = AnomalyMath.Evaluate(w, rows[0].Value, r.SigmaFloor, r.PctFloor, r.K);
                        row.Value = res.Latest;
                        row.Mean = res.Mean;
                        row.Sigma = res.Sigma;
                        row.Z = res.Z;
                        row.Upper = res.Mean + r.K * res.EffSigma;
                        row.Lower = res.Mean - r.K * res.EffSigma;
                        row.LastTs = Fmt(rows[0].Ts);
                        row.SrcTs = rows[0].SrcTs.HasValue ? Fmt(rows[0].SrcTs.Value) : null;
                    }

                    row.Status = active ? "alerting"
                        : mode != AlarmMode.SYNC ? "fsnl"
                        : !ready ? "not_ready"
                        : row.Z.HasValue && Math.Abs(row.Z.Value) >= 0.75 * r.K ? "near"
                        : "normal";
                }
                else
                {
                    var p = _src.GetCurrent(r.Stream, r.Param);
                    row.Op = r.Op;
                    row.Limit = r.Value;
                    row.Hysteresis = r.Hysteresis;
                    if (p != null)
                    {
                        row.Value = p.Value.Value;
                        row.SrcTs = p.Value.SrcTs.HasValue ? Fmt(p.Value.SrcTs.Value) : null;
                    }
                    var fresh = p?.SrcTs != null && (now - p.Value.SrcTs!.Value).TotalSeconds <= cfg.Mode.StaleSec;
                    row.Ready = fresh;
                    row.Reason = p == null ? "no data" : fresh ? "ok" : "source stale";
                    row.Status = active ? "alerting" : p == null ? "no_data" : !fresh ? "stale" : "normal";
                }
                list.Add(row);
            }
            return list;
        }

        private static string Fmt(DateTimeOffset t)
            => t.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        public IReadOnlyList<AlarmItem> Evaluate(
            AlarmRulesConfig cfg, IReadOnlyList<LabRule> labRules, AlarmMode mode, DateTimeOffset now,
            IReadOnlyList<AlarmRule>? eventClassRules = null)
        {
            var items = new List<AlarmItem>();
            var seen = new HashSet<string>();

            // alarm_rules.json rules, then realtime Event Classes (ids "ec:…") — same threshold path
            var rules = eventClassRules == null ? cfg.Rules : cfg.Rules.Concat(eventClassRules);
            foreach (var r in rules)
            {
                if (!r.Enabled || string.IsNullOrWhiteSpace(r.Id) || !seen.Add(r.Id)) continue;
                var st = GetState(r.Id);

                if (IsAnomaly(r))
                {
                    var aobs = ObserveAnomaly(r, cfg.Mode, mode, now);
                    Step(st, aobs, Math.Max(1, r.ForPolls), false, now);
                    Emit(items, st, MetaOf(r, "anomaly", null), cfg.Mode, now);
                    continue;
                }

                // test mode: a fake realtime value (TestRealtimeOverlay) is what GetCurrent returns while it lasts.
                // When it is removed/expired, end the test episode right away (the real source may be stale and
                // "hold" would otherwise keep the fake alarm up); the real value must then re-confirm on its own.
                var testNow = TestRealtimeOverlay.Get(r.Stream, r.Param, now) != null;
                if (!testNow && st.TestDriven && st.Active)
                {
                    st.Active = false;
                    st.ClearedAt = now;
                    st.Consecutive = 0;
                    _reasons[r.Id] = "[TEST] ended";
                }
                else
                {
                    if (testNow && !st.TestDriven) { st.TestDriven = true; st.Consecutive = 0; }   // count fake polls from 0
                    var obs = ObserveThreshold(r, cfg.Mode, st.Active, now);
                    Step(st, obs, Math.Max(1, r.ForPolls), true, now);   // hold: stale detector must not silently clear an active alarm
                    if (testNow) _reasons[r.Id] = "[TEST] " + _reasons.GetValueOrDefault(r.Id);
                }

                var before = items.Count;
                Emit(items, st, MetaOf(r, "threshold", r.Value), cfg.Mode, now);
                if (st.TestDriven)
                {
                    if (items.Count > before) TestSignal.Apply(items[^1]);
                    else if (!testNow) st.TestDriven = false;   // episode (incl. clear grace) is over
                }
            }

            foreach (var lr in labRules)
            {
                var id = "lab:" + lr.Id;
                seen.Add(id);
                var st = GetState(id);
                var obs = ObserveLab(lr, st.Active, id, now);
                // for_polls (N consecutive SAMPLES) is already enforced inside ObserveLab by reading the
                // last N distinct samples, so the per-tick counter must not apply it a second time.
                Step(st, obs, 1, false, now);
                Emit(items, st, new Meta(id, "lab_sample", lr.Severity, lr.Zone,
                    string.IsNullOrWhiteSpace(lr.Title) ? lr.Id : lr.Title, lr.Unit, lr.Decimals,
                    lr.MessageTemplate, lr.FallbackText, 2, 300, lr.Value, lr.Ui), cfg.Mode, now);
                if (TestLabOverlay.Get(lr.ConfigParamId, now) != null)
                {
                    if (items.Count > 0 && items[^1].AlarmId == id) TestSignal.Apply(items[^1]);
                    _reasons[id] = "[TEST] " + _reasons.GetValueOrDefault(id);
                }
            }

            // forget rules that were removed/disabled
            foreach (var k in _state.Keys.Where(k => !seen.Contains(k)).ToList()) _state.Remove(k);

            return items;
        }

        // ---- observations -------------------------------------------------

        private Obs ObserveThreshold(AlarmRule r, AlarmModeConfig mc, bool wasActive, DateTimeOffset now)
        {
            var p = _src.GetCurrent(r.Stream, r.Param);
            if (p == null) { _reasons[r.Id] = "no data"; return default; }
            if (p.Value.SrcTs == null || (now - p.Value.SrcTs.Value).TotalSeconds > mc.StaleSec)
            { _reasons[r.Id] = "source stale"; return default; }

            _reasons[r.Id] = "ok";
            return new Obs(true, AnomalyMath.Breach(r.Op, p.Value.Value, r.Value, r.Hysteresis, wasActive), p.Value.Value);
        }

        private Obs ObserveAnomaly(AlarmRule r, AlarmModeConfig mc, AlarmMode mode, DateTimeOffset now)
        {
            if (mode != AlarmMode.SYNC) { _reasons[r.Id] = "FSNL (anomaly off)"; return default; }

            var rows = _src.GetHistory(r.Stream, r.Param, r.Window + 1);
            var (ok, why) = AnomalyReadiness.Check(rows, r.Window, mc, now);
            if (!ok) { _reasons[r.Id] = why; return default; }

            var baseline = rows.Skip(1).Take(r.Window).Reverse().Select(x => x.Value).ToList();
            var res = AnomalyMath.Evaluate(baseline, rows[0].Value, r.SigmaFloor, r.PctFloor, r.K);
            _reasons[r.Id] = $"z={res.Z:F2}";
            return new Obs(true, Math.Abs(res.Z) >= r.K, res.Latest, res.Z);
        }

        private Obs ObserveLab(LabRule lr, bool wasActive, string id, DateTimeOffset now)
        {
            var need = Math.Max(1, lr.ForPolls);
            var samples = _src.GetLabSamples(lr.ConfigParamId, need);
            if (samples.Count == 0) { _reasons[id] = "no lab samples"; return default; }

            var latest = samples[0];
            if ((now.LocalDateTime - latest.SampleTime).TotalMinutes > lr.MaxAgeMin)
            { _reasons[id] = "latest sample too old"; return default; }

            // for_polls = N consecutive SAMPLES; fewer samples than N can never confirm a new alarm
            bool breach;
            if (wasActive)
                breach = AnomalyMath.Breach(lr.Op, latest.Value, lr.Value, lr.Hysteresis, true);
            else
                breach = samples.Count >= need
                         && samples.Take(need).All(s => AnomalyMath.Breach(lr.Op, s.Value, lr.Value, lr.Hysteresis, false));

            _reasons[id] = SampleReason(latest.SampleTime);
            return new Obs(true, breach, latest.Value);
        }

        // Reasons reach LabVenture (/api/alarm/state) — Gregorian ISO even if the machine is set to พ.ศ.
        internal static string SampleReason(DateTime sampleTime) =>
            "sample " + sampleTime.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);

        // ---- state machine (NORMAL / ALERTING only; ack is device-side) ----

        private RuleState GetState(string id)
        {
            if (!_state.TryGetValue(id, out var st)) _state[id] = st = new RuleState();
            return st;
        }

        private static void Step(RuleState st, Obs obs, int forPolls, bool holdOnNoData, DateTimeOffset now)
        {
            if (!obs.HasData)
            {
                if (holdOnNoData) return;
                st.Consecutive = 0;
                if (st.Active) { st.Active = false; st.ClearedAt = now; }
                return;
            }

            st.Consecutive = obs.Breach ? st.Consecutive + 1 : 0;
            var active = obs.Breach && (st.Active || st.Consecutive >= forPolls);

            if (active && !st.Active) { st.Since = now; st.ClearedAt = null; }
            if (!active && st.Active) st.ClearedAt = now;

            st.Active = active;
            st.LastValue = obs.Value;
            st.LastZ = obs.Z;
        }

        private static void Emit(List<AlarmItem> items, RuleState st, Meta m, AlarmModeConfig mc, DateTimeOffset now)
        {
            var graceActive = !st.Active && st.ClearedAt != null
                              && (now - st.ClearedAt.Value).TotalSeconds <= mc.ClearGraceSec;
            if (!st.Active && !graceActive) return;

            var numbers = new Dictionary<string, (double, int)> { ["value"] = (st.LastValue, m.Decimals) };
            if (m.Limit.HasValue) numbers["limit"] = (m.Limit.Value, m.Decimals);

            var texts = new Dictionary<string, string>
            {
                ["value"] = ClipResolver.FormatNumber(st.LastValue, m.Decimals),
                ["unit"] = m.Unit,
                ["title"] = m.Title,
            };
            if (m.Limit.HasValue) texts["limit"] = ClipResolver.FormatNumber(m.Limit.Value, m.Decimals);

            items.Add(new AlarmItem
            {
                AlarmId = m.Id,
                Kind = m.Kind,
                Active = st.Active,
                Severity = m.Severity,
                Zone = m.Zone,
                Title = m.Title,
                Value = st.LastValue,
                Unit = m.Unit,
                Z = st.LastZ,
                Horn = m.Severity,
                Playlist = ClipResolver.BuildPlaylist(m.Template, numbers),
                FallbackText = ClipResolver.BuildFallback(m.Fallback, texts),
                Repeat = m.Repeat,
                TtlSec = m.TtlSec,
                Since = st.Since?.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd'T'HH:mm:sszzz", CultureInfo.InvariantCulture),
                Ui = m.Ui,
            });
        }

        private static Meta MetaOf(AlarmRule r, string kind, double? limit)
            => new(r.Id, kind, r.Severity, r.Zone, string.IsNullOrWhiteSpace(r.Title) ? r.Id : r.Title, r.Unit, r.Decimals,
                   r.MessageTemplate, r.FallbackText, r.Repeat, r.TtlSec, limit, r.Ui);

        private static bool IsAnomaly(AlarmRule r)
            => string.Equals(r.Type, "anomaly", StringComparison.OrdinalIgnoreCase);

        // test/diagnostic helpers
        public bool IsActive(string id) => _state.TryGetValue(id, out var s) && s.Active;
    }
}
