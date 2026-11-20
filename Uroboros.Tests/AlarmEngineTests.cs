using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Uroboros;
using Xunit;

public sealed class AlarmEngineTests
{
    // ------------------------------------------------------------- helpers

    private static readonly DateTimeOffset T0 = new(2026, 10, 7, 9, 0, 0, TimeSpan.FromHours(7));

    private sealed class FakeSource : IAlarmDataSource
    {
        public Dictionary<string, MetricPoint> Current = new();
        public Dictionary<string, List<HistoryRow>> History = new();   // newest first
        public Dictionary<int, List<LabSample>> Lab = new();           // newest first

        public MetricPoint? GetCurrent(string stream, string param)
            => Current.TryGetValue($"{stream}.{param}", out var p) ? p : null;

        public IReadOnlyList<HistoryRow> GetHistory(string stream, string param, int count)
            => History.TryGetValue($"{stream}.{param}", out var h) ? h.Take(count).ToList() : new List<HistoryRow>();

        public IReadOnlyList<LabSample> GetLabSamples(int id, int count)
            => Lab.TryGetValue(id, out var l) ? l.Take(count).ToList() : new List<LabSample>();
    }

    /// <summary>History newest-first: value[0] is the newest. Each sample 30s apart, source always refreshed.</summary>
    private static List<HistoryRow> Hist(DateTimeOffset now, IReadOnlyList<double> newestFirst)
    {
        var rows = new List<HistoryRow>();
        for (var i = 0; i < newestFirst.Count; i++)
        {
            var ts = now.AddSeconds(-30 * i);
            rows.Add(new HistoryRow(ts, newestFirst[i], ts.AddSeconds(-2)));
        }
        return rows;
    }

    private static AlarmRule FlowRule(double k = 2.0, double floor = 1.0) => new()
    {
        Id = "flow", Type = "anomaly", Stream = "RWP1", Param = "p1", Zone = "RWS", Title = "ปั๊ม P1",
        Unit = "m3/h", K = k, Window = 30, ForPolls = 1, SigmaFloor = floor,
        MessageTemplate = new() { "s_flow", "{value}", "s_m3h" },
    };

    // --------------------------------------------------------- anomaly math

    // baseline of 30 samples alternating mean±s -> population σ = s exactly
    private static List<double> Wiggle(double mean, double s, int n = 30)
        => Enumerable.Range(0, n).Select(i => i % 2 == 0 ? mean - s : mean + s).ToList();

    [Fact]
    public void Latest_Is_Excluded_From_Baseline_So_Z_Is_Not_Capped()
    {
        // old formula (latest inside the window) capped |z| at (n-1)/√n ≈ 5.29 for n=30
        var r = AnomalyMath.Evaluate(Wiggle(100, 1), 80, sigmaFloor: 0);
        Assert.Equal(100, r.Mean, 9);
        Assert.Equal(1, r.Sigma, 9);
        Assert.Equal(-20, r.Z, 9);
        Assert.Equal(80, r.Latest);
    }

    [Fact]
    public void Linear_Ramp_Stays_Under_K2()
    {
        var w = Enumerable.Range(0, 30).Select(i => 100.0 + i * 3).ToList();
        var r = AnomalyMath.Evaluate(w, 100.0 + 30 * 3, 0.0001);
        Assert.InRange(r.Z, 1.75, 1.83); // (n+1)/2 / sqrt((n²-1)/12) = 1.791
        Assert.True(Math.Abs(r.Z) < 2.0);
    }

    [Fact]
    public void Flat_Signal_With_Floor_Is_Not_Anomalous()
    {
        var w = Enumerable.Repeat(0.0, 30).ToList();
        Assert.Equal(0, AnomalyMath.Evaluate(w, 0, 50).Z);

        // tiny wiggle on a flat zero signal must not blow z up thanks to the floor
        Assert.True(Math.Abs(AnomalyMath.Evaluate(w, 1.0, 50).Z) < 0.1);
    }

    [Fact]
    public void PctFloor_Widens_The_Band_On_A_Quiet_Signal()
    {
        // quiet flow: mean 15000, σ 35. k=3, pct_floor 3% -> band ±450 (not ±105 from 3σ)
        var quiet = Wiggle(15000, 35);
        var small = AnomalyMath.Evaluate(quiet, 15300, sigmaFloor: 50, pctFloor: 3, k: 3);
        Assert.Equal(150, small.EffSigma, 9);            // 3% × 15000 / 3
        Assert.Equal(2, small.Z, 9);                     // +300 is only 2 of the 3 "effective σ" -> no alarm
        Assert.True(Math.Abs(small.Z) < 3);

        var big = AnomalyMath.Evaluate(quiet, 14400, 50, 3, 3);
        Assert.True(big.Z <= -3);                        // -600 > 450 -> alarm

        // without pct_floor the same +300 would be 6σ
        Assert.True(AnomalyMath.Evaluate(quiet, 15300, 50).Z >= 3);
    }

    [Fact]
    public void PctFloor_Does_Not_Narrow_A_Busy_Signal()
    {
        // busy flow: σ 300 > 3%·15000/3 = 150 -> real σ wins
        var r = AnomalyMath.Evaluate(Wiggle(15000, 300), 15900, 50, 3, 3);
        Assert.Equal(300, r.EffSigma, 9);
        Assert.Equal(3, r.Z, 9);
    }

    [Fact]
    public void Step_Alarm_Lasts_About_Seven_Samples_Then_Baseline_Absorbs_It()
    {
        // 31 samples at 100, then the value drops to 87.5 and stays there
        var hist = new List<double>(Enumerable.Repeat(100.0, 31));
        var alarmed = 0;
        for (var i = 0; i < 20; i++)
        {
            hist.RemoveAt(0);
            hist.Add(87.5);
            var z = AnomalyMath.Evaluate(hist.Take(30).ToList(), hist[30], 0.0001).Z;
            if (Math.Abs(z) >= 2.0) alarmed++; else break;
        }
        Assert.InRange(alarmed, 6, 8);                  // p=(j-1)/30 ≤ 0.2 -> 7 samples ≈ 7 min @60s (k=2)
        Assert.True(alarmed <= 15);
    }

    [Theory]
    [InlineData(">", 11, 10, 0, false, true)]
    [InlineData(">", 10, 10, 0, false, false)]
    [InlineData(">", 9.5, 10, 1, true, true)]    // inside hysteresis band stays active
    [InlineData(">", 9.5, 10, 1, false, false)]  // ...but does not trigger
    [InlineData("<", 4, 5, 0, false, true)]
    [InlineData("<", 5.5, 5, 1, true, true)]
    [InlineData("<", 6.5, 5, 1, true, false)]
    [InlineData("==", 3, 3, 0, false, true)]
    [InlineData("!=", 3, 3, 0, false, false)]
    public void Breach_Respects_Op_And_Hysteresis(string op, double v, double thr, double hyst, bool was, bool expected)
        => Assert.Equal(expected, AnomalyMath.Breach(op, v, thr, hyst, was));

    // ------------------------------------------------------------- resolver

    [Theory]
    [InlineData(1.4, 2, "n_1,dot,n_4,n_0")]
    [InlineData(15840, 0, "n_1,p_muen,n_5,p_phan,n_8,p_roi,n_4,p_sip")]
    [InlineData(8650, 0, "n_8,p_phan,n_6,p_roi,n_5,p_sip")]
    [InlineData(10, 0, "p_sip")]
    [InlineData(11, 0, "p_sip,n_et")]
    [InlineData(21, 0, "n_yi,p_sip,n_et")]
    [InlineData(1, 0, "n_1")]
    [InlineData(101, 0, "n_1,p_roi,n_et")]
    [InlineData(120.5, 1, "n_1,p_roi,n_yi,p_sip,dot,n_5")]
    [InlineData(2500001, 0, "n_2,p_lan,n_5,p_saen,n_et")]
    [InlineData(10000000, 0, "p_sip,p_lan")]
    [InlineData(0.5, 2, "n_0,dot,n_5,n_0")]
    [InlineData(-2.5, 1, "neg,n_2,dot,n_5")]
    [InlineData(-0.001, 2, "n_0")]               // no "neg" for a value that rounds to zero
    [InlineData(22, 2, "n_yi,p_sip,n_2")]         // ".00" is not spoken
    [InlineData(22.004, 2, "n_yi,p_sip,n_2")]     // rounds to ".00"
    [InlineData(22.8, 2, "n_yi,p_sip,n_2,dot,n_8,n_0")]   // any non-zero fraction keeps full precision
    [InlineData(7.05, 2, "n_7,dot,n_0,n_5")]
    [InlineData(-3, 1, "neg,n_3")]
    [InlineData(0, 0, "n_0")]
    public void Number_Decomposes_To_Clip_Ids(double v, int dec, string expected)
        => Assert.Equal(expected, string.Join(",", ClipResolver.NumberToClips(v, dec)));

    [Fact]
    public void Playlist_Expands_Placeholders_And_Drops_Unknown()
    {
        var nums = new Dictionary<string, (double, int)> { ["value"] = (1.4, 2) };
        var pl = ClipResolver.BuildPlaylist(new[] { "s_a", "{value}", "{nope}", "s_unit" }, nums);
        Assert.Equal("s_a,n_1,dot,n_4,n_0,s_unit", string.Join(",", pl));
    }

    [Fact]
    public void Fallback_Text_Fills_Placeholders()
    {
        var t = ClipResolver.BuildFallback("{title} ค่าล่าสุด {value} {unit}",
            new Dictionary<string, string> { ["title"] = "ปั๊ม", ["value"] = "8650", ["unit"] = "m3/h" });
        Assert.Equal("ปั๊ม ค่าล่าสุด 8650 m3/h", t);
    }

    // ------------------------------------------------------------ readiness

    private static readonly AlarmModeConfig Mc = new();

    [Fact]
    public void Readiness_Ok_For_Fresh_Contiguous_Window()
    {
        var rows = Hist(T0, Enumerable.Repeat(100.0, 31).ToList());
        Assert.True(AnomalyReadiness.Check(rows, 30, Mc, T0).Ready);
    }

    [Fact]
    public void Readiness_Fails_When_Not_Enough_History()
    {
        var rows = Hist(T0, Enumerable.Repeat(100.0, 20).ToList());
        Assert.False(AnomalyReadiness.Check(rows, 30, Mc, T0).Ready);
    }

    [Fact]
    public void Readiness_Fails_When_Source_Is_Stale()
    {
        // history sampler keeps writing, but the source timestamp froze 10 minutes ago
        var frozen = T0.AddMinutes(-10);
        var rows = Enumerable.Range(0, 31)
            .Select(i => new HistoryRow(T0.AddSeconds(-30 * i), 100, frozen)).ToList();
        var (ready, why) = AnomalyReadiness.Check(rows, 30, Mc, T0);
        Assert.False(ready);
        Assert.Contains("stale", why);
    }

    [Fact]
    public void Readiness_Fails_When_Window_Has_A_Gap()
    {
        var rows = Hist(T0, Enumerable.Repeat(100.0, 31).ToList());
        // engine was down for an hour in the middle of the window
        for (var i = 15; i < rows.Count; i++)
            rows[i] = rows[i] with { Ts = rows[i].Ts.AddHours(-1), SrcTs = rows[i].SrcTs!.Value.AddHours(-1) };
        Assert.False(AnomalyReadiness.Check(rows, 30, Mc, T0).Ready);
    }

    [Fact]
    public void Mode_Policy_Needs_Warmup_And_A_Ready_Param()
    {
        Assert.Equal(AlarmMode.FSNL, AlarmModePolicy.Decide(TimeSpan.FromMinutes(5), 15, 7, 7));
        Assert.Equal(AlarmMode.SYNC, AlarmModePolicy.Decide(TimeSpan.FromMinutes(16), 15, 3, 7));
        Assert.Equal(AlarmMode.FSNL, AlarmModePolicy.Decide(TimeSpan.FromMinutes(60), 15, 0, 7));   // all stale -> back to FSNL
        Assert.Equal(AlarmMode.SYNC, AlarmModePolicy.Decide(TimeSpan.FromMinutes(16), 15, 0, 0));   // no anomaly rules
    }

    // ------------------------------------------------------------ evaluator

    [Fact]
    public void Threshold_Needs_ForPolls_Then_Clears_And_Sends_Inactive_Grace()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig
        {
            Rules = { new AlarmRule { Id = "air", Type = "threshold", Stream = "DPS", Param = "AirP1", Op = "<", Value = 5, ForPolls = 2, Unit = "bar", Decimals = 2, Severity = "critical" } }
        };

        void Put(double v, DateTimeOffset now) => src.Current["DPS.AirP1"] = new MetricPoint(v, now.AddSeconds(-3));

        Put(4.25, T0);
        Assert.Empty(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.FSNL, T0));          // 1st breach: not yet

        Put(4.25, T0.AddSeconds(30));
        var items = ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.FSNL, T0.AddSeconds(30));
        var a = Assert.Single(items);                                                        // active in FSNL too
        Assert.True(a.Active);
        Assert.Equal("critical", a.Horn);
        Assert.Contains("4.25", a.FallbackText);

        Put(6.0, T0.AddSeconds(60));
        items = ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.FSNL, T0.AddSeconds(60));
        Assert.False(Assert.Single(items).Active);                                           // cleared, grace entry

        Put(6.0, T0.AddSeconds(260));
        items = ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.FSNL, T0.AddSeconds(260));
        Assert.Empty(items);                                                                 // grace elapsed
    }

    [Fact]
    public void Stale_Threshold_Source_Does_Not_Silently_Clear_An_Active_Alarm()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig
        {
            Rules = { new AlarmRule { Id = "cl", Type = "threshold", Stream = "CHEM1", Param = "cl_S1", Op = ">", Value = 1, ForPolls = 1 } }
        };

        src.Current["CHEM1.cl_S1"] = new MetricPoint(2.0, T0.AddSeconds(-2));
        Assert.True(Assert.Single(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0)).Active);

        // RTU dies: value stays at 2.0 but the source timestamp stops moving
        var later = T0.AddMinutes(20);
        var items = ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, later);
        Assert.True(Assert.Single(items).Active);
    }

    [Fact]
    public void Anomaly_Is_Off_In_FSNL_And_Fires_In_SYNC_On_A_Step()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig { Rules = { FlowRule() } };

        // newest-first: latest dropped to 87.5, 30 samples before were 100
        var values = new List<double> { 87.5 };
        values.AddRange(Enumerable.Repeat(100.0, 30));
        src.History["RWP1.p1"] = Hist(T0, values);

        Assert.Empty(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.FSNL, T0));

        var items = ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0);
        var a = Assert.Single(items);
        Assert.True(a.Active);
        Assert.Equal("anomaly", a.Kind);
        Assert.True(a.Z < -2);
        Assert.Equal("s_flow,n_8,p_sip,n_8,s_m3h", string.Join(",", a.Playlist));   // 87.5 @ 0 decimals -> "88"
    }

    [Fact]
    public void Anomaly_Does_Not_Fire_On_Ramp_Or_When_Window_Not_Ready()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig { Rules = { FlowRule() } };

        var ramp = Enumerable.Range(0, 31).Select(i => 400.0 - i * 3).ToList(); // newest first = highest
        src.History["RWP1.p1"] = Hist(T0, ramp);
        Assert.Empty(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0));

        src.History["RWP1.p1"] = Hist(T0, new List<double> { 1, 2, 3 });   // not enough history
        Assert.Empty(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0));
        Assert.Contains("history", ev.Reasons["flow"]);
    }

    [Fact]
    public void Lab_Rule_Needs_N_Consecutive_Samples_And_Ignores_Old_Data()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig();
        var lab = new LabRule { Id = "turb", ConfigParamId = 7, Op = ">", Value = 5, ForPolls = 2, MaxAgeMin = 240, Decimals = 1, Title = "ความขุ่น", Unit = "NTU" };
        var now = DateTimeOffset.Now;
        var local = now.LocalDateTime;

        src.Lab[7] = new List<LabSample> { new(local.AddMinutes(-10), 6.1), new(local.AddMinutes(-130), 4.0) };
        Assert.Empty(ev.Evaluate(cfg, new[] { lab }, AlarmMode.SYNC, now));        // only 1 of 2 samples breach

        src.Lab[7] = new List<LabSample> { new(local.AddMinutes(-10), 6.1), new(local.AddMinutes(-130), 5.5) };
        var a = Assert.Single(ev.Evaluate(cfg, new[] { lab }, AlarmMode.SYNC, now));
        Assert.True(a.Active);
        Assert.Equal("lab:turb", a.AlarmId);
        Assert.Equal("lab_sample", a.Kind);

        // the same row polled again 30s later is NOT a new sample: result is unchanged, no double count
        Assert.True(Assert.Single(ev.Evaluate(cfg, new[] { lab }, AlarmMode.SYNC, now.AddSeconds(30))).Active);

        // sample gets older than max_age -> alarm ends
        var items = ev.Evaluate(cfg, new[] { lab }, AlarmMode.SYNC, now.AddHours(6));
        Assert.False(Assert.Single(items).Active);
    }

    [Fact]
    public void Removed_Rule_State_Is_Forgotten()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig
        {
            Rules = { new AlarmRule { Id = "x", Type = "threshold", Stream = "S", Param = "p", Op = ">", Value = 1 } }
        };
        src.Current["S.p"] = new MetricPoint(5, T0.AddSeconds(-1));
        Assert.True(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0).Single().Active);

        cfg.Rules.Clear();
        Assert.Empty(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0));
        Assert.False(ev.IsActive("x"));
    }

    // ---------------------------------------------------------- event class

    [Fact]
    public void EventClass_Parses_Bare_Array_Wrapped_List_And_Source_Variants()
    {
        const string bare = @"[
          { ""event_class_id"": ""a"", ""severity"": ""critical"", ""source_metric"": ""lab:101"",
            ""rule"": { ""op"": "">"", ""value"": 5, ""unit"": ""NTU"", ""hysteresis"": 0.5, ""for_polls"": 2, ""decimals"": 1 },
            ""message_template"": [""s_x"",""{value}""], ""zone"": ""RWS"", ""enabled"": true },
          { ""event_class_id"": ""b"", ""source_metric"": { ""kind"": ""lab_sample"", ""configparam_id"": 202 },
            ""rule"": { ""op"": ""<"", ""value"": 1 } },
          { ""event_class_id"": ""c"", ""source_metric"": ""RWS.turbidity.P1"", ""rule"": { ""op"": "">"", ""value"": 1 } },
          { ""event_class_id"": ""d"", ""enabled"": false, ""configparam_id"": 303, ""rule"": { ""op"": "">"", ""value"": 1 } }
        ]";

        var list = EventClass.ParseList(bare);
        Assert.Equal(4, list.Count);

        var rules = list.Select(e => e.ToLabRule()).Where(r => r != null).ToList();
        Assert.Equal(new[] { 101, 202 }, rules.Select(r => r!.ConfigParamId).ToArray());   // c = not lab, d = disabled
        Assert.Equal(2, rules[0]!.ForPolls);
        Assert.Equal("critical", rules[0]!.Severity);
        Assert.Equal(1, rules[0]!.Decimals);
        Assert.Equal(2, rules[1]!.Decimals);                                               // default when not given

        var wrapped = EventClass.ParseList("{ \"items\": " + bare + " }");
        Assert.Equal(4, wrapped.Count);
    }

    [Fact]
    public void EventClass_Skips_Malformed_Entries()
    {
        var list = EventClass.ParseList(@"[ { ""event_class_id"": ""ok"" }, { ""event_class_id"": { } }, 5 ]");
        Assert.Single(list);
    }

    // -------------------------------------------------------------- payload

    [Fact]
    public void Payload_Is_Level_Based_And_Keeps_Thai_Readable()
    {
        var item = new AlarmItem { AlarmId = "x", Kind = "anomaly", Active = true, Title = "ปั๊ม", FallbackText = "ปั๊มผิดปกติ" };
        var json = AlarmPublisher.BuildPayload(AlarmMode.SYNC, new[] { item }, T0);

        using var doc = System.Text.Json.JsonDocument.Parse(json);
        Assert.Equal("SYNC", doc.RootElement.GetProperty("alarm_mode").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("alarms").GetArrayLength());
        Assert.Contains("ปั๊มผิดปกติ", json);                 // not \u-escaped
        Assert.Equal("2026-10-07T09:00:00+07:00", doc.RootElement.GetProperty("emitted_at").GetString());

        var empty = AlarmPublisher.BuildPayload(AlarmMode.FSNL, Array.Empty<AlarmItem>(), T0);
        using var d2 = System.Text.Json.JsonDocument.Parse(empty);
        Assert.Equal(0, d2.RootElement.GetProperty("alarms").GetArrayLength());   // still sent: devices see "all clear"
    }

    // ------------------------------------------------- shipped config sanity

    [Fact]
    public void Shipped_alarm_rules_json_Parses_And_Is_Consistent()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        string? path = null;
        while (dir != null && path == null)
        {
            var cand = Path.Combine(dir.FullName, "Uroboros", "alarm_rules.json");
            if (File.Exists(cand)) path = cand;
            dir = dir.Parent;
        }
        Assert.NotNull(path);

        var cfg = AlarmRulesConfig.Load(path!);
        Assert.NotEmpty(cfg.Rules);
        Assert.Equal(cfg.Rules.Count, cfg.Rules.Select(r => r.Id).Distinct().Count());       // ids unique
        Assert.All(cfg.Rules, r => Assert.Contains(r.Type, new[] { "threshold", "anomaly" }));
        Assert.All(cfg.Rules.Where(r => r.Type == "anomaly"), r =>
        {
            Assert.True(r.Window >= 10);
            Assert.True(r.K > 1.8, "k must stay above ~1.79 or a linear ramp (startup) will alarm");
        });
        Assert.Equal(60, cfg.Mode.IntervalSec);                                               // matches metric.history.sample
    }
}
