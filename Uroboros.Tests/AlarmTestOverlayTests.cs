using System;
using System.Collections.Generic;
using System.Linq;
using Uroboros;
using Xunit;

// Test-mode fake lab values (AlarmTestOverlay.cs). TestLabOverlay is static → tests use distinct configparam ids.
public sealed class AlarmTestOverlayTests
{
    private sealed class LabOnlySource : IAlarmDataSource
    {
        public Dictionary<int, List<LabSample>> Lab = new();   // newest first
        public MetricPoint? GetCurrent(string stream, string param) => null;
        public IReadOnlyList<HistoryRow> GetHistory(string stream, string param, int count) => new List<HistoryRow>();
        public IReadOnlyList<LabSample> GetLabSamples(int id, int count)
            => Lab.TryGetValue(id, out var l) ? l.Take(count).ToList() : new List<LabSample>();
    }

    private static LabRule Rule(int cid, int forPolls = 1) => new()
    {
        Id = $"t{cid}", ConfigParamId = cid, Op = ">", Value = 5, ForPolls = forPolls, MaxAgeMin = 240,
        Decimals = 1, Title = "ทดสอบ", Unit = "NTU", MessageTemplate = new() { "s_high", "{value}" },
    };

    [Fact]
    public void Overlay_Drives_Alarm_Marks_Test_And_Clears_When_Removed()
    {
        const int cid = 90001;
        var now = DateTimeOffset.Now;
        var inner = new LabOnlySource();
        inner.Lab[cid] = new() { new(now.LocalDateTime.AddHours(-20), 1.0) };   // real sample: old + normal
        var ev = new AlarmEvaluator(new OverlayAlarmDataSource(inner, () => now));
        var cfg = new AlarmRulesConfig();

        Assert.Empty(ev.Evaluate(cfg, new[] { Rule(cid) }, AlarmMode.SYNC, now));   // no fresh data → nothing

        TestLabOverlay.Set(cid, 9.5, 1, 30, "unit", now);
        var a = Assert.Single(ev.Evaluate(cfg, new[] { Rule(cid) }, AlarmMode.SYNC, now.AddSeconds(30)));
        Assert.True(a.Active);
        Assert.True(a.Test);
        Assert.Equal(9.5, a.Value);
        Assert.StartsWith("[TEST]", ev.Reasons[$"lab:t{cid}"]);
        // every receiver hears/sees that it is a test
        Assert.Equal(TestSignal.NoticeClip, a.Playlist[0]);
        Assert.Equal(TestSignal.EndClip, a.Playlist[^1]);
        Assert.Contains("s_high", a.Playlist);
        Assert.Equal("[ทดสอบ] ทดสอบ", a.Title);
        Assert.StartsWith("นี่เป็นสัญญาณทดสอบ", a.FallbackText);

        TestLabOverlay.Clear(cid);   // back to the old real sample → too old → alarm ends (grace item, not test)
        var b = Assert.Single(ev.Evaluate(cfg, new[] { Rule(cid) }, AlarmMode.SYNC, now.AddSeconds(60)));
        Assert.False(b.Active);
        Assert.Null(b.Test);
        Assert.DoesNotContain(TestSignal.NoticeClip, b.Playlist);   // real items stay untouched
        Assert.False(b.Title.StartsWith(TestSignal.TitlePrefix));
    }

    [Fact]
    public void TestSignal_Apply_Is_Idempotent_And_Handles_Empty()
    {
        var a = new AlarmItem { Title = "x", Playlist = new() { "s_a" }, FallbackText = "เอ" };
        TestSignal.Apply(a);
        TestSignal.Apply(a);
        Assert.Equal(new[] { "s_test_notice", "s_a", "s_test_end" }, a.Playlist);
        Assert.Equal("[ทดสอบ] x", a.Title);
        Assert.Equal("นี่เป็นสัญญาณทดสอบ — เอ — สิ้นสุดสัญญาณทดสอบ ไม่ใช่เหตุจริง", a.FallbackText);
        Assert.True(a.Test);

        var e = new AlarmItem();
        TestSignal.Apply(e);
        Assert.Equal(new[] { "s_test_notice", "s_test_end" }, e.Playlist);
        Assert.Equal("นี่เป็นสัญญาณทดสอบ สิ้นสุดสัญญาณทดสอบ ไม่ใช่เหตุจริง", e.FallbackText);
    }

    [Fact]
    public void Overlay_Expires_On_Its_Own()
    {
        const int cid = 90002;
        var now = DateTimeOffset.Now;
        var clock = now;
        var src = new OverlayAlarmDataSource(new LabOnlySource(), () => clock);
        TestLabOverlay.Set(cid, 7, 1, ttlMin: 5, note: null, now);

        Assert.Single(src.GetLabSamples(cid, 1));
        clock = now.AddMinutes(6);
        Assert.Empty(src.GetLabSamples(cid, 1));
        Assert.DoesNotContain(TestLabOverlay.Snapshot(clock), e => e.ConfigParamId == cid);
    }

    [Fact]
    public void Count_Satisfies_For_Polls_And_Real_Samples_Follow()
    {
        const int cid = 90003;
        var now = DateTimeOffset.Now;
        var inner = new LabOnlySource();
        inner.Lab[cid] = new() { new(now.LocalDateTime.AddMinutes(-30), 1.0) };
        var src = new OverlayAlarmDataSource(inner, () => now);
        var ev = new AlarmEvaluator(src);
        var cfg = new AlarmRulesConfig();

        TestLabOverlay.Set(cid, 8, count: 1, ttlMin: 30, note: null, now);
        Assert.Empty(ev.Evaluate(cfg, new[] { Rule(cid, forPolls: 2) }, AlarmMode.SYNC, now));   // 1 fake + 1 real normal

        TestLabOverlay.Set(cid, 8, count: 2, ttlMin: 30, note: null, now);
        Assert.True(Assert.Single(ev.Evaluate(cfg, new[] { Rule(cid, forPolls: 2) }, AlarmMode.SYNC, now)).Active);

        var s = src.GetLabSamples(cid, 3);
        Assert.Equal(new[] { 8.0, 8.0, 1.0 }, s.Select(x => x.Value).ToArray());
        Assert.True(s[0].SampleTime > s[1].SampleTime);   // distinct, newest first
        TestLabOverlay.Clear(cid);
    }

    // ---- realtime (Event Class source_metric "STREAM.param") ----

    private sealed class RtSource : IAlarmDataSource
    {
        public Dictionary<string, MetricPoint> Cur = new();
        public MetricPoint? GetCurrent(string stream, string param) => Cur.TryGetValue($"{stream}.{param}", out var p) ? p : null;
        public IReadOnlyList<HistoryRow> GetHistory(string stream, string param, int count) => new List<HistoryRow>();
        public IReadOnlyList<LabSample> GetLabSamples(int id, int count) => new List<LabSample>();
    }

    private static AlarmRule RtRule(string stream) => EventClass.ParseList($$"""
        [{"event_class_id":"{{stream.ToLower()}}_cl_s3_high","title":"คลอรีน","severity":"critical","source_metric":"{{stream}}.cl_S3",
          "rule":{"op":">","value":1.0,"unit":"ppm","for_polls":2,"decimals":1},"message_template":["s_high","{value}"],
          "ui":{"type":"map","highlight":"s3","limit":1},"zone":"{{stream}}","enabled":true}]
        """)[0].ToRealtimeRule()!;

    [Fact]
    public void EventClass_Realtime_Source_Becomes_Threshold_Rule()
    {
        var r = RtRule("CHEM1");
        Assert.Equal("ec:chem1_cl_s3_high", r.Id);
        Assert.Equal(("CHEM1", "cl_S3"), (r.Stream, r.Param));
        Assert.Equal(2, r.ForPolls);
        Assert.Equal(1, r.Decimals);
        Assert.Equal("CHEM1", r.Zone);
        Assert.Equal("s3", r.Ui!.Value.GetProperty("highlight").GetString());

        var lab = EventClass.ParseList("""[{"event_class_id":"x","source_metric":{"kind":"lab_sample","configparam_id":5},"rule":{"op":">","value":1}}]""")[0];
        Assert.Null(lab.ToRealtimeRule());
        Assert.NotNull(lab.ToLabRule());
        var rt = EventClass.ParseList("""[{"event_class_id":"y","source_metric":"CHEM2.cl_D1","rule":{"op":">","value":1}}]""")[0];
        Assert.Null(rt.ToLabRule());
        Assert.NotNull(rt.ToRealtimeRule());
    }

    [Fact]
    public void Realtime_Overlay_Raises_After_For_Polls_Marks_Test_And_Clears_Even_When_Source_Stale()
    {
        const string S = "TSTA";
        var now = DateTimeOffset.Now;
        var clock = now;
        var inner = new RtSource();
        inner.Cur[$"{S}.cl_S3"] = new MetricPoint(0.0, now.AddDays(-3));   // real value: stale (like the local copy)
        var ev = new AlarmEvaluator(new OverlayAlarmDataSource(inner, () => clock));
        var cfg = new AlarmRulesConfig();
        var rules = new[] { RtRule(S) };
        IReadOnlyList<AlarmItem> Eval(int sec) { clock = now.AddSeconds(sec); return ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, clock, rules); }

        Assert.Empty(Eval(0));

        TestRealtimeOverlay.Set(S, "cl_S3", 1.5, 15, "unit", now);
        Assert.Empty(Eval(10));                    // poll 1 of 2
        var a = Assert.Single(Eval(20));           // poll 2 → raise
        Assert.True(a.Active);
        Assert.True(a.Test);
        Assert.Equal(1.5, a.Value);
        Assert.Equal(S, a.Zone);
        Assert.Equal("s3", a.Ui!.Value.GetProperty("highlight").GetString());
        Assert.Equal(TestSignal.NoticeClip, a.Playlist[0]);
        Assert.StartsWith("[TEST]", ev.Reasons[rules[0].Id]);
        Assert.Equal(0.0, inner.GetCurrent(S, "cl_S3")!.Value.Value);   // real source untouched

        TestRealtimeOverlay.Clear(S, "cl_S3");
        var b = Assert.Single(Eval(30));           // ends at once despite stale real data (hold must not keep it)
        Assert.False(b.Active);
        Assert.True(b.Test);                       // clear item of a test episode is still a test
        Assert.Empty(Eval(30 + cfg.Mode.ClearGraceSec + 5));
        Assert.Empty(Eval(30 + cfg.Mode.ClearGraceSec + 15));
    }

    [Fact]
    public void Realtime_Overlay_Expires_And_Clear_By_Stream()
    {
        var now = DateTimeOffset.Now;
        TestRealtimeOverlay.Set("TSTB", "cl_S1", 2, ttlMin: 5, note: null, now);
        TestRealtimeOverlay.Set("TSTB", "cl_D1", 2, ttlMin: 5, note: null, now);
        TestRealtimeOverlay.Set("TSTC", "cl_S1", 2, ttlMin: 5, note: null, now);
        var src = new OverlayAlarmDataSource(new RtSource(), () => now);
        Assert.Equal(2.0, src.GetCurrent("tstb", "cl_s1")!.Value.Value);   // case-insensitive
        Assert.Equal(2, TestRealtimeOverlay.Clear("TSTB", null));
        Assert.Null(src.GetCurrent("TSTB", "cl_D1"));
        Assert.NotNull(TestRealtimeOverlay.Get("TSTC", "cl_S1", now));
        Assert.Null(TestRealtimeOverlay.Get("TSTC", "cl_S1", now.AddMinutes(6)));
    }
}
