using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Uroboros;
using Xunit;

/// <summary>Monitoring data for the BellBeast z-score page: /api/alarm/monitor and /api/metrics/history.</summary>
public sealed class AlarmMonitorTests
{
    private static readonly DateTimeOffset T0 = new(2026, 10, 7, 9, 0, 0, TimeSpan.FromHours(7));

    private sealed class FakeSource : IAlarmDataSource
    {
        public Dictionary<string, MetricPoint> Current = new();
        public Dictionary<string, List<HistoryRow>> History = new();

        public MetricPoint? GetCurrent(string s, string p) => Current.TryGetValue($"{s}.{p}", out var v) ? v : null;
        public IReadOnlyList<HistoryRow> GetHistory(string s, string p, int n)
            => History.TryGetValue($"{s}.{p}", out var h) ? h.Take(n).ToList() : new List<HistoryRow>();
        public IReadOnlyList<LabSample> GetLabSamples(int id, int n) => new List<LabSample>();
    }

    private static List<HistoryRow> Hist(DateTimeOffset now, IReadOnlyList<double> newestFirst)
        => newestFirst.Select((v, i) =>
        {
            var ts = now.AddSeconds(-30 * i);
            return new HistoryRow(ts, v, ts.AddSeconds(-2));
        }).ToList();

    private static AlarmRulesConfig Cfg(double k = 2.0) => new()
    {
        Rules =
        {
            new AlarmRule { Id = "flow", Type = "anomaly", Stream = "RWP1", Param = "p1", K = k, Window = 30, SigmaFloor = 1, Title = "ปั๊ม", Unit = "m3/h" },
            new AlarmRule { Id = "air", Type = "threshold", Stream = "DPS", Param = "AirP1", Op = "<", Value = 5, Hysteresis = 0.5 },
            new AlarmRule { Id = "off", Type = "threshold", Stream = "DPS", Param = "AirP2", Enabled = false },
        }
    };

    [Fact]
    public void Monitor_Lists_Only_Enabled_Rules_With_Band_And_Z()
    {
        var src = new FakeSource();
        src.History["RWP1.p1"] = Hist(T0, Enumerable.Repeat(100.0, 31).ToList());
        src.Current["DPS.AirP1"] = new MetricPoint(6.0, T0.AddSeconds(-2));
        var ev = new AlarmEvaluator(src);

        var rows = ev.Monitor(Cfg(), AlarmMode.SYNC, T0);

        Assert.Equal(new[] { "flow", "air" }, rows.Select(r => r.Id).ToArray());   // disabled rule hidden

        var f = rows[0];
        Assert.Equal("anomaly", f.Kind);
        Assert.Equal("normal", f.Status);
        Assert.True(f.Ready);
        Assert.Equal(100, f.Value);
        Assert.Equal(100, f.Mean);
        Assert.Equal(0, f.Z);
        Assert.Equal(102, f.Upper);              // σ=0 -> floor 1 -> mean + k*1 = 100 + 2
        Assert.Equal(98, f.Lower);
        Assert.Equal(2.0, f.K);

        var a = rows[1];
        Assert.Equal("threshold", a.Kind);
        Assert.Equal("normal", a.Status);
        Assert.Equal(5, a.Limit);
        Assert.Equal("<", a.Op);
    }

    [Fact]
    public void Monitor_Status_Follows_Mode_Readiness_And_Alarm_State()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = Cfg();
        src.Current["DPS.AirP1"] = new MetricPoint(6.0, T0.AddSeconds(-2));

        // step: latest dropped
        var step = new List<double> { 87.5 };
        step.AddRange(Enumerable.Repeat(100.0, 30));
        src.History["RWP1.p1"] = Hist(T0, step);

        // FSNL: z is still computed (useful for the chart) but anomaly is not evaluated
        var fsnl = ev.Monitor(cfg, AlarmMode.FSNL, T0)[0];
        Assert.Equal("fsnl", fsnl.Status);
        Assert.True(fsnl.Z < -5);

        // SYNC before eval() has run: not alerting yet, but z already past k -> still "normal"/"near" is wrong; it is ready
        Assert.True(ev.Monitor(cfg, AlarmMode.SYNC, T0)[0].Ready);

        // after eval the rule is alerting and the monitor reflects it
        ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, T0);
        var alerting = ev.Monitor(cfg, AlarmMode.SYNC, T0)[0];
        Assert.Equal("alerting", alerting.Status);
        Assert.True(alerting.Active);

        // not ready: too little history
        var src2 = new FakeSource();
        src2.History["RWP1.p1"] = Hist(T0, new List<double> { 100, 100, 100, 100 });
        var nr = new AlarmEvaluator(src2).Monitor(cfg, AlarmMode.SYNC, T0)[0];
        Assert.Equal("not_ready", nr.Status);
        Assert.Contains("history", nr.Reason);
    }

    [Fact]
    public void Monitor_Marks_A_Ramp_As_Near_Not_Alerting()
    {
        var src = new FakeSource();
        src.History["RWP1.p1"] = Hist(T0, Enumerable.Range(0, 31).Select(i => 400.0 - i * 3).ToList()); // newest highest
        var ev = new AlarmEvaluator(src);
        var cfg = Cfg();

        var row = ev.Monitor(cfg, AlarmMode.SYNC, T0)[0];
        Assert.InRange(row.Z!.Value, 1.75, 1.83);   // baseline excludes latest -> 1.791
        Assert.Equal("near", row.Status);            // |z| >= 0.75k, below k
        Assert.False(row.Active);
    }

    [Fact]
    public void Monitor_Threshold_Reports_Stale_And_NoData()
    {
        var src = new FakeSource();
        var ev = new AlarmEvaluator(src);
        var cfg = Cfg();

        Assert.Equal("no_data", ev.Monitor(cfg, AlarmMode.SYNC, T0)[1].Status);

        src.Current["DPS.AirP1"] = new MetricPoint(6.0, T0.AddMinutes(-30));
        var stale = ev.Monitor(cfg, AlarmMode.SYNC, T0)[1];
        Assert.Equal("stale", stale.Status);
        Assert.Equal("source stale", stale.Reason);
    }

    // ----------------------------------------------------------- series

    [Fact]
    public void HistorySeries_Is_Oldest_First_With_Rolling_Z_Matching_The_Evaluator()
    {
        // newest-first values, window 3
        var newest = new List<double> { 10, 4, 2, 2, 2, 2 };
        var rows = Hist(T0, newest);

        var pts = HistorySeries.Build(rows, n: 4, window: 3, sigmaFloor: 0.001, k: 2.0);

        Assert.Equal(4, pts.Count);
        Assert.Equal(new double[] { 2, 2, 4, 10 }, pts.Select(p => p.Value).ToArray());   // oldest -> newest, newest n only
        Assert.True(string.CompareOrdinal(pts[0].Ts, pts[3].Ts) < 0);

        var last = pts[^1];
        var expected = AnomalyMath.Evaluate(new[] { 2.0, 2.0, 4.0 }, 10.0, 0.001, 0, 2.0);   // baseline = 3 samples before
        Assert.Equal(expected.Z, last.Z!.Value, 9);
        Assert.Equal(expected.Mean, last.Mean!.Value, 9);
        Assert.Equal(expected.Mean + 2.0 * expected.EffSigma, last.Upper!.Value, 9);
        Assert.Equal(expected.Mean - 2.0 * expected.EffSigma, last.Lower!.Value, 9);
        Assert.Null(pts[0].Z);                                                               // asc[2] has only 2 earlier samples
    }

    [Fact]
    public void HistorySeries_Without_K_Has_No_Z_And_Returns_What_Exists()
    {
        var rows = Hist(T0, new List<double> { 3, 2, 1 });
        var pts = HistorySeries.Build(rows, n: 100, window: 30, sigmaFloor: 0, k: null);

        Assert.Equal(3, pts.Count);
        Assert.All(pts, p => Assert.Null(p.Z));
    }

    [Fact]
    public void HistorySeries_Warms_Window_So_Every_Returned_Point_Has_Z()
    {
        // caller asks n=5 and fetches n + window rows -> all 5 returned points carry z
        const int window = 4, n = 5;
        var rows = Hist(T0, Enumerable.Range(0, n + window).Select(i => 100.0 + (i % 3)).ToList());
        var pts = HistorySeries.Build(rows, n, window, 0.01, 2.0);

        Assert.Equal(n, pts.Count);
        Assert.All(pts, p => Assert.NotNull(p.Z));
    }

    // ------------------------------------------------------- HTTP handlers

    private static EngineContext Ctx()
        => new() { Log = new ConsoleLogger(), Db = new NullDbService(), Clock = new SystemClock() };

    private static async Task<(int Status, string Body)> Call(
        Func<HttpListenerContext, EngineContext, CancellationToken, Task> handler, string pathAndQuery)
    {
        var tcp = new TcpListener(IPAddress.Loopback, 0);
        tcp.Start();
        var port = ((IPEndPoint)tcp.LocalEndpoint).Port;
        tcp.Stop();

        using var l = new HttpListener();
        l.Prefixes.Add($"http://localhost:{port}/");
        l.Start();

        var serve = Task.Run(async () =>
        {
            var c = await l.GetContextAsync();
            await handler(c, Ctx(), CancellationToken.None);
        });

        using var http = new HttpClient();
        var resp = await http.GetAsync($"http://localhost:{port}{pathAndQuery}");
        var body = await resp.Content.ReadAsStringAsync();
        await serve;
        return ((int)resp.StatusCode, body);
    }

    [Fact]
    public async Task History_Endpoint_Requires_Stream_And_Param()
    {
        var (status, body) = await Call(MetricsSchemaHandlers.HandleHistoryAsync, "/api/metrics/history?stream=RWP1");
        Assert.Equal(400, status);
        Assert.Contains("required", body);
    }

    [Fact]
    public async Task Monitor_Endpoint_Returns_Json_With_Mode_And_Rules_Array()
    {
        var (status, body) = await Call(MetricsSchemaHandlers.HandleMonitorAsync, "/api/alarm/monitor");
        Assert.Equal(200, status);

        using var doc = JsonDocument.Parse(body);
        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Contains(doc.RootElement.GetProperty("alarm_mode").GetString(), new[] { "FSNL", "SYNC" });
        Assert.Equal(JsonValueKind.Array, doc.RootElement.GetProperty("rules").ValueKind);
    }
}
