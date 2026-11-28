#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

namespace Uroboros.Tests
{
    // ==================================================================== window store

    public sealed class CbWindowStoreTests : IDisposable
    {
        private readonly string _db = Path.Combine(Path.GetTempPath(), "cb_win_" + Guid.NewGuid().ToString("N") + ".db");
        private static readonly DateTimeOffset T0 = new(2026, 11, 26, 6, 0, 0, TimeSpan.FromHours(7));

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        private static IEnumerable<(string, ValuePoint)> Pts(string sig, int from, int n, double add = 0)
            => Enumerable.Range(from, n).Select(i => (sig, new ValuePoint(T0.AddMinutes(i), 100 + i + add)));

        [Fact]
        public void Upsert_Is_Idempotent_Updates_Changed_Values_And_Keeps_Newest_N()
        {
            var w = new CbWindowStore(_db);
            w.EnsureSchema();
            var keep = new Dictionary<string, int> { ["A"] = 5, ["B"] = 3 };

            Assert.Equal(4, w.Upsert(Pts("A", 0, 4), keep));
            Assert.Equal(0, w.Upsert(Pts("A", 0, 4), keep));            // same API answer again → nothing written
            Assert.Equal(1, w.Upsert(Pts("A", 3, 1, add: 0.5), keep));  // source revised the last point
            Assert.Equal(103.5, w.Load("A", 10)[^1].Value);

            w.Upsert(Pts("A", 4, 6), keep);                              // 0..9 → keep 5..9
            var a = w.Load("A", 100);
            Assert.Equal(Enumerable.Range(5, 5).Select(i => T0.AddMinutes(i)), a.Select(x => x.T));
            Assert.Equal(new[] { 108.0, 109.0 }, w.Load("A", 2).Select(x => x.Value));   // newest n, oldest first

            w.Upsert(Pts("B", 0, 10), keep);
            Assert.Equal((5, 3), (w.Count("A"), w.Count("B")));
            w.DeleteExcept(new[] { "B" });
            Assert.Equal((0, 3), (w.Count("A"), w.Count("B")));
        }

        [Fact]
        public void Continuous_Tail_Stops_At_The_Last_Gap()
        {
            var pts = new[] { 0, 1, 2, 10, 11, 12, 13 }.Select(m => new ValuePoint(T0.AddMinutes(m), m)).ToList();
            Assert.Equal(new[] { 10.0, 11, 12, 13 }, CbRunner.ContinuousTail(pts, TimeSpan.FromMinutes(3)).Select(x => x.Value));
            Assert.Equal(7, CbRunner.ContinuousTail(pts, TimeSpan.FromMinutes(8)).Count);
            Assert.Empty(CbRunner.ContinuousTail(Array.Empty<ValuePoint>(), TimeSpan.FromMinutes(3)));
        }
    }

    // ==================================================================== runner against the sample registry

    [Collection("CbAlarmBoard")] // CbTestOverlay / CbAlarmBoard are static
    public sealed class CbRunnerTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 23, 13, 56, 0, Th);

        private readonly string _db = Path.Combine(Path.GetTempPath(), "cb_run_" + Guid.NewGuid().ToString("N") + ".db");
        private readonly string _cfgDir = Path.Combine(AppContext.BaseDirectory, "config");
        private readonly string _sample;
        private readonly CbMonitorBoard _board = new();
        private readonly Log _log = new();
        private DateTimeOffset _now = T0;
        private int _seriesCalls, _latestCalls;
        private bool _aq2Down;

        // tag base values in source units; live and series values wiggle a little around them
        private readonly Dictionary<string, double> _base = new(StringComparer.Ordinal)
        {
            ["RW_2FT01A_AI01"] = 4.35, ["RW_2FT01B_AI01"] = 4.49,
            ["FT01_FlwS"] = 18137, ["Raw_Water_Flow"] = 14379, ["2_7FT01_PV"] = 44162,
        };
        private readonly Dictionary<string, double> _override = new(StringComparer.Ordinal);
        private readonly Dictionary<string, double> _sp = new(StringComparer.Ordinal) { ["RW1"] = 31000, ["RW2"] = 32500 };

        public CbRunnerTests() => _sample = File.ReadAllText(Path.Combine(_cfgDir, "cb_config.json"));

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        private sealed class Log : ILogger
        {
            public readonly List<string> Lines = new();
            public void Info(string msg) { lock (Lines) Lines.Add(msg); }
            public void Warn(string msg) { lock (Lines) Lines.Add("WARN " + msg); }
            public void Error(Exception ex, string msg) { lock (Lines) Lines.Add("ERROR " + msg); }
        }

        private sealed class Fake : HttpMessageHandler
        {
            public required Func<HttpRequestMessage, (int, string)> Reply;
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct)
            {
                var (c, b) = Reply(r);
                return Task.FromResult(new HttpResponseMessage((HttpStatusCode)c) { Content = new StringContent(b, Encoding.UTF8, "application/json") });
            }
        }

        private double Wiggle(string tag, DateTimeOffset t) => _base[tag] * (1 + 0.002 * Math.Sin(t.ToUnixTimeSeconds() / 60.0));
        private double Live(string tag) => _override.TryGetValue(tag, out var v) ? v : Wiggle(tag, _now);
        private static string F(double v) => v.ToString("R", CultureInfo.InvariantCulture);
        private static string L(DateTimeOffset t) => t.ToOffset(Th).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        private (int, string) Serve(HttpRequestMessage r)
        {
            var u = r.RequestUri!;
            if (u.AbsolutePath.EndsWith("latest.php", StringComparison.Ordinal))
            {
                _latestCalls++;
                if (_aq2Down) return (503, "{\"error\":\"down\"}");
                var tags = string.Join(",", _base.Keys.Select(k =>
                    $"{{\"short\":\"{k}\",\"status\":\"active\",\"q\":192,\"silent\":false,\"last_ts\":\"{L(_now)}\",\"value\":{F(Live(k))}}}"));
                return (200, $"{{\"tags\":[{tags}]}}");
            }
            if (u.AbsolutePath.EndsWith("series.php", StringComparison.Ordinal))
            {
                _seriesCalls++;
                if (_aq2Down) return (404, "{\"error\":\"down\"}");
                var q = u.Query.TrimStart('?').Split('&').Select(x => x.Split('=')).ToDictionary(x => x[0], x => Uri.UnescapeDataString(x[1]));
                DateTimeOffset P(string s) => new(DateTime.ParseExact(s, "yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture), Th);
                var pts = new List<string>();
                for (var t = P(q["from"]); t < P(q["to"]) && t <= _now; t = t.AddMinutes(1))
                    pts.Add($"[\"{L(t)}\",{F(Wiggle(q["tag"], t))}]");
                return (200, $"{{\"tag\":\"{q["tag"]}\",\"step\":\"min\",\"points\":[{string.Join(",", pts)}]}}");
            }
            if (u.Host == "sp_api_host")
            {
                var tag = Uri.UnescapeDataString(u.Query.Split("tag=")[1]);
                return _sp.TryGetValue(tag, out var v) ? (200, $"{{\"value\":{F(v)},\"ts\":\"{L(_now)}\"}}") : (502, "{\"error\":\"x\"}");
            }
            return (404, "{\"error\":\"?\"}");
        }

        private CbRegistryStore Registry() => new(_db, _cfgDir);

        private void Import(string json)
        {
            var r = Registry().Import(json, false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));
        }

        private CbRunner Runner()
        {
            var ctx = new CbSourceContext { Http = new HttpClient(new Fake { Reply = Serve }), Now = () => _now, Delay = (_, _) => Task.CompletedTask };
            var r = new CbRunner(Registry(), new CbRuntimeStore(_db, () => _now), new CbWindowStore(_db), ctx, _board, () => _now);
            r.EnsureSchema();
            return r;
        }

        private Task<CbTickResult> Tick(CbRunner r) => r.TickAsync(_log, default);

        private static readonly string[] Pv = { "RW1A_flow_pv", "RW1B_flow_pv", "RW2C_flow_pv", "RW2D_flow_pv", "TPS_flow_pv" };

        // ---------------------------------------------------------------- tests

        [Fact]
        public async Task Empty_Registry_Does_Nothing()
        {
            var r = Runner();
            var t = await Tick(r);
            Assert.Equal((0, 0, 0), (t.Params, t.Read, _latestCalls));
            Assert.Empty(t.Errors);
            Assert.Contains(_log.Lines, l => l.Contains("no runnable param", StringComparison.Ordinal));
            Assert.False(t.IsTotalReadFailure);           // nothing to read is not a failure
        }

        [Fact]
        public async Task Source_Unreachable_Is_A_Total_Read_Failure()
        {
            Import(_sample);
            _aq2Down = true;                              // e.g. off-site: no endpoint answers
            var t = await Tick(Runner());
            Assert.Equal((3, 0), (t.Params, t.Read));
            Assert.True(t.ReadErrors > 0);
            Assert.True(t.IsTotalReadFailure);

            _aq2Down = false;
            _now = T0.AddMinutes(1);
            Assert.False((await Tick(Runner())).IsTotalReadFailure);
        }

        [Fact]
        public async Task First_Tick_Seeds_From_Series_Then_Steps_Only_New_Points()
        {
            Import(_sample);
            var r = Runner();
            var w = new CbWindowStore(_db);

            var t1 = await Tick(r);
            Assert.Empty(t1.Errors);
            Assert.True(t1.Rebuilt);
            Assert.Equal((3, 5, 5), (t1.Params, t1.Read, t1.Seeded));     // CHEM_DOSE_1_valve is disabled
            Assert.Equal(5, _seriesCalls);
            Assert.Equal(1, _latestCalls);                                // one latest.php call for every tag
            Assert.Equal(0, t1.Steps);                                    // live ts = last seed ts → not stepped twice
            foreach (var s in Pv) Assert.Equal(30, w.Count(s));           // seed_count points, live point included
            Assert.Equal("SYNC", r.PhaseOf("RW1_flow", "RW1A_flow_pv"));
            Assert.Equal(4.35 * 3600 * (1 + 0.002 * Math.Sin(T0.ToUnixTimeSeconds() / 60.0)), w.Load("RW1A_flow_pv", 1)[0].Value, 6); // scaled

            // same AQ2 answer again (last_ts did not move) → nothing written, nothing stepped
            _now = T0.AddSeconds(30);
            var same = await Tick(r);
            Assert.Equal((0, 0), (same.Written, same.Steps));

            // next minute: one new row per signal, one step per (param, signal)
            _now = T0.AddMinutes(1);
            var t2 = await Tick(r);
            Assert.Equal((5, 5, 0, 0), (t2.Written, t2.Steps, t2.Seeded, t2.Triggers));
            Assert.Equal(5, _seriesCalls);
            Assert.Equal(31, w.Count("RW1A_flow_pv"));
            Assert.Single(_board.Of("RW1_flow", 10).Single(x => x.Signal == "RW1A_flow_pv").Samples);
            Assert.Contains("RW1_flow", _board.Params);
        }

        [Fact]
        public async Task Restart_Seeds_From_Window_Table_Unless_The_Gap_Is_Too_Long()
        {
            Import(_sample);
            await Tick(Runner());
            Assert.Equal(5, _seriesCalls);

            _now = T0.AddMinutes(1);                       // restart within stale_sec → window table is enough
            _aq2Down = false;
            var r2 = Runner();
            var t = await Tick(r2);
            Assert.Equal(5, t.Seeded);
            Assert.Equal(5, _seriesCalls);
            Assert.Contains(_log.Lines, l => l.Contains("RW1A_flow_pv from window", StringComparison.Ordinal));

            _now = T0.AddMinutes(20);                      // restart after 19 min (> stale_sec 180) → series again
            var r3 = Runner();
            var t3 = await Tick(r3);
            Assert.Equal(5, t3.Seeded);
            Assert.Equal(10, _seriesCalls);
        }

        [Fact]
        public async Task Line_Drop_Triggers_Then_Settles_Into_Mismatch_And_Opens_A_Case()
        {
            Import(_sample);
            var r = Runner();
            var rt = new CbRuntimeStore(_db, () => _now);
            await Tick(r);
            _now = T0.AddMinutes(1);
            await Tick(r);

            _override["RW_2FT01A_AI01"] = 0.35;            // line A drops
            _now = T0.AddMinutes(2);
            Assert.Equal(0, (await Tick(r)).Triggers);    // for_polls 2: first outlier only
            _now = T0.AddMinutes(3);
            var t = await Tick(r);
            Assert.Equal(1, t.Triggers);
            var ev = rt.ListEvents(new EventFilter(Limit: 10)).Single();
            Assert.Equal(('-', T0.AddMinutes(3), (DateTimeOffset?)T0.AddMinutes(8)), (ev.Dir, ev.T, ev.CheckDue));
            Assert.Contains(_log.Lines, l => l.StartsWith("[CB:info] trigger RW1_flow/RW1A_flow_pv dir=-", StringComparison.Ordinal));

            for (var m = 4; m <= 7; m++) { _now = T0.AddMinutes(m); Assert.Equal(0, (await Tick(r)).Verdicts); }
            _now = T0.AddMinutes(8);                       // settle_sec 300
            var v = await Tick(r);
            Assert.Equal(1, v.Verdicts);
            ev = rt.GetEvent(ev.Id)!;
            Assert.Equal(("mismatch", "critical", "open"), (ev.Status, ev.Severity, ev.CaseAction));
            var c = rt.GetOpenCase(ev.ParamId)!;
            Assert.Equal(ev.Id, c.OpenEventId);
            Assert.Contains(_log.Lines, l => l.Contains("verdict RW1_flow event=" + ev.Id.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal)
                                          && l.Contains("rule=C4", StringComparison.Ordinal) && l.Contains("case=open:opened", StringComparison.Ordinal));
        }

        [Fact]
        public async Task Test_Mode_Fake_Value_Triggers_Without_Touching_Window_Or_Graph_And_Reseeds_On_Clear()
        {
            CbTestOverlay.Reset();
            try
            {
                Import(_sample);
                var r = Runner();
                var rt = new CbRuntimeStore(_db, () => _now);
                var w = new CbWindowStore(_db);
                await Tick(r);
                _now = T0.AddMinutes(1);
                await Tick(r);
                var rowsBefore = w.Load("TPS_flow_pv", 100);
                var graphBefore = _board.Of("TPS_flow", 100).Single().Samples.Count;

                CbTestOverlay.Set("TPS_flow_pv", 0, 15, "unit test", _now);
                for (var m = 2; m <= 3; m++) { _now = T0.AddMinutes(m); await Tick(r); }   // for_polls 2
                var ev = rt.ListEvents(new EventFilter(Limit: 10)).Single();
                Assert.True(CbTestOverlay.IsTestEvent(ev.Id));
                Assert.Contains(_log.Lines, l => l.Contains("trigger TPS_flow/TPS_flow_pv", StringComparison.Ordinal) && l.EndsWith("[TEST]", StringComparison.Ordinal));
                // the fake never reached the window table or the monitor graph
                Assert.DoesNotContain(w.Load("TPS_flow_pv", 100), p => p.Value == 0);
                Assert.Equal(rowsBefore.Count + 2, w.Count("TPS_flow_pv"));                  // real rows still written
                Assert.Equal(graphBefore, _board.Of("TPS_flow", 100).Single().Samples.Count);

                for (var m = 4; m <= 8; m++) { _now = T0.AddMinutes(m); await Tick(r); }   // settle_sec 300 → verdict
                ev = rt.GetEvent(ev.Id)!;
                Assert.NotNull(ev.Status);
                Assert.Equal(CbTestOverlay.AckBy, ev.AckBy);                                 // test event acked by itself

                Assert.Equal(1, CbTestOverlay.Clear("TPS_flow_pv"));
                _now = T0.AddMinutes(9);
                var back = await Tick(r);
                Assert.Equal(0, back.Triggers);                                              // real value back ≠ a change
                Assert.True(back.Seeded >= 1);
                Assert.Contains(_log.Lines, l => l.Contains("seeded TPS_flow/TPS_flow_pv from window", StringComparison.Ordinal));
            }
            finally { CbTestOverlay.Reset(); }
        }

        [Fact]
        public async Task Registry_Change_Keeps_Ram_State_Unless_The_Signal_Changed()
        {
            Import(_sample);
            var r = Runner();
            var w = new CbWindowStore(_db);
            await Tick(r);

            // unrelated edit → rebuilt, detectors keep their baseline (no seeding)
            var doc = JsonNode.Parse(_sample)!.AsObject();
            doc["params"]!.AsArray().Single(p => p!["code"]!.GetValue<string>() == "TPS_flow")!["description"] = "edited";
            Import(doc.ToJsonString());
            _now = T0.AddMinutes(1);
            var t = await Tick(r);
            Assert.True(t.Rebuilt);
            Assert.Equal((0, 5), (t.Seeded, t.Steps));

            // scale of one signal changes → its window is cleared and it is seeded again
            doc["signals"]!.AsArray().Single(s => s!["code"]!.GetValue<string>() == "RW1A_flow_pv")!["scale"] = 1;
            Import(doc.ToJsonString());
            _now = T0.AddMinutes(2);
            var t2 = await Tick(r);
            Assert.Equal((1, 4), (t2.Seeded, t2.Steps));
            Assert.InRange(w.Load("RW1A_flow_pv", 1)[0].Value, 4.3, 4.4);   // unscaled now (m³/s)

            // param disabled → its signals' windows dropped
            doc["params"]!.AsArray().Single(p => p!["code"]!.GetValue<string>() == "TPS_flow")!["enabled"] = false;
            Import(doc.ToJsonString());
            _now = T0.AddMinutes(3);
            var t3 = await Tick(r);
            Assert.Equal(2, t3.Params);
            Assert.Equal(0, w.Count("TPS_flow_pv"));
            Assert.Null(r.PhaseOf("TPS_flow", "TPS_flow_pv"));
        }

        [Fact]
        public async Task Param_With_Unimplemented_Sink_Is_Skipped_Others_Run()
        {
            var doc = JsonNode.Parse(_sample)!.AsObject();
            doc["sinks"]!.AsArray().Add(new JsonObject
            {
                ["code"] = "BB", ["slot_type"] = "bellbeast", ["params"] = new JsonObject { ["base_url"] = "http://localhost:5000" },
            });
            doc["params"]!.AsArray().Single(p => p!["code"]!.GetValue<string>() == "TPS_flow")!["sink"] = "BB";
            Import(doc.ToJsonString());

            var t = await Tick(Runner());
            Assert.Equal((2, 4), (t.Params, t.Read));
            Assert.Contains(_log.Lines, l => l.StartsWith("WARN [CB] param TPS_flow skipped", StringComparison.Ordinal)
                                          && l.Contains("bellbeast", StringComparison.Ordinal));
        }

        [Fact]
        public async Task Aq2_Down_Reports_Read_Errors_And_Backs_Off_Remote_Seed()
        {
            Import(_sample);
            var r = Runner();
            _aq2Down = true;
            var t = await Tick(r);
            Assert.Equal((0, 5, 0), (t.Read, t.ReadErrors, _seriesCalls));     // no live point → no seed attempt
            Assert.All(t.Errors, e => Assert.StartsWith("read ", e));

            // latest back, series still down: one failed seed stops the rest of this tick and waits SeedRetryAfter
            _aq2Down = false;
            var seriesUp = false;
            _now = T0.AddMinutes(1);
            var r2 = new CbRunner(Registry(), new CbRuntimeStore(_db, () => _now), new CbWindowStore(_db),
                new CbSourceContext
                {
                    Http = new HttpClient(new Fake { Reply = req => req.RequestUri!.AbsolutePath.EndsWith("series.php", StringComparison.Ordinal) && !seriesUp ? Count(404) : Serve(req) }),
                    Now = () => _now, Delay = (_, _) => Task.CompletedTask,
                }, _board, () => _now);
            var t2 = await Tick(r2);
            Assert.Equal((5, 0, 1), (t2.Read, t2.Seeded, _seriesCalls));
            Assert.Single(t2.Errors, e => e.StartsWith("seed ", StringComparison.Ordinal));
            Assert.Equal("SEED", r2.PhaseOf("RW1_flow", "RW1A_flow_pv"));

            _now = T0.AddMinutes(2);                                           // still inside SeedRetryAfter for the failed one
            seriesUp = true;
            var t3 = await Tick(r2);
            Assert.Equal(4, t3.Seeded);
            for (var m = 3; m < 1 + CbRunner.SeedRetryAfter.TotalMinutes; m++)     // keep polling every minute (gap < stale_sec)
            {
                _now = T0.AddMinutes(m);
                Assert.Equal(0, (await Tick(r2)).Seeded);
            }
            _now = T0.AddMinutes(1) + CbRunner.SeedRetryAfter;
            var t4 = await Tick(r2);
            Assert.Equal(1, t4.Seeded);
            Assert.All(Pv, s => Assert.Equal("SYNC", r2.PhaseOf(s.StartsWith("RW1", StringComparison.Ordinal) ? "RW1_flow"
                : s.StartsWith("RW2", StringComparison.Ordinal) ? "RW2_flow" : "TPS_flow", s)));
        }

        private (int, string) Count(int code) { _seriesCalls++; return (code, "{\"error\":\"down\"}"); }

        [Fact]
        public async Task Latest_Snapshot_Is_Expired_At_Poll_Start_Within_Slack_Only()
        {
            var clock = T0;
            var calls = 0;
            var ctx = new CbSourceContext
            {
                Http = new HttpClient(new Fake { Reply = _ => { calls++; return (200, "{\"tags\":[]}"); } }),
                Now = () => clock,
            };
            using var d = System.Text.Json.JsonDocument.Parse("{\"base_url\":\"http://aq2.test\",\"path\":\"latest.php\",\"poll_sec\":60}");
            var src = new Aq2LatestSource("X", d.RootElement.Clone(), ctx);
            var sig = new CbSignalRow(1, "S", null, 1, "pv", "T", null, 1, null);
            await src.GetAsync(sig, clock, default);
            clock = T0.AddSeconds(50);
            src.ExpireForPoll(CbInputBox.PollSlackSec);
            await src.GetAsync(sig, clock, default);
            Assert.Equal(1, calls);                     // 50 s < 60 − 5 → still cached
            clock = T0.AddSeconds(59.9);
            src.ExpireForPoll(CbInputBox.PollSlackSec);
            await src.GetAsync(sig, clock, default);
            Assert.Equal(2, calls);                     // runner tick a hair early → refreshed anyway
        }
    }
}
