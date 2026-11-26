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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

namespace Uroboros.Tests
{
    // ==================================================================== pure parts

    public sealed class CbRuleEngineTests
    {
        private static CbRule R(int ord, string code, string when, string then)
            => new(ord, ord, code, JsonNode.Parse(when)!.AsObject(), JsonNode.Parse(then)!.AsObject());

        private static readonly Dictionary<string, string?> NoCtx = new();

        [Fact]
        public void First_Matching_Rule_By_Ord_Wins_And_Null_Fact_Never_Matches()
        {
            var rules = new[]
            {
                R(1, "G", "{\"peer_opposite\":true}", "{\"status\":\"swap\",\"case\":\"switchover\"}"),
                R(2, "A", "{\"sp_changed\":false,\"pv_on_sp\":true}", "{\"status\":\"transient\",\"case\":\"none\"}"),
                R(3, "B", "{\"sp_changed\":false}", "{\"status\":\"mismatch\",\"case\":\"open\"}"),
            };
            var facts = new Dictionary<string, object?> { ["peer_opposite"] = null, ["sp_changed"] = false, ["pv_on_sp"] = true };
            Assert.Equal("A", CbRuleEngine.Evaluate(rules, facts, NoCtx).RuleCode);

            facts["pv_on_sp"] = false;
            var v = CbRuleEngine.Evaluate(rules, facts, NoCtx);
            Assert.Equal(("B", "mismatch", "open"), (v.RuleCode, v.Status, v.CaseAction));

            facts["sp_changed"] = null;
            var u = CbRuleEngine.Evaluate(rules, facts, NoCtx);
            Assert.Equal((null, CbRuleEngine.UnmatchedStatus, "none"), (u.RuleCode, u.Status, u.CaseAction));
        }

        [Fact]
        public void Templates_Resolve_From_Context_Then_Facts_And_Report_Unknown()
        {
            var rules = new[]
            {
                R(1, "C7", "{}", "{\"status\":\"switchover\",\"severity\":\"{severity_by_dir}\",\"cause\":\"swap {active_before}→{active_after} {nope}\",\"case\":\"switchover\"}"),
            };
            var facts = new Dictionary<string, object?> { ["active_before"] = "AB", ["active_after"] = "BC" };
            var v = CbRuleEngine.Evaluate(rules, facts, new Dictionary<string, string?> { ["severity_by_dir"] = "info" });
            Assert.Equal("info", v.Severity);
            Assert.Equal("swap AB→BC {nope}", v.Cause);
            Assert.Equal(new[] { "nope" }, v.Unresolved);
        }

        [Fact]
        public void Retry_Flag_And_Default_Case_Action()
        {
            var v = CbRuleEngine.Evaluate(new[] { R(1, "C0", "{\"sp_available\":false}", "{\"retry\":true,\"case\":\"none\"}") },
                new Dictionary<string, object?> { ["sp_available"] = false }, NoCtx);
            Assert.True(v.Retry);
            Assert.Null(v.Status);
        }

        [Fact]
        public void Facts_Sp_Pv_Case()
        {
            var f = CbFactsBuilder.Build(new FactsInput('-', 0, 3, true, 31000, 29000, 29100, 690, '-', null, null, null, null));
            Assert.Equal((true, true, true, '-', true, true), (f.SpAvailable, f.CanRetry, f.SpChanged, f.SpDir, f.SpDirMatches, f.PvOnSp));
            Assert.Equal((true, "same"), (f.CaseOpen, f.DirVsCase));
            Assert.Null(f.PeerOpposite);

            var noSp = CbFactsBuilder.Build(new FactsInput('+', 0, 3, false, null, null, 100, 5, null, null, null, null, null));
            Assert.Equal((null, null, null, null, null), (noSp.SpAvailable, noSp.CanRetry, noSp.SpChanged, noSp.SpDirMatches, noSp.PvOnSp));
            Assert.False(noSp.CaseOpen);
            Assert.Null(noSp.DirVsCase);

            var down = CbFactsBuilder.Build(new FactsInput('+', 3, 3, true, 31000, null, 1, 1, '-', null, null, null, null));
            Assert.Equal((false, false, "opposite"), (down.SpAvailable, down.CanRetry, down.DirVsCase));

            var same = CbFactsBuilder.Build(new FactsInput('+', 0, 0, true, 31000, 31000, 31000, 1, null, null, null, null, null));
            Assert.Equal((false, false, null), (same.SpChanged, same.SpDirMatches, same.SpDir));
        }

        [Fact]
        public void Facts_Group_Active_Peer_Total()
        {
            var ms = new[]
            {
                new MemberView("A", 1, 40, 0, '-', 2),
                new MemberView("B", 2, 40, 40, null, null),
                new MemberView("C", 3, 0, 41, '+', 2),
            };
            var f = CbFactsBuilder.Build(new FactsInput('-', 0, 0, false, null, null, null, null, null, ms, "sum", 5, 3));
            Assert.Equal(("AB", "BC", true, true), (f.ActiveBefore, f.ActiveAfter, f.PeerOpposite, f.GroupTotalOk));
            Assert.Equal((80.0, 81.0), (f.GroupTotalBefore!.Value, f.GroupTotalAfter!.Value));

            var trip = CbFactsBuilder.Build(new FactsInput('-', 0, 0, false, null, null, null, null, null, ms.Take(2).ToArray(), "sum", 5, 3));
            Assert.Equal((false, false), (trip.PeerOpposite, trip.GroupTotalOk));

            Assert.Equal(2, CbFactsBuilder.Total(ms, m => m.After, "count_active", 5));
            Assert.Null(CbFactsBuilder.Total(ms, m => m.After, "count_active", null));
            var noActiveOn = CbFactsBuilder.Build(new FactsInput('-', 0, 0, false, null, null, null, null, null, ms, "sum", null, 3));
            Assert.Null(noActiveOn.ActiveBefore);
        }

        [Fact]
        public void Tolerances()
        {
            Assert.Equal(690, CbToleranceFactory.Create("sigma", "{\"k\":3}").Of(230, null));
            Assert.Equal(30, CbToleranceFactory.Create("sigma", "{\"k\":3,\"sigma_floor\":10}").Of(2, null));
            Assert.Null(CbToleranceFactory.Create("sigma", "{\"k\":3}").Of(null, null));
            Assert.Equal(500, CbToleranceFactory.Create("abs", "{\"tol\":500}").Of(null, null));
            Assert.Throws<NotSupportedException>(() => CbToleranceFactory.Create("pct", "{}"));
        }
    }

    // ==================================================================== checker against the sample registry

    public sealed class CbCheckerTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 23, 13, 56, 0, Th);

        private readonly string _db;
        private readonly string _cfgDir;
        private readonly string _sample;
        private DateTimeOffset _now = T0;

        // what the fake AQ2 / SP API currently return
        private readonly Dictionary<string, double> _tags = new(StringComparer.Ordinal)
        {
            ["RW_2FT01A_AI01"] = 4.35, ["RW_2FT01B_AI01"] = 4.49,         // m³/s → ×3600
            ["FT01_FlwS"] = 18137, ["Raw_Water_Flow"] = 14379, ["2_7FT01_PV"] = 44162,
            ["TBD_CHEM_P1A_VALVE"] = 40, ["TBD_CHEM_P1B_VALVE"] = 40, ["TBD_CHEM_P1C_VALVE"] = 0,
        };
        private readonly Dictionary<string, double?> _sp = new(StringComparer.Ordinal) { ["RW1"] = 31000, ["RW2"] = 32500 };

        public CbCheckerTests()
        {
            _db = Path.Combine(Path.GetTempPath(), "cb_chk_" + Guid.NewGuid().ToString("N") + ".db");
            _cfgDir = Path.Combine(AppContext.BaseDirectory, "config");
            _sample = File.ReadAllText(Path.Combine(_cfgDir, "cb_config.json"));
        }

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        private sealed class Fake : HttpMessageHandler
        {
            public Func<HttpRequestMessage, (int, string)> Reply = _ => (404, "{}");
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct)
            {
                var (c, b) = Reply(r);
                return Task.FromResult(new HttpResponseMessage((HttpStatusCode)c) { Content = new StringContent(b, Encoding.UTF8, "application/json") });
            }
        }

        private string Ts => _now.ToOffset(Th).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        private (int, string) Serve(HttpRequestMessage r)
        {
            var u = r.RequestUri!;
            if (u.AbsolutePath.EndsWith("latest.php", StringComparison.Ordinal))
            {
                var tags = string.Join(",", _tags.Select(kv =>
                    $"{{\"short\":\"{kv.Key}\",\"status\":\"active\",\"q\":192,\"silent\":false,\"last_ts\":\"{Ts}\",\"value\":{kv.Value.ToString("R", CultureInfo.InvariantCulture)}}}"));
                return (200, $"{{\"tags\":[{tags}]}}");
            }
            if (u.Host == "sp_api_host")
            {
                var tag = Uri.UnescapeDataString(u.Query.Split("tag=")[1]);
                return _sp.TryGetValue(tag, out var v) && v is { } x
                    ? (200, $"{{\"value\":{x.ToString("R", CultureInfo.InvariantCulture)},\"ts\":\"{Ts}\"}}")
                    : (502, "{\"error\":\"sp api down\"}");
            }
            return (404, "{\"error\":\"?\"}");
        }

        private (CbChecker Chk, CbRuntimeStore Rt, CbRegistrySnapshot S) Build(string? config = null)
        {
            var reg = new CbRegistryStore(_db, _cfgDir);
            var r = reg.Import(config ?? _sample, false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));
            var s = reg.Load();
            var rt = new CbRuntimeStore(_db, () => _now);
            rt.EnsureSchema();
            var fake = new Fake { Reply = Serve };
            var ctx = new CbSourceContext { Http = new HttpClient(fake), Now = () => _now, Delay = (_, _) => Task.CompletedTask };
            return (new CbChecker(s, new CbInputBox(s, ctx), rt, () => _now), rt, s);
        }

        private static DetectorTrigger Down(DateTimeOffset t, double before, double at) => new('-', t, before, at, -50, 230);
        private static DetectorTrigger Up(DateTimeOffset t, double before, double at) => new('+', t, before, at, 50, 230);

        private static JsonObject Facts(EvEvent e) => JsonNode.Parse(e.FactsJson!)!.AsObject();

        // ---------------------------------------------------------------- RW1 (line group with SP)

        [Fact]
        public async Task RW1_Flow_Drop_Is_Mismatch_Then_Recovery_Is_Back_To_Normal()
        {
            var (chk, rt, s) = Build();
            var rw1 = s.Params.Single(p => p.Code == "RW1_flow").Id;

            // 13:56 line A drops 4.35 → 0.35 m³/s
            _tags["RW_2FT01A_AI01"] = 0.35;
            var (_, ev, merged) = await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", Down(T0, 4.35 * 3600, 0.35 * 3600), default);
            Assert.False(merged);
            var e = rt.GetEvent(ev)!;
            Assert.Equal(31000, e.SpBefore);
            Assert.Equal(T0.AddSeconds(300), e.CheckDue); // settle_sec

            _now = T0.AddMinutes(1);
            Assert.Empty(await chk.CheckDueAsync(default)); // still settling

            _now = T0.AddMinutes(5);
            var o = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal("verdict", o.Kind);
            e = rt.GetEvent(ev)!;
            Assert.Equal(("mismatch", "critical", "open"), (e.Status, e.Severity, e.CaseAction));     // C4, '-' → by_dir critical
            Assert.Equal("C4", s.Rules.Single(r => r.Id == e.RuleId).Code);
            Assert.Equal((0.35 + 4.49) * 3600, e.Pv!.Value, 6);
            Assert.Equal(690, e.Tol!.Value, 9);                                                       // SIGMA3: 3 × σ̂ 230
            Assert.Equal(31000, e.SpAfter);
            var f = Facts(e);
            Assert.False(f["pv_on_sp"]!.GetValue<bool>());
            Assert.False(f["sp_changed"]!.GetValue<bool>());
            Assert.False(f["peer_opposite"]!.GetValue<bool>());
            Assert.Equal("C4", f["rule"]!.GetValue<string>());
            Assert.Equal(2, f["members"]!.AsArray().Count);

            // case box (step 6) opens the case; here we do it by hand
            var caseId = rt.Run(u => u.OpenCase(ev, "case"));

            // 14:32 line A comes back
            _now = T0.AddMinutes(36);
            _tags["RW_2FT01A_AI01"] = 4.30;
            var (_, ev2, _) = await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", Up(_now, 0.35 * 3600, 4.30 * 3600), default);
            _now = T0.AddMinutes(41);
            await chk.CheckDueAsync(default);
            var back = rt.GetEvent(ev2)!;
            Assert.Equal(("back_to_normal", "paired", "close"), (back.Status, back.CheckResult, back.CaseAction)); // C1
            Assert.Equal("opposite", Facts(back)["dir_vs_case"]!.GetValue<string>());
            Assert.Equal(caseId, rt.GetOpenCase(rw1)!.Id); // closing is the case box's job
        }

        [Fact]
        public async Task Second_Line_Within_Merge_Window_Joins_The_Same_Event()
        {
            var (chk, rt, _) = Build();
            var a = await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", Down(T0, 15660, 13000), default);
            var b = await chk.IngestAsync("RW1_flow", "RW1B_flow_pv", Down(T0.AddSeconds(90), 16164, 13500), default);   // merge_sec 120
            var c = await chk.IngestAsync("RW1_flow", "RW1B_flow_pv", Down(T0.AddSeconds(200), 13500, 11000), default);  // outside
            Assert.True(b.Merged);
            Assert.Equal(a.EventId, b.EventId);
            Assert.False(c.Merged);
            Assert.Equal(2, rt.TriggersOf(a.EventId).Count);
        }

        [Fact]
        public async Task Sp_Change_Followed_By_Pv_Is_Normal()
        {
            var (chk, rt, _) = Build();
            _tags["RW_2FT01A_AI01"] = 3.75;          // operator lowers SP 31000 → 29500, line A follows
            var (_, ev, _) = await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", Down(T0, 4.35 * 3600, 3.75 * 3600), default);
            _sp["RW1"] = 29500;
            _now = T0.AddMinutes(5);
            await chk.CheckDueAsync(default);
            var e = rt.GetEvent(ev)!;
            Assert.Equal(("normal", "self_reset", "none"), (e.Status, e.CheckResult, e.CaseAction));   // C2
            Assert.Null(e.Severity);
            Assert.Equal("-", Facts(e)["sp_dir"]!.GetValue<string>());
        }

        [Fact]
        public async Task Missing_Sp_Retries_Then_Gives_No_Sp()
        {
            var (chk, rt, _) = Build();
            _sp["RW1"] = null; // SP API answers 502 for RW1
            var (_, ev, _) = await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", Down(T0, 15660, 13000), default);
            Assert.Null(rt.GetEvent(ev)!.SpBefore);

            for (var i = 1; i <= 3; i++) // max_tries 3, retry_sec 60
            {
                _now = i == 1 ? T0.AddMinutes(5) : _now.AddSeconds(61);
                var o = (await chk.CheckDueAsync(default)).Single();
                Assert.Equal("retry", o.Kind);
                var e = rt.GetEvent(ev)!;
                Assert.Equal(i, e.CheckTries);
                Assert.Null(e.Status);
                Assert.Equal(_now.AddSeconds(60), e.CheckDue);
                Assert.Contains("sp api down", Facts(e)["input_errors"]!.ToJsonString());
            }

            _now = _now.AddSeconds(61);
            await chk.CheckDueAsync(default);
            var done = rt.GetEvent(ev)!;
            Assert.Equal(("no_sp", "warning", "none"), (done.Status, done.Severity, done.CaseAction));  // C0x
            Assert.Empty(rt.DueEvents(_now.AddHours(1)));
        }

        // ---------------------------------------------------------------- TPS (equipment, no SP)

        [Fact]
        public async Task Tps_Without_Sp_And_No_Case_Is_Unmatched_With_Facts_Kept()
        {
            var (chk, rt, _) = Build();
            _tags["2_7FT01_PV"] = 30000;
            var (_, ev, _) = await chk.IngestAsync("TPS_flow", "TPS_flow_pv", Down(T0, 44162, 30000), default);
            Assert.Null(rt.GetEvent(ev)!.SpBefore);
            _now = T0.AddMinutes(5);
            await chk.CheckDueAsync(default);
            var e = rt.GetEvent(ev)!;
            Assert.Equal(CbRuleEngine.UnmatchedStatus, e.Status);
            Assert.Null(e.RuleId);
            Assert.Equal("none", e.CaseAction);
            var f = Facts(e);
            Assert.Null(f["sp_available"]);   // not "false": TPS has no SP signal, so C0/C0x can never fire
            Assert.Equal(30000, f["pv_now"]!.GetValue<double>());
        }

        // ---------------------------------------------------------------- chemical pumps (redundant group, switchover)

        private string ChemEnabled()
        {
            var root = JsonNode.Parse(_sample)!.AsObject();
            root["params"]!.AsArray().Single(p => p!["code"]!.GetValue<string>() == "CHEM_DOSE_1_valve")!["enabled"] = true;
            root["groups"]!.AsArray().Single(g => g!["code"]!.GetValue<string>() == "CHEM_DOSE_1")!["active_on"] = 5;
            return root.ToJsonString();
        }

        [Fact]
        public async Task Chem_Pumps_AB_To_BC_Is_One_Switchover_Event()
        {
            var (chk, rt, s) = Build(ChemEnabled());
            _tags["TBD_CHEM_P1A_VALVE"] = 0;
            _tags["TBD_CHEM_P1C_VALVE"] = 40;
            var a = await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1A_valve", new DetectorTrigger('-', T0, 40, 0, -20, 2), default);
            var c = await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1C_valve", new DetectorTrigger('+', T0.AddSeconds(150), 0, 40, 20, 2), default);
            Assert.True(c.Merged); // within swap_window_sec 300

            _now = T0.AddMinutes(5);
            await chk.CheckDueAsync(default);
            var e = rt.GetEvent(a.EventId)!;
            Assert.Equal(("switchover", "self_reset", "info", "switchover"), (e.Status, e.CheckResult, e.Severity, e.CaseAction)); // C7
            Assert.Equal("swap AB→BC", e.Cause);
            Assert.Equal(s.Groups.Single(g => g.Code == "CHEM_DOSE_1").Id, e.GroupId);
            var f = Facts(e);
            Assert.True(f["peer_opposite"]!.GetValue<bool>());
            Assert.True(f["group_total_ok"]!.GetValue<bool>());
            Assert.Equal(80, f["group_total_before"]!.GetValue<double>());
            Assert.Equal(80, f["group_total_after"]!.GetValue<double>());
        }

        [Fact]
        public async Task Chem_Pump_Trip_Without_Replacement_Is_Mismatch()
        {
            var (chk, rt, _) = Build(ChemEnabled());
            _tags["TBD_CHEM_P1A_VALVE"] = 0;
            var a = await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1A_valve", new DetectorTrigger('-', T0, 40, 0, -20, 2), default);
            _now = T0.AddMinutes(5);
            await chk.CheckDueAsync(default);
            var e = rt.GetEvent(a.EventId)!;
            Assert.Equal(("mismatch", "warning", "open"), (e.Status, e.Severity, e.CaseAction)); // C8, CHEM by_dir '-' = warning
        }

        [Fact]
        public async Task Disabled_Param_Is_Refused()
        {
            var (chk, _, _) = Build();
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1A_valve", new DetectorTrigger('-', T0, 40, 0, -20, 2), default));
        }

        // ---------------------------------------------------------------- registry changes

        [Fact]
        public async Task Verdict_Records_The_Ruleset_Version_It_Used()
        {
            var (chk, rt, _) = Build();
            var (_, ev, _) = await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", Down(T0, 15660, 13000), default);
            Assert.Equal(1, rt.GetEvent(ev)!.RulesetVersion);

            var root = JsonNode.Parse(_sample)!.AsObject();
            root["rulesets"]!.AsArray().Single(r => r!["code"]!.GetValue<string>() == "DEFAULT")!["version"] = 2;
            var (chk2, _, _) = Build(root.ToJsonString()); // registry changed → checker rebuilt from the new snapshot
            _now = T0.AddMinutes(5);
            await chk2.CheckDueAsync(default);
            var e = rt.GetEvent(ev)!;
            Assert.NotNull(e.Status);
            Assert.Equal(2, e.RulesetVersion);
            Assert.Equal(2, Facts(e)["ruleset_version"]!.GetValue<int>());
        }
    }
}
