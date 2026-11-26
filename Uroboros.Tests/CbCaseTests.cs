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
    public sealed class CbCaseTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 23, 13, 56, 0, Th);

        private readonly string _db = Path.Combine(Path.GetTempPath(), "cb_case_" + Guid.NewGuid().ToString("N") + ".db");
        private readonly string _cfgDir = Path.Combine(AppContext.BaseDirectory, "config");
        private DateTimeOffset _now = T0;

        private readonly Dictionary<string, double> _tags = new(StringComparer.Ordinal)
        {
            ["RW_2FT01A_AI01"] = 4.35, ["RW_2FT01B_AI01"] = 4.49, ["FT01_FlwS"] = 18137, ["Raw_Water_Flow"] = 14379,
            ["2_7FT01_PV"] = 44162, ["TBD_CHEM_P1A_VALVE"] = 40, ["TBD_CHEM_P1B_VALVE"] = 40, ["TBD_CHEM_P1C_VALVE"] = 0,
        };
        private readonly Dictionary<string, double> _sp = new(StringComparer.Ordinal) { ["RW1"] = 31000, ["RW2"] = 32500 };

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

        private (int, string) Serve(HttpRequestMessage r)
        {
            var u = r.RequestUri!;
            var ts = _now.ToOffset(Th).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            if (u.AbsolutePath.EndsWith("latest.php", StringComparison.Ordinal))
                return (200, "{\"tags\":[" + string.Join(",", _tags.Select(kv =>
                    $"{{\"short\":\"{kv.Key}\",\"status\":\"active\",\"q\":192,\"silent\":false,\"last_ts\":\"{ts}\",\"value\":{kv.Value.ToString("R", CultureInfo.InvariantCulture)}}}")) + "]}");
            if (u.Host == "sp_api_host")
            {
                var tag = Uri.UnescapeDataString(u.Query.Split("tag=")[1]);
                return (200, $"{{\"value\":{_sp[tag].ToString("R", CultureInfo.InvariantCulture)},\"ts\":\"{ts}\"}}");
            }
            return (404, "{}");
        }

        private string Config(bool chem = false)
        {
            var root = JsonNode.Parse(File.ReadAllText(Path.Combine(_cfgDir, "cb_config.json")))!.AsObject();
            if (chem)
            {
                root["params"]!.AsArray().Single(p => p!["code"]!.GetValue<string>() == "CHEM_DOSE_1_valve")!["enabled"] = true;
                root["groups"]!.AsArray().Single(g => g!["code"]!.GetValue<string>() == "CHEM_DOSE_1")!["active_on"] = 5;
            }
            return root.ToJsonString();
        }

        private (CbChecker Chk, CbCaseBox Cases, CbRuntimeStore Rt, CbRegistrySnapshot S) Build(bool chem = false, bool wireCases = true)
        {
            var reg = new CbRegistryStore(_db, _cfgDir);
            var r = reg.Import(Config(chem), false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));
            var s = reg.Load();
            var rt = new CbRuntimeStore(_db, () => _now);
            rt.EnsureSchema();
            var ctx = new CbSourceContext { Http = new HttpClient(new Fake { Reply = Serve }), Now = () => _now, Delay = (_, _) => Task.CompletedTask };
            var cases = new CbCaseBox(s);
            return (new CbChecker(s, new CbInputBox(s, ctx), rt, () => _now, wireCases ? cases : null), cases, rt, s);
        }

        private long Eq(CbRegistrySnapshot s, string code) => s.Equipment.Single(e => e.Code == code).Id;
        private long Pid(CbRegistrySnapshot s, string code) => s.Params.Single(e => e.Code == code).Id;

        // ---------------------------------------------------------------- end to end: param level

        [Fact]
        public async Task RW1_Drop_Opens_Escalation_Attaches_Recovery_Closes_Paired_With_Duration()
        {
            var (chk, _, rt, s) = Build();
            var rw1 = Pid(s, "RW1_flow");

            // 13:56 line A drops → C4 mismatch → case opened in the same transaction as the verdict
            _tags["RW_2FT01A_AI01"] = 0.35;
            var e1 = (await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", new DetectorTrigger('-', T0, 15660, 1260, -50, 230), default)).EventId;
            _now = T0.AddMinutes(5);
            var o1 = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal(("open", "opened"), (o1.Case!.Action, o1.Case.Result));
            var caseId = o1.Case.CaseId!.Value;
            Assert.Equal(T0, rt.GetCase(caseId)!.TOpen);

            // 14:10 drops further (same dir, case open) → C6 escalate → attached
            _now = T0.AddMinutes(14);
            _tags["RW_2FT01A_AI01"] = 0.10;
            var e2 = (await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", new DetectorTrigger('-', _now, 1260, 360, -9, 60), default)).EventId;
            _now = T0.AddMinutes(19);
            var o2 = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal("escalate", rt.GetEvent(e2)!.Status);
            Assert.Equal(("attach", "attached", caseId), (o2.Case!.Action, o2.Case.Result, o2.Case.CaseId!.Value));

            // 14:32 line A back → C1 back_to_normal → case closed, time2 − time1 = 36 min
            _now = T0.AddMinutes(36);
            _tags["RW_2FT01A_AI01"] = 4.30;
            var e3 = (await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", new DetectorTrigger('+', _now, 360, 15480, 50, 230), default)).EventId;
            _now = T0.AddMinutes(41);
            var o3 = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal(("close", "closed"), (o3.Case!.Action, o3.Case.Result));

            var c = rt.GetCase(caseId)!;
            Assert.Equal(("closed", "paired"), (c.State, c.CloseReason));
            Assert.Equal(36 * 60, c.DurationSec);
            Assert.Equal(e3, c.CloseEventId);
            Assert.Equal(new[] { (e1, "open"), (e2, "attach"), (e3, "close") }, rt.CaseEvents(caseId).Select(x => (x.EventId, x.Role)));
            Assert.DoesNotContain(rt.CaseEvents(caseId), x => x.Role is "swap_out" or "swap_in"); // lines are not swaps
            Assert.Null(rt.GetOpenCase(rw1));
            Assert.Empty(rt.PendingCaseActions());
            Assert.All(new[] { e1, e2, e3 }, id => Assert.NotNull(rt.GetEvent(id)!.CaseDoneAt));
        }

        // ---------------------------------------------------------------- end to end: redundant group (design §6 table)

        [Fact]
        public async Task Chem_Switchover_With_No_Case_Opens_Nothing()
        {
            var (chk, _, rt, s) = Build(chem: true);
            _tags["TBD_CHEM_P1A_VALVE"] = 0; _tags["TBD_CHEM_P1C_VALVE"] = 40;
            await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1A_valve", new DetectorTrigger('-', T0, 40, 0, -20, 2), default);
            await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1C_valve", new DetectorTrigger('+', T0.AddSeconds(120), 0, 40, 20, 2), default);
            _now = T0.AddMinutes(5);
            var o = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal("switchover", o.Verdict!.Status);
            Assert.Equal(("switchover", "no_case_needed"), (o.Case!.Action, o.Case.Result));
            Assert.Empty(rt.ListCases());
        }

        [Fact]
        public async Task Chem_Pump_Trip_Opens_Group_Case_And_Replacement_Closes_It_With_Swap()
        {
            var (chk, _, rt, s) = Build(chem: true);
            var chem = Pid(s, "CHEM_DOSE_1_valve");

            // A trips, nobody takes over → C8 mismatch → group case
            _tags["TBD_CHEM_P1A_VALVE"] = 0;
            await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1A_valve", new DetectorTrigger('-', T0, 40, 0, -20, 2), default);
            _now = T0.AddMinutes(5);
            var o1 = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal(("mismatch", "opened"), (o1.Verdict!.Status, o1.Case!.Result));
            var caseId = o1.Case.CaseId!.Value;
            Assert.Equal("group", rt.GetCase(caseId)!.Scope);

            // 20 min later the operator brings C up → group total back to 80 → C1g back_to_normal → closed, A out, C in
            _now = T0.AddMinutes(20);
            _tags["TBD_CHEM_P1C_VALVE"] = 40;
            await chk.IngestAsync("CHEM_DOSE_1_valve", "CHEM_P1C_valve", new DetectorTrigger('+', _now, 0, 40, 20, 2), default);
            _now = T0.AddMinutes(25);
            var o2 = (await chk.CheckDueAsync(default)).Single();
            Assert.Equal(("back_to_normal", "C1g"), (o2.Verdict!.Status, o2.Verdict.RuleCode));
            Assert.True(o2.Facts!.GroupTotalRestored);
            Assert.False(o2.Facts.GroupTotalOk); // vs. this event alone the total did change: that is why C8 must not win

            var c = rt.GetCase(caseId)!;
            Assert.Equal(("closed", "paired", 20 * 60.0), (c.State, c.CloseReason!, c.DurationSec!.Value));
            var roles = rt.CaseEvents(caseId);
            Assert.Equal(Eq(s, "CHEM_P1A"), roles.Single(r => r.Role == "swap_out").EquipmentId);
            Assert.Equal(Eq(s, "CHEM_P1C"), roles.Single(r => r.Role == "swap_in").EquipmentId);
            Assert.Null(rt.GetOpenCase(chem));
        }

        [Fact]
        public async Task Without_Wiring_Case_Actions_Wait_For_ApplyPending_In_Time_Order()
        {
            var (chk, cases, rt, _) = Build(wireCases: false);
            _tags["RW_2FT01A_AI01"] = 0.35;
            await chk.IngestAsync("RW1_flow", "RW1A_flow_pv", new DetectorTrigger('-', T0, 15660, 1260, -50, 230), default);
            _now = T0.AddMinutes(5);
            await chk.CheckDueAsync(default);
            Assert.Empty(rt.ListCases());
            Assert.Single(rt.PendingCaseActions());

            var applied = cases.ApplyPending(rt);
            Assert.Equal("opened", applied.Single().Result);
            Assert.Single(rt.ListCases("open"));
            Assert.Empty(cases.ApplyPending(rt)); // exactly once
        }

        // ---------------------------------------------------------------- action semantics (direct)

        private long Decided(CbRuntimeStore rt, CbRegistrySnapshot s, string param, string signal, string? equip, char dir,
                             DateTimeOffset t, string action)
        {
            var p = s.Params.Single(x => x.Code == param);
            return rt.Run(u =>
            {
                var tid = u.AddTrigger(new NewTrigger(p.Id, s.Signals.Single(x => x.Code == signal).Id,
                    equip is null ? null : Eq(s, equip), p.DetectorId, new DetectorTrigger(dir, t, 1, 2, dir == '+' ? 5 : -5, 1)));
                var id = u.CreateEvent(new NewEvent(p.Id, dir, t, new[] { tid }));
                u.ApplyVerdict(id, new EventVerdict("x", null, null, null, null, CaseAction: action), "test");
                return id;
            });
        }

        [Fact]
        public void Open_On_Existing_Case_Attaches_And_Attach_Without_Case_Opens()
        {
            var (_, cases, rt, s) = Build();
            Decided(rt, s, "TPS_flow", "TPS_flow_pv", "TPS_MAIN", '+', T0, "attach");
            Decided(rt, s, "TPS_flow", "TPS_flow_pv", "TPS_MAIN", '-', T0.AddMinutes(1), "open");
            Decided(rt, s, "TPS_flow", "TPS_flow_pv", "TPS_MAIN", '+', T0.AddMinutes(2), "none");
            var r = cases.ApplyPending(rt);
            Assert.Equal(new[] { "opened", "attached_to_open", "none" }, r.Select(x => x.Result));
            Assert.Single(rt.ListCases());
        }

        [Fact]
        public void Close_Without_Case_Is_Noop_And_Switchover_Closes_Open_Group_Case_With_Swaps()
        {
            var (_, cases, rt, s) = Build(chem: true);
            Decided(rt, s, "TPS_flow", "TPS_flow_pv", "TPS_MAIN", '+', T0, "close");
            Assert.Equal("no_open_case", cases.ApplyPending(rt).Single().Result);

            // group case open (A tripped) ...
            Decided(rt, s, "CHEM_DOSE_1_valve", "CHEM_P1A_valve", "CHEM_P1A", '-', T0, "open");
            cases.ApplyPending(rt);
            // ... then a swap event B↓ C↑ within one event → switchover closes the case
            var p = s.Params.Single(x => x.Code == "CHEM_DOSE_1_valve");
            var ev = rt.Run(u =>
            {
                var tb = u.AddTrigger(new NewTrigger(p.Id, s.Signals.Single(x => x.Code == "CHEM_P1B_valve").Id, Eq(s, "CHEM_P1B"), p.DetectorId,
                    new DetectorTrigger('-', T0.AddMinutes(10), 40, 0, -5, 1)));
                var tc = u.AddTrigger(new NewTrigger(p.Id, s.Signals.Single(x => x.Code == "CHEM_P1C_valve").Id, Eq(s, "CHEM_P1C"), p.DetectorId,
                    new DetectorTrigger('+', T0.AddMinutes(11), 0, 40, 5, 1)));
                var id = u.CreateEvent(new NewEvent(p.Id, '-', T0.AddMinutes(10), new[] { tb, tc }));
                u.ApplyVerdict(id, new EventVerdict("switchover", null, null, null, null, CaseAction: "switchover"), "test");
                return id;
            });
            var r = cases.ApplyPending(rt).Single();
            Assert.Equal("closed", r.Result);
            var c = rt.GetCase(r.CaseId!.Value)!;
            Assert.Equal(("switchover", 600.0), (c.CloseReason!, c.DurationSec!.Value));
            var roles = rt.CaseEvents(c.Id);
            Assert.Equal(Eq(s, "CHEM_P1B"), roles.Single(x => x.Role == "swap_out").EquipmentId);
            Assert.Equal(Eq(s, "CHEM_P1C"), roles.Single(x => x.Role == "swap_in").EquipmentId);
            Assert.Contains(roles, x => x.Role == "close" && x.EventId == ev);
        }

        [Fact]
        public void Pump_That_Comes_Back_Itself_Is_Not_A_Swap()
        {
            var (_, cases, rt, s) = Build(chem: true);
            Decided(rt, s, "CHEM_DOSE_1_valve", "CHEM_P1A_valve", "CHEM_P1A", '-', T0, "open");
            Decided(rt, s, "CHEM_DOSE_1_valve", "CHEM_P1A_valve", "CHEM_P1A", '+', T0.AddMinutes(7), "close");
            var r = cases.ApplyPending(rt);
            var c = rt.GetCase(r[0].CaseId!.Value)!;
            Assert.Equal("paired", c.CloseReason);
            Assert.DoesNotContain(rt.CaseEvents(c.Id), x => x.Role is "swap_out" or "swap_in");
        }

        [Fact]
        public void Timeout_From_Config_And_Operator_Close()
        {
            var (_, cases, rt, s) = Build(chem: true);
            // CHEM_DOSE_1_valve: settle.case_timeout_sec = 86400; TPS_flow has no timeout
            Decided(rt, s, "CHEM_DOSE_1_valve", "CHEM_P1A_valve", "CHEM_P1A", '-', T0, "open");
            Decided(rt, s, "TPS_flow", "TPS_flow_pv", "TPS_MAIN", '-', T0, "open");
            cases.ApplyPending(rt);

            _now = T0.AddHours(23);
            Assert.Empty(cases.CloseTimedOut(rt, _now));
            _now = T0.AddHours(24);
            var timedOut = cases.CloseTimedOut(rt, _now).Single();
            Assert.Equal(("timeout", 86400.0), (timedOut.CloseReason!, timedOut.DurationSec!.Value));
            Assert.Equal(Pid(s, "CHEM_DOSE_1_valve"), timedOut.ParamId);

            var tps = rt.GetOpenCase(Pid(s, "TPS_flow"))!;
            var closed = cases.CloseByOperator(rt, tps.Id, "op.somchai");
            Assert.Equal("operator_closed", closed.CloseReason);
            Assert.Contains(rt.AuditOf(caseId: tps.Id), a => a.By == "op.somchai" && a.New == "closed");
            Assert.Throws<ArgumentException>(() => cases.CloseByOperator(rt, tps.Id, " "));
            Assert.Throws<InvalidOperationException>(() => cases.CloseByOperator(rt, tps.Id, "op.somchai"));
        }
    }
}
