#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

namespace Uroboros.Tests
{
    public sealed class CbApiTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 23, 13, 56, 0, Th);

        private readonly string _db = Path.Combine(Path.GetTempPath(), "cb_api_" + Guid.NewGuid().ToString("N") + ".db");
        private readonly CbRegistryStore _reg;
        private readonly CbRuntimeStore _rt;
        private readonly CbMonitorBoard _board = new();
        private readonly CbApi _api;
        private DateTimeOffset _now = T0;

        public CbApiTests()
        {
            var cfg = Path.Combine(AppContext.BaseDirectory, "config");
            _reg = new CbRegistryStore(_db, cfg);
            Assert.True(_reg.Import(File.ReadAllText(Path.Combine(cfg, "cb_config.json")), false).Ok);
            _rt = new CbRuntimeStore(_db, () => _now);
            _rt.EnsureSchema();
            _api = new CbApi(_reg, _rt, _board, () => _now);
        }

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        // ---------------------------------------------------------------- helpers

        private (int Status, JsonObject Body, IReadOnlyDictionary<string, string> Headers) Call(
            string method, string path, string? body = null, params (string, string)[] query)
        {
            var r = _api.Handle(method, path, query.ToDictionary(x => x.Item1, x => x.Item2), body);
            return (r.Status, JsonNode.Parse(r.Body)!.AsObject(), r.Headers);
        }

        private JsonObject Ok(string method, string path, string? body = null, params (string, string)[] query)
        {
            var (s, b, _) = Call(method, path, body, query);
            Assert.True(s == 200, $"{method} {path} → {s}: {b.ToJsonString()}");
            Assert.True(b["ok"]!.GetValue<bool>());
            return b;
        }

        private CbRegistrySnapshot S => _reg.Load();

        /// <summary>A decided RW1 event (C4 mismatch, open case) and a pending TPS event.</summary>
        private (long Rw1Event, long CaseId, long TpsEvent) Seed()
        {
            var s = S;
            var rw1 = s.Params.Single(p => p.Code == "RW1_flow");
            var tps = s.Params.Single(p => p.Code == "TPS_flow");
            var c4 = s.Rules.Single(r => r.Code == "C4" && r.RulesetId == rw1.RulesetId).Id;
            long Sig(string c) => s.Signals.Single(x => x.Code == c).Id;
            long Eq(string c) => s.Equipment.Single(x => x.Code == c).Id;
            var (ev, cs) = _rt.Run(u =>
            {
                var t = u.AddTrigger(new NewTrigger(rw1.Id, Sig("RW1A_flow_pv"), Eq("RW1_LINE_A"), rw1.DetectorId,
                    new DetectorTrigger('-', T0, 15660, 1260, -50, 230)));
                var id = u.CreateEvent(new NewEvent(rw1.Id, '-', T0, new[] { t }, SpBefore: 31000));
                u.ApplyVerdict(id, new EventVerdict("mismatch", null, null, "critical", c4,
                    FactsJson: "{\"pv_on_sp\":false,\"rule\":\"C4\"}", SpAfter: 31000, Pv: 18234.5, Tol: 690, CaseAction: "open"), "checker");
                return (id, new CbCaseBox(s).Apply(u, id)!.CaseId!.Value);
            });
            var tpsEv = _rt.CreateEvent(new NewEvent(tps.Id, '+', T0.AddMinutes(3),
                new[] { _rt.AddTrigger(new NewTrigger(tps.Id, Sig("TPS_flow_pv"), Eq("TPS_MAIN"), tps.DetectorId, new DetectorTrigger('+', T0.AddMinutes(3), 30000, 44000, 9, 300))) },
                CheckDue: T0.AddMinutes(8)));
            return (ev, cs, tpsEv);
        }

        // ---------------------------------------------------------------- routing + error shape

        [Fact]
        public void Index_NotFound_MethodNotAllowed_All_Answer_Json()
        {
            Assert.Contains("POST /api/cb/events/{id}/ack", Ok("GET", "/api/cb")["routes"]!.ToJsonString());

            var nf = Call("GET", "/api/cb/nope");
            Assert.Equal((404, "not_found"), (nf.Status, nf.Body["error"]!.GetValue<string>()));
            Assert.False(nf.Body["ok"]!.GetValue<bool>());

            var mna = Call("DELETE", "/api/cb/events");
            Assert.Equal((405, "method_not_allowed"), (mna.Status, mna.Body["error"]!.GetValue<string>()));

            var bad = Call("GET", "/api/cb/events/abc");
            Assert.Equal((400, "bad_id"), (bad.Status, bad.Body["error"]!.GetValue<string>()));

            Assert.True(CbApi.Owns("/api/cb") && CbApi.Owns("/api/cb/events") && !CbApi.Owns("/api/cbx"));
        }

        // ---------------------------------------------------------------- config + CRUD

        [Fact]
        public void Config_Export_Carries_Rev_And_Entity_Lists_Match()
        {
            var r = _api.Handle("GET", "/api/cb/config", new Dictionary<string, string>(), null);
            Assert.Equal(200, r.Status);
            var rev = CbApi.Rev(r.Body);
            Assert.Equal("\"" + rev + "\"", r.Headers["ETag"]);

            var list = Ok("GET", "/api/cb/params");
            Assert.Equal(rev, list["rev"]!.GetValue<string>());
            Assert.Equal(new[] { "RW1_flow", "RW2_flow", "TPS_flow", "CHEM_DOSE_1_valve" },
                list["items"]!.AsArray().Select(i => i!["code"]!.GetValue<string>()));

            var one = Ok("GET", "/api/cb/sources/RW_SP_API");
            Assert.Equal("http", one["item"]!["slot_type"]!.GetValue<string>());
            Assert.Equal(404, Call("GET", "/api/cb/sources/NOPE").Status);
        }

        [Fact]
        public void Put_Edits_One_Item_Through_Full_Validation_With_Rev_And_Dry_Run()
        {
            var rev0 = Ok("GET", "/api/cb/params/TPS_flow")["rev"]!.GetValue<string>();
            var item = Ok("GET", "/api/cb/params/TPS_flow")["item"]!.AsObject();
            item["merge_sec"] = 240;

            // dry run: validated, nothing written
            var dry = Ok("PUT", "/api/cb/params/TPS_flow", item.ToJsonString(), ("dry", "1"), ("rev", rev0));
            Assert.True(dry["dry_run"]!.GetValue<bool>());
            Assert.Equal(120, S.Params.Single(p => p.Code == "TPS_flow").MergeSec);

            var done = Ok("PUT", "/api/cb/params/TPS_flow", item.ToJsonString(), ("rev", rev0));
            Assert.Equal(240, S.Params.Single(p => p.Code == "TPS_flow").MergeSec);
            Assert.NotEqual(rev0, done["rev"]!.GetValue<string>());
            Assert.Equal(240, done["item"]!["merge_sec"]!.GetValue<int>());

            // someone else edited since rev0 → 409, nothing changed
            item["merge_sec"] = 60;
            var stale = Call("PUT", "/api/cb/params/TPS_flow", item.ToJsonString(), ("rev", rev0));
            Assert.Equal((409, "rev_conflict"), (stale.Status, stale.Body["error"]!.GetValue<string>()));
            Assert.Equal(240, S.Params.Single(p => p.Code == "TPS_flow").MergeSec);

            // invalid edit → 400 with a path relative to the item for the form
            item["sp_signal"] = "NOPE_sp";
            var bad = Call("PUT", "/api/cb/params/TPS_flow", item.ToJsonString());
            Assert.Equal((400, "invalid"), (bad.Status, bad.Body["error"]!.GetValue<string>()));
            var err = bad.Body["errors"]!.AsArray().Single(e => e!["message"]!.GetValue<string>().Contains("NOPE_sp"))!;
            Assert.Equal("$.params[2].sp_signal", err["path"]!.GetValue<string>());
            Assert.Equal("$.sp_signal", err["item_path"]!.GetValue<string>());

            var mismatch = Call("PUT", "/api/cb/params/TPS_flow", "{\"code\":\"OTHER\"}");
            Assert.Equal((400, "code_mismatch"), (mismatch.Status, mismatch.Body["error"]!.GetValue<string>()));
        }

        [Fact]
        public void Put_New_Item_Creates_And_Delete_Respects_The_Log()
        {
            Ok("PUT", "/api/cb/sources/K_CONST", "{\"slot_type\":\"const\",\"params\":{\"value\":5}}");
            Assert.Contains(S.Sources, x => x.Code == "K_CONST");
            Ok("DELETE", "/api/cb/sources/K_CONST");
            Assert.DoesNotContain(S.Sources, x => x.Code == "K_CONST");

            Seed();
            var del = Call("DELETE", "/api/cb/params/TPS_flow");
            Assert.Equal(400, del.Status);
            Assert.Contains("runtime log", del.Body["errors"]!.ToJsonString());
            Assert.Contains(S.Params, p => p.Code == "TPS_flow");

            Ok("DELETE", "/api/cb/params/CHEM_DOSE_1_valve"); // no log rows → allowed
            Assert.Equal(404, Call("DELETE", "/api/cb/params/CHEM_DOSE_1_valve").Status);
        }

        [Fact]
        public void Rules_List_Edit_Delete_And_Ruleset_Put_Keeps_Rules()
        {
            var all = Ok("GET", "/api/cb/rules", null, ("ruleset", "DEFAULT"))["items"]!.AsArray();
            Assert.Equal(10, all.Count);
            Assert.All(all, r => Assert.Equal("DEFAULT", r!["ruleset"]!.GetValue<string>()));

            var c4 = Ok("GET", "/api/cb/rules/DEFAULT/C4")["item"]!.AsObject();
            c4["then"]!["severity"] = "warning";
            Ok("PUT", "/api/cb/rules/DEFAULT/C4", c4.ToJsonString());
            Assert.Contains("\"severity\":\"warning\"", S.Rules.Single(r => r.Code == "C4" && r.RulesetId == S.Rulesets.Single(x => x.Code == "DEFAULT").Id).ThenJson);

            var bad = Call("PUT", "/api/cb/rules/DEFAULT/C4", "{\"ord\":8,\"when\":{\"sp_availble\":true},\"then\":{\"case\":\"none\"},\"enabled\":true}");
            Assert.Equal(400, bad.Status);
            Assert.Contains(bad.Body["errors"]!.AsArray(), e => e!["item_path"]?.GetValue<string>() == "$.when.sp_availble");

            Ok("PUT", "/api/cb/rulesets/DEFAULT", "{\"version\":2,\"description\":\"v2\"}");
            Assert.Equal(10, Ok("GET", "/api/cb/rules", null, ("ruleset", "DEFAULT"))["items"]!.AsArray().Count);
            Assert.Equal(2, S.Rulesets.Single(x => x.Code == "DEFAULT").Version);

            Ok("DELETE", "/api/cb/rules/DEFAULT/C5");
            Assert.Equal(9, Ok("GET", "/api/cb/rules", null, ("ruleset", "DEFAULT"))["items"]!.AsArray().Count);
            Assert.Equal(404, Call("GET", "/api/cb/rules", null, ("ruleset", "NOPE")).Status);
        }

        [Fact]
        public void Schema_Endpoint_Serves_Forms()
        {
            var all = Ok("GET", "/api/cb/schema");
            Assert.Equal("object", all["config"]!["type"]!.GetValue<string>());
            Assert.Equal(10, all["slot_types"]!.AsArray().Count);
            var fifo = Ok("GET", "/api/cb/schema/fifo2");
            Assert.Equal("detector", fifo["kind"]!.GetValue<string>());
            Assert.NotNull(fifo["schema"]!["properties"]!["for_polls"]);
        }

        [Fact]
        public void Whole_Import_Through_Api_Uses_Rev_Too()
        {
            var json = _reg.ExportJson();
            Assert.Equal(200, Call("POST", "/api/cb/config/import", json, ("dry", "1"), ("rev", CbApi.Rev(json))).Status);
            Assert.Equal(409, Call("POST", "/api/cb/config/import", json, ("rev", "deadbeefdeadbeef")).Status);
            Assert.Equal((400, "empty_body"), (Call("POST", "/api/cb/config/import").Status, Call("POST", "/api/cb/config/import").Body["error"]!.GetValue<string>()));
        }

        // ---------------------------------------------------------------- rules test

        [Fact]
        public void Rules_Test_Shows_Verdict_And_Why_Each_Rule_Failed()
        {
            var b = Ok("POST", "/api/cb/rules/test",
                "{\"param\":\"RW1_flow\",\"dir\":\"-\",\"facts\":{\"sp_available\":true,\"can_retry\":true,\"sp_changed\":false,\"pv_on_sp\":false,\"case_open\":false,\"peer_opposite\":false,\"group_total_ok\":true,\"bogus\":1}}");
            Assert.Equal("C4", b["matched_rule"]!.GetValue<string>());
            Assert.Equal(("mismatch", "critical", "open"),
                (b["verdict"]!["status"]!.GetValue<string>(), b["verdict"]!["severity"]!.GetValue<string>(), b["verdict"]!["case"]!.GetValue<string>()));
            Assert.Equal(new[] { "bogus" }, b["unknown_facts"]!.AsArray().Select(x => x!.GetValue<string>()));
            var trace = b["trace"]!.AsArray();
            Assert.Equal(10, trace.Count);
            var c0 = trace.Single(t => t!["rule"]!.GetValue<string>() == "C0")!;
            Assert.Equal(new[] { "sp_available" }, c0["failed_on"]!.AsArray().Select(x => x!.GetValue<string>()));
            Assert.True(trace.Single(t => t!["rule"]!.GetValue<string>() == "C4")!["chosen"]!.GetValue<bool>());

            var none = Ok("POST", "/api/cb/rules/test", "{\"ruleset\":\"NO_SP\",\"facts\":{}}");
            Assert.Equal(CbRuleEngine.UnmatchedStatus, none["verdict"]!["status"]!.GetValue<string>());
            Assert.Equal(400, Call("POST", "/api/cb/rules/test", "{\"facts\":{}}").Status);
            Assert.Equal(400, Call("POST", "/api/cb/rules/test", "{\"param\":\"RW1_flow\",\"dir\":\"x\"}").Status);
        }

        // ---------------------------------------------------------------- events

        [Fact]
        public void Events_List_Filter_Detail_Under_Thai_Culture()
        {
            var prev = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo("th-TH");
                var (rw1Ev, caseId, tpsEv) = Seed();

                var all = Ok("GET", "/api/cb/events")["items"]!.AsArray();
                Assert.Equal(new[] { tpsEv, rw1Ev }, all.Select(e => e!["id"]!.GetValue<long>())); // newest first

                var pending = Ok("GET", "/api/cb/events", null, ("state", "pending"))["items"]!.AsArray().Single()!;
                Assert.Equal(("TPS_flow", "pending"), (pending["param"]!.GetValue<string>(), pending["state"]!.GetValue<string>()));
                Assert.Null(pending["status"]);

                var crit = Ok("GET", "/api/cb/events", null, ("severity", "critical"), ("param", "RW1_flow"))["items"]!.AsArray().Single()!;
                Assert.Equal(("unacked", "mismatch", "C4", "RW1_LINES"),
                    (crit["state"]!.GetValue<string>(), crit["status"]!.GetValue<string>(), crit["rule"]!.GetValue<string>(), crit["group"]!.GetValue<string>()));
                Assert.Equal(T0.ToUnixTimeMilliseconds(), crit["t_ms"]!.GetValue<long>());
                Assert.Equal(T0, DateTimeOffset.Parse(crit["t"]!.GetValue<string>(), CultureInfo.InvariantCulture));
                Assert.Equal(caseId, crit["case_id"]!.GetValue<long>());

                var raw = _api.Handle("GET", "/api/cb/events/" + rw1Ev, new Dictionary<string, string>(), null).Body;
                Assert.Contains("\"pv\":18234.5", raw); // invariant number on a th-TH machine
                var d = JsonNode.Parse(raw)!;
                Assert.False(d["facts"]!["pv_on_sp"]!.GetValue<bool>());
                Assert.Equal("RW1A_flow_pv", d["triggers"]!.AsArray().Single()!["signal"]!.GetValue<string>());
                Assert.Equal("open", d["case"]!["state"]!.GetValue<string>());
                Assert.Contains(d["audit"]!.AsArray(), a => a!["field"]!.GetValue<string>() == "status");

                Assert.Single(Ok("GET", "/api/cb/events", null, ("since", T0.AddMinutes(1).ToString("o", CultureInfo.InvariantCulture)))["items"]!.AsArray());
                Assert.Single(Ok("GET", "/api/cb/events", null, ("since", T0.AddMinutes(1).ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture)))["items"]!.AsArray());
                Assert.Equal(400, Call("GET", "/api/cb/events", null, ("state", "weird")).Status);
                Assert.Equal(404, Call("GET", "/api/cb/events", null, ("param", "NOPE")).Status);
                Assert.Equal(404, Call("GET", "/api/cb/events/999999").Status);
            }
            finally { CultureInfo.CurrentCulture = prev; }
        }

        [Fact]
        public void Ack_Needs_By_Records_Note_And_Is_Once()
        {
            var (ev, _, _) = Seed();
            var noBy = Call("POST", $"/api/cb/events/{ev}/ack", "{}");
            Assert.Equal((400, "by_required"), (noBy.Status, noBy.Body["error"]!.GetValue<string>()));

            _now = T0.AddMinutes(4);
            var a = Ok("POST", $"/api/cb/events/{ev}/ack", "{\"by\":\"op.somchai\",\"note\":\"รับทราบ ส่งช่างไปดู\"}");
            Assert.True(a["acked"]!.GetValue<bool>());
            Assert.Equal("op.somchai", a["ack_by"]!.GetValue<string>());

            var again = Ok("POST", $"/api/cb/events/{ev}/ack", "{\"by\":\"op.other\"}");
            Assert.True(again["already_acked"]!.GetValue<bool>());
            Assert.Equal("op.somchai", again["ack_by"]!.GetValue<string>());

            var audit = Ok("GET", $"/api/cb/events/{ev}")["audit"]!.AsArray();
            Assert.Contains(audit, x => x!["field"]!.GetValue<string>() == "note" && x["new"]!.GetValue<string>() == "รับทราบ ส่งช่างไปดู");
            Assert.Single(Ok("GET", "/api/cb/events", null, ("state", "acked"))["items"]!.AsArray());
            Assert.Equal(404, Call("POST", "/api/cb/events/999999/ack", "{\"by\":\"x\"}").Status);
        }

        // ---------------------------------------------------------------- cases

        [Fact]
        public void Cases_List_Detail_And_Operator_Close()
        {
            var (ev, caseId, _) = Seed();
            _now = T0.AddMinutes(10);
            var open = Ok("GET", "/api/cb/cases", null, ("state", "open"))["items"]!.AsArray().Single()!;
            Assert.Equal(("RW1_flow", "group", "critical", "mismatch"),
                (open["param"]!.GetValue<string>(), open["scope"]!.GetValue<string>(), open["severity"]!.GetValue<string>(), open["status"]!.GetValue<string>()));
            Assert.Equal(600, open["age_sec"]!.GetValue<double>());
            Assert.Null(open["duration_sec"]);

            var d = Ok("GET", $"/api/cb/cases/{caseId}");
            Assert.Equal(ev, d["events"]!.AsArray().Single()!["event"]!["id"]!.GetValue<long>());
            Assert.Equal("open", d["events"]!.AsArray().Single()!["role"]!.GetValue<string>());

            Assert.Equal((400, "by_required"), (Call("POST", $"/api/cb/cases/{caseId}/close", null).Status,
                Call("POST", $"/api/cb/cases/{caseId}/close", null).Body["error"]!.GetValue<string>()));
            _now = T0.AddMinutes(30);
            var closed = Ok("POST", $"/api/cb/cases/{caseId}/close", "{\"by\":\"op.somchai\",\"note\":\"ซ่อมวาล์วสาย A แล้ว\"}")["item"]!;
            Assert.Equal(("closed", "operator_closed", 1800.0),
                (closed["state"]!.GetValue<string>(), closed["close_reason"]!.GetValue<string>(), closed["duration_sec"]!.GetValue<double>()));
            Assert.Contains(Ok("GET", $"/api/cb/cases/{caseId}")["audit"]!.AsArray(), x => x!["field"]!.GetValue<string>() == "note");

            var twice = Call("POST", $"/api/cb/cases/{caseId}/close", "{\"by\":\"op.somchai\"}");
            Assert.Equal((409, "already_closed"), (twice.Status, twice.Body["error"]!.GetValue<string>()));
            Assert.Single(Ok("GET", "/api/cb/cases", null, ("state", "closed"), ("param", "RW1_flow"))["items"]!.AsArray());
        }

        // ---------------------------------------------------------------- summary + monitor

        [Fact]
        public void Summary_Counts_For_The_Dashboard_Card()
        {
            Seed();
            var s = Ok("GET", "/api/cb/summary");
            Assert.Equal(1, s["open_cases"]!.GetValue<int>());
            Assert.Equal(1, s["open_cases_by_severity"]!["critical"]!.GetValue<int>());
            Assert.Equal(1, s["unacked_events"]!.GetValue<int>());
            Assert.Equal(1, s["pending_checks"]!.GetValue<int>());
            Assert.Equal(3, s["params_enabled"]!.GetValue<int>());
            Assert.False(s["monitor_running"]!.GetValue<bool>());
            Assert.Equal(2, s["latest_events"]!.AsArray().Count);
        }

        [Fact]
        public void Monitor_Is_Empty_Until_The_Runner_Publishes_Then_Gives_Bands()
        {
            var empty = Ok("GET", "/api/cb/monitor/RW1_flow");
            Assert.False(empty["running"]!.GetValue<bool>());
            Assert.Empty(empty["signals"]!.AsArray());

            for (var i = 0; i < 5; i++)
                _board.Publish("RW1_flow", "RW1A_flow_pv", new DetectorSample(T0.AddMinutes(i), 15600 + i, "SYNC", 15600, 50, 60, i / 60.0, false, false, false));
            _board.Publish("RW1_flow", "RW1B_flow_pv", new DetectorSample(T0, 16100, "FSNL", double.NaN, double.NaN, double.NaN, double.NaN, false, false, false));

            var m = Ok("GET", "/api/cb/monitor/RW1_flow", null, ("n", "3"));
            Assert.True(m["running"]!.GetValue<bool>());
            Assert.Equal(3, m["k"]!.GetValue<double>());
            var a = m["signals"]!.AsArray().Single(x => x!["signal"]!.GetValue<string>() == "RW1A_flow_pv")!;
            Assert.Equal(3, a["series"]!.AsArray().Count);
            Assert.Equal(15600 - 180, a["last"]!["lo"]!.GetValue<double>());
            Assert.Equal(15600 + 180, a["last"]!["hi"]!.GetValue<double>());
            var b = m["signals"]!.AsArray().Single(x => x!["signal"]!.GetValue<string>() == "RW1B_flow_pv")!;
            Assert.Null(b["last"]!["center"]); // NaN while seeding → null, not invalid JSON

            var index = Ok("GET", "/api/cb/monitor")["params"]!.AsArray();
            var rw1 = index.Single(p => p!["code"]!.GetValue<string>() == "RW1_flow")!;
            Assert.True(rw1["has_samples"]!.GetValue<bool>());
            Assert.Equal((3.0, "RW1_LINES"), (rw1["k"]!.GetValue<double>(), rw1["group"]!.GetValue<string>()));
            // every watched signal is listed (group members in position order), with the latest sample when there is one
            var sigs = rw1["signals"]!.AsArray();
            Assert.Equal(new[] { "RW1A_flow_pv", "RW1B_flow_pv" }, sigs.Select(x => x!["signal"]!.GetValue<string>()));
            Assert.Equal("m3/h", sigs[0]!["unit"]!.GetValue<string>());
            Assert.Equal(15604, sigs[0]!["last"]!["value"]!.GetValue<double>());
            Assert.Equal("FSNL", sigs[1]!["last"]!["phase"]!.GetValue<string>());
            var quiet = index.First(p => p!["code"]!.GetValue<string>() != "RW1_flow")!;
            Assert.NotEmpty(quiet["signals"]!.AsArray());
            Assert.All(quiet["signals"]!.AsArray(), x => Assert.Null(x!["last"]));
            Assert.Equal(404, Call("GET", "/api/cb/monitor/NOPE").Status);
        }
    }
}
