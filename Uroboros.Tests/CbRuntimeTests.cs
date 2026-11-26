#nullable enable
using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

namespace Uroboros.Tests
{
    public sealed class CbRuntimeTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 26, 13, 56, 0, Th);

        private readonly string _db;
        private readonly string _sample;
        private readonly CbRegistryStore _reg;
        private readonly CbRuntimeStore _rt;
        private readonly CbRegistrySnapshot _s;
        private DateTimeOffset _now = T0;

        public CbRuntimeTests()
        {
            _db = Path.Combine(Path.GetTempPath(), "cb_rt_" + Guid.NewGuid().ToString("N") + ".db");
            var cfg = Path.Combine(AppContext.BaseDirectory, "config");
            _sample = File.ReadAllText(Path.Combine(cfg, "cb_config.json"));
            _reg = new CbRegistryStore(_db, cfg);
            var r = _reg.Import(_sample, false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));
            _rt = new CbRuntimeStore(_db, () => _now);
            _rt.EnsureSchema();
            _s = _reg.Load();
        }

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        private long Param(string code) => _s.Params.Single(p => p.Code == code).Id;
        private long Signal(string code) => _s.Signals.Single(p => p.Code == code).Id;
        private long Equip(string code) => _s.Equipment.Single(p => p.Code == code).Id;
        private long Group(string code) => _s.Groups.Single(p => p.Code == code).Id;
        private long Det => _s.Detectors.Single(d => d.Code == "FIFO2_STD").Id;
        private long Rule(string ruleset, string code)
            => _s.Rules.Single(r => r.Code == code && r.RulesetId == _s.Rulesets.Single(x => x.Code == ruleset).Id).Id;

        private long Trig(string param, string signal, string? equip, char dir, DateTimeOffset t, double before = 15600, double at = 1260)
            => _rt.AddTrigger(new NewTrigger(Param(param), Signal(signal), equip is null ? null : Equip(equip), Det,
                new DetectorTrigger(dir, t, before, at, dir == '+' ? 4.2 : -4.2, 230)));

        private SqliteConnection Raw()
        {
            var c = new SqliteConnection($"Data Source={_db};Foreign Keys=True;Pooling=False");
            c.Open();
            return c;
        }

        private static void Sql(SqliteConnection c, string sql)
        {
            using var cmd = c.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        // ---------------------------------------------------------------- trigger

        [Fact]
        public void Trigger_Is_Append_Only()
        {
            var id = Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0);
            using var c = Raw();
            var up = Assert.Throws<SqliteException>(() => Sql(c, $"UPDATE ev_trigger SET at = 0 WHERE id = {id}"));
            Assert.Contains("append-only", up.Message);
            var del = Assert.Throws<SqliteException>(() => Sql(c, $"DELETE FROM ev_trigger WHERE id = {id}"));
            Assert.Contains("append-only", del.Message);
            Assert.Throws<SqliteException>(() => Sql(c,
                "INSERT INTO ev_trigger(param_id, signal_id, detector_id, dir, t, before, at, z, sigma, created_at) VALUES (99999, 1, 1, '+', 0, 0, 0, 0, 0, 0)"));
        }

        // ---------------------------------------------------------------- event lifecycle

        [Fact]
        public void Event_Merges_Line_Triggers_Snapshots_Ruleset_And_Stays_Pending()
        {
            var a = Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0);
            var b = Trig("RW1_flow", "RW1B_flow_pv", "RW1_LINE_B", '-', T0.AddMinutes(1));
            var ev = _rt.CreateEvent(new NewEvent(Param("RW1_flow"), '-', T0, new[] { a }, CheckDue: T0.AddMinutes(5), SpBefore: 31000));
            _rt.Run(u => u.AttachTrigger(ev, b));

            var e = _rt.GetEvent(ev)!;
            Assert.Equal(Group("RW1_LINES"), e.GroupId);
            Assert.Equal(_s.Rulesets.Single(r => r.Code == "DEFAULT").Id, e.RulesetId);
            Assert.Equal(1, e.RulesetVersion);
            Assert.Null(e.Status);
            Assert.Null(e.CheckResult);
            Assert.Null(e.Cause);
            Assert.Null(e.Severity);
            Assert.Equal(T0, e.T);
            Assert.Equal(new[] { a, b }, _rt.TriggersOf(ev).Select(t => t.Id));
            Assert.Equal(new[] { "RW1A_flow_pv", "RW1B_flow_pv" },
                _rt.TriggersOf(ev).Select(t => _s.Signals.Single(x => x.Id == t.SignalId).Code));

            // a trigger belongs to exactly one event
            var ev2 = _rt.CreateEvent(new NewEvent(Param("RW1_flow"), '-', T0.AddMinutes(2), new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0.AddMinutes(2)) }));
            Assert.Throws<SqliteException>(() => _rt.Run(u => u.AttachTrigger(ev2, a)));
        }

        [Fact]
        public void Due_Retry_And_Verdict_With_Audit_Under_Thai_Culture()
        {
            var prev = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo("th-TH");
                var ev = _rt.CreateEvent(new NewEvent(Param("RW1_flow"), '-', T0,
                    new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0) }, CheckDue: T0.AddMinutes(5)));

                Assert.Empty(_rt.DueEvents(T0.AddMinutes(4)));
                Assert.Equal(ev, _rt.DueEvents(T0.AddMinutes(5)).Single().Id);

                // C0: SP not there yet → retry later
                var tries = _rt.Run(u => u.Reschedule(ev, T0.AddMinutes(6)));
                Assert.Equal(1, tries);
                Assert.Empty(_rt.DueEvents(T0.AddMinutes(5)));

                _now = T0.AddMinutes(6);
                _rt.Run(u => u.ApplyVerdict(ev, new EventVerdict("mismatch", null, null, "critical", Rule("DEFAULT", "C4"),
                    FactsJson: "{\"sp_changed\":false,\"pv_on_sp\":false}", SpAfter: 31000, Pv: 18234.5, Tol: 690.25), "checker"));

                var e = _rt.GetEvent(ev)!;
                Assert.Equal("mismatch", e.Status);
                Assert.Equal("critical", e.Severity);
                Assert.Equal(Rule("DEFAULT", "C4"), e.RuleId);
                Assert.Null(e.CheckDue);
                Assert.Equal(1, e.CheckTries);
                Assert.Equal(T0.AddMinutes(6), e.UpdatedAt);
                Assert.Empty(_rt.DueEvents(T0.AddHours(1)));
                Assert.Single(_rt.ListEvents(new EventFilter(Status: "mismatch")));
                Assert.Empty(_rt.ListEvents(new EventFilter(Pending: true)));

                var audit = _rt.AuditOf(eventId: ev);
                Assert.Equal(new[] { "status", "severity", "rule_id", "facts_json", "sp_after", "pv", "tol" }, audit.Select(x => x.Field));
                Assert.Equal("18234.5", audit.Single(x => x.Field == "pv").New);   // invariant, not "18234,5" or Thai digits
                Assert.Equal("690.25", audit.Single(x => x.Field == "tol").New);
                Assert.All(audit, x => Assert.Equal("checker", x.By));

                // same verdict again → nothing changes, no new audit
                _rt.Run(u => u.ApplyVerdict(ev, new EventVerdict("mismatch", null, null, "critical", null), "checker"));
                Assert.Equal(audit.Count, _rt.AuditOf(eventId: ev).Count);
            }
            finally { CultureInfo.CurrentCulture = prev; }
        }

        [Fact]
        public void Ack_Once_With_Audit_And_Audit_Is_Append_Only()
        {
            var ev = _rt.CreateEvent(new NewEvent(Param("TPS_flow"), '+', T0, new[] { Trig("TPS_flow", "TPS_flow_pv", "TPS_MAIN", '+', T0) }));
            _now = T0.AddMinutes(3);
            Assert.True(_rt.Ack(ev, "op.somchai"));
            Assert.False(_rt.Ack(ev, "op.other"));
            var e = _rt.GetEvent(ev)!;
            Assert.Equal("op.somchai", e.AckBy);
            Assert.Equal(T0.AddMinutes(3), e.AckAt);
            Assert.Single(_rt.ListEvents(new EventFilter(Acked: true)));
            Assert.Throws<InvalidOperationException>(() => _rt.Ack(123456, "x"));

            var a = _rt.AuditOf(eventId: ev).Single();
            Assert.Equal(("ack_by", "op.somchai"), (a.Field, a.New));
            using var c = Raw();
            Assert.Contains("append-only", Assert.Throws<SqliteException>(() => Sql(c, "UPDATE ev_audit SET by = 'x'")).Message);
            Assert.Contains("append-only", Assert.Throws<SqliteException>(() => Sql(c, "DELETE FROM ev_audit")).Message);
        }

        // ---------------------------------------------------------------- case

        [Fact]
        public void Case_Open_Escalate_Close_Paired_Gives_Duration()
        {
            var p = Param("RW1_flow");
            var e1 = _rt.CreateEvent(new NewEvent(p, '-', T0, new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0) }));
            var caseId = _rt.Run(u => u.OpenCase(e1, "checker"));

            var e2 = _rt.CreateEvent(new NewEvent(p, '-', T0.AddMinutes(10), new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0.AddMinutes(10)) }));
            _rt.Run(u => u.AttachToCase(caseId, e2, "attach"));

            // only one open case per param (code and DB)
            var e3 = _rt.CreateEvent(new NewEvent(p, '+', T0.AddMinutes(36), new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '+', T0.AddMinutes(36)) }));
            Assert.Throws<InvalidOperationException>(() => _rt.Run(u => u.OpenCase(e3, "checker")));
            using (var c = Raw())
                Assert.Throws<SqliteException>(() => Sql(c,
                    $"INSERT INTO ev_case(scope, param_id, group_id, state, t_open, open_event_id) VALUES ('group', {p}, {Group("RW1_LINES")}, 'open', 0, {e3})"));

            _now = T0.AddHours(2); // close time comes from the closing event, not the clock
            var closed = _rt.Run(u => u.CloseCase(caseId, e3, "paired", "checker"));
            Assert.Equal("closed", closed.State);
            Assert.Equal("group", closed.Scope);
            Assert.Equal(Group("RW1_LINES"), closed.GroupId);
            Assert.Equal(T0.AddMinutes(36), closed.TClose);
            Assert.Equal(36 * 60, closed.DurationSec);
            Assert.Equal(e3, closed.CloseEventId);
            Assert.Equal(new[] { (e1, "open"), (e2, "attach"), (e3, "close") }, _rt.CaseEvents(caseId).Select(x => (x.EventId, x.Role)));
            Assert.All(new[] { e1, e2, e3 }, id => Assert.Equal(caseId, _rt.GetEvent(id)!.CaseId));
            Assert.Null(_rt.GetOpenCase(p));
            Assert.Single(_rt.ListCases("closed"));

            Assert.Throws<InvalidOperationException>(() => _rt.Run(u => u.CloseCase(caseId, null, "timeout", "x")));
            Assert.Throws<InvalidOperationException>(() => _rt.Run(u => u.AttachToCase(caseId, e2, "attach")));
            Assert.Equal(new[] { "state", "state", "close_reason" }, _rt.AuditOf(caseId: caseId).Select(a => a.Field));

            // the param can open a new case after the old one closed
            var e4 = _rt.CreateEvent(new NewEvent(p, '-', T0.AddHours(3), new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0.AddHours(3)) }));
            Assert.True(_rt.Run(u => u.OpenCase(e4, "checker")) > caseId);
        }

        [Fact]
        public void Group_Switchover_Records_Swap_Members_And_Operator_Close_Uses_Now()
        {
            var p = Param("CHEM_DOSE_1_valve");
            var tA = Trig("CHEM_DOSE_1_valve", "CHEM_P1A_valve", "CHEM_P1A", '-', T0);
            var ev = _rt.CreateEvent(new NewEvent(p, '-', T0, new[] { tA }));
            var caseId = _rt.Run(u => u.OpenCase(ev, "checker"));
            Assert.Equal("group", _rt.GetCase(caseId)!.Scope);

            var tC = Trig("CHEM_DOSE_1_valve", "CHEM_P1C_valve", "CHEM_P1C", '+', T0.AddMinutes(4));
            var back = _rt.CreateEvent(new NewEvent(p, '+', T0.AddMinutes(4), new[] { tC }));
            _rt.Run(u =>
            {
                u.AttachToCase(caseId, back, "swap_out", Equip("CHEM_P1A"));
                u.AttachToCase(caseId, back, "swap_in", Equip("CHEM_P1C"));
                u.CloseCase(caseId, back, "switchover", "checker");
            });
            var roles = _rt.CaseEvents(caseId);
            Assert.Contains(roles, r => r.Role == "swap_out" && r.EquipmentId == Equip("CHEM_P1A"));
            Assert.Contains(roles, r => r.Role == "swap_in" && r.EquipmentId == Equip("CHEM_P1C"));
            Assert.Equal(240, _rt.GetCase(caseId)!.DurationSec);

            // operator closes a case with no closing event → t_close = now
            var ev2 = _rt.CreateEvent(new NewEvent(p, '-', T0.AddHours(1), new[] { Trig("CHEM_DOSE_1_valve", "CHEM_P1B_valve", "CHEM_P1B", '-', T0.AddHours(1)) }));
            var c2 = _rt.Run(u => u.OpenCase(ev2, "checker"));
            _now = T0.AddHours(1).AddMinutes(30);
            var closed = _rt.Run(u => u.CloseCase(c2, null, "operator_closed", "op.somchai"));
            Assert.Equal(1800, closed.DurationSec);
            Assert.Throws<ArgumentException>(() => _rt.Run(u => u.CloseCase(c2, null, "because", "x")));
        }

        [Fact]
        public void Unit_Of_Work_Rolls_Back_On_Error()
        {
            var p = Param("TPS_flow");
            Assert.Throws<InvalidOperationException>(() => _rt.Run(u =>
            {
                var t = u.AddTrigger(new NewTrigger(p, Signal("TPS_flow_pv"), Equip("TPS_MAIN"), Det, new DetectorTrigger('+', T0, 1, 2, 3, 4)));
                var ev = u.CreateEvent(new NewEvent(p, '+', T0, new[] { t }));
                u.OpenCase(ev, "checker");
                throw new InvalidOperationException("checker crashed");
            }));
            Assert.Empty(_rt.ListEvents(new EventFilter()));
            Assert.Empty(_rt.ListCases());
            using var c = Raw();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*) FROM ev_trigger";
            Assert.Equal(0L, cmd.ExecuteScalar());
        }

        // ---------------------------------------------------------------- registry interaction

        private string Without(Action<JsonObject> f)
        {
            var root = JsonNode.Parse(_sample)!.AsObject();
            f(root);
            return root.ToJsonString();
        }

        private static void RemoveCode(JsonArray arr, string code)
        {
            for (var i = arr.Count - 1; i >= 0; i--)
                if (arr[i]!["code"]!.GetValue<string>() == code) arr.RemoveAt(i);
        }

        [Fact]
        public void Registry_Import_Refuses_To_Remove_Rows_The_Log_References()
        {
            var ev = _rt.CreateEvent(new NewEvent(Param("TPS_flow"), '+', T0, new[] { Trig("TPS_flow", "TPS_flow_pv", "TPS_MAIN", '+', T0) }));
            _rt.Run(u => u.ApplyVerdict(ev, new EventVerdict("mismatch", null, null, "warning", Rule("NO_SP", "C4")), "checker"));
            var before = _reg.ExportJson();

            var noTps = Without(root =>
            {
                RemoveCode(root["params"]!.AsArray(), "TPS_flow");
                RemoveCode(root["signals"]!.AsArray(), "TPS_flow_pv");
                RemoveCode(root["equipment"]!.AsArray(), "TPS_MAIN");
            });
            var r = _reg.Import(noTps, false);
            Assert.False(r.Ok);
            Assert.Contains(r.Errors, e => e.Path == "$.params" && e.Message.Contains("TPS_flow") && e.Message.Contains("ev_event.param_id"));
            Assert.Contains(r.Errors, e => e.Path == "$.signals" && e.Message.Contains("TPS_flow_pv") && e.Message.Contains("ev_trigger.signal_id"));
            Assert.Contains(r.Errors, e => e.Path == "$.equipment" && e.Message.Contains("TPS_MAIN"));
            Assert.Equal(before, _reg.ExportJson());

            var noC4 = Without(root =>
            {
                var rules = root["rulesets"]!.AsArray().Single(x => x!["code"]!.GetValue<string>() == "NO_SP")!["rules"]!.AsArray();
                RemoveCode(rules, "C4");
            });
            var r2 = _reg.Import(noC4, true);
            Assert.Contains(r2.Errors, e => e.Path == "$.rulesets" && e.Message.Contains("NO_SP/C4") && e.Message.Contains("ev_event.rule_id"));

            // a param with no log rows can still be removed
            var noChem = Without(root => RemoveCode(root["params"]!.AsArray(), "CHEM_DOSE_1_valve"));
            Assert.True(_reg.Import(noChem, false).Ok);
            Assert.Equal(ev, _rt.GetEvent(ev)!.Id); // log untouched, ids stable
        }

        [Fact]
        public void Event_Keeps_The_Ruleset_Version_It_Was_Judged_With()
        {
            var p = Param("RW1_flow");
            var old = _rt.CreateEvent(new NewEvent(p, '-', T0, new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0) }));

            var v2 = Without(root => root["rulesets"]!.AsArray().Single(x => x!["code"]!.GetValue<string>() == "DEFAULT")!["version"] = 2);
            Assert.True(_reg.Import(v2, false).Ok);
            var fresh = _rt.CreateEvent(new NewEvent(p, '-', T0.AddHours(1), new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0.AddHours(1)) }));

            Assert.Equal(1, _rt.GetEvent(old)!.RulesetVersion);
            Assert.Equal(2, _rt.GetEvent(fresh)!.RulesetVersion);
        }

        [Fact]
        public void EnsureSchema_Is_Idempotent_And_Filters_Work()
        {
            _rt.EnsureSchema();
            var tps = Param("TPS_flow");
            _rt.CreateEvent(new NewEvent(tps, '+', T0, new[] { Trig("TPS_flow", "TPS_flow_pv", "TPS_MAIN", '+', T0) }));
            _rt.CreateEvent(new NewEvent(Param("RW1_flow"), '-', T0.AddMinutes(1), new[] { Trig("RW1_flow", "RW1A_flow_pv", "RW1_LINE_A", '-', T0.AddMinutes(1)) }));
            Assert.Equal(2, _rt.ListEvents(new EventFilter()).Count);
            Assert.Single(_rt.ListEvents(new EventFilter(ParamId: tps)));
            Assert.Single(_rt.ListEvents(new EventFilter(GroupId: Group("RW1_LINES"))));
            Assert.Single(_rt.ListEvents(new EventFilter(Since: T0.AddSeconds(30))));
            Assert.Equal(T0.AddMinutes(1), _rt.ListEvents(new EventFilter())[0].T); // newest first
            Assert.Throws<ArgumentException>(() => _rt.CreateEvent(new NewEvent(tps, '+', T0, Array.Empty<long>())));
            Assert.Throws<InvalidOperationException>(() => _rt.CreateEvent(new NewEvent(999999, '+', T0, new long[] { 1 })));
        }
    }
}
