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
    // A param's ruleset is optional: without one (or when no rule matches) the param's default_then is the verdict,
    // i.e. the detector result as is ("RW1A_flow มีการเปลี่ยนแปลง (-)"). Rules / SP = thresholds people add later.
    public sealed class CbOptionalRulesetTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 23, 13, 56, 0, Th);
        private const string ChangedThen =
            "{\"status\":\"changed\",\"severity\":\"{severity_by_dir}\",\"cause\":\"{param} มีการเปลี่ยนแปลง ({dir})\",\"case\":\"none\"}";

        private readonly string _db = Path.Combine(Path.GetTempPath(), "cb_optrs_" + Guid.NewGuid().ToString("N") + ".db");
        private readonly string _cfgDir = Path.Combine(AppContext.BaseDirectory, "config");
        private readonly string _sample;
        private DateTimeOffset _now = T0;

        public CbOptionalRulesetTests() => _sample = File.ReadAllText(Path.Combine(_cfgDir, "cb_config.json"));

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        private static CbRule R(int ord, string code, string when, string then)
            => new(ord, ord, code, JsonNode.Parse(when)!.AsObject(), JsonNode.Parse(then)!.AsObject());

        /// <summary>Sample config + equipment params RW1A_flow / RW1B_flow with no ruleset (+ default_then unless told not to).</summary>
        private string WithSelfParams(bool defaultThen = true, string? ruleset = null)
        {
            var root = JsonNode.Parse(_sample)!.AsObject();
            foreach (var line in new[] { "A", "B" })
            {
                var p = new JsonObject
                {
                    ["code"] = $"RW1{line}_flow", ["scope"] = "equipment", ["pv_signal"] = $"RW1{line}_flow_pv",
                    ["equipment"] = $"RW1_LINE_{line}", ["detector"] = "FIFO2_STD", ["sink"] = "LOG_ONLY",
                    ["severity"] = JsonNode.Parse("{\"by_dir\":{\"+\":\"warning\",\"-\":\"critical\"}}"),
                    ["settle"] = JsonNode.Parse("{\"settle_sec\":0}"), ["merge_sec"] = 120, ["enabled"] = true,
                };
                if (ruleset != null) p["ruleset"] = ruleset;
                if (defaultThen) p["default_then"] = JsonNode.Parse(ChangedThen);
                root["params"]!.AsArray().Add(p);
            }
            return root.ToJsonString();
        }

        // ---------------------------------------------------------------- rule engine

        [Fact]
        public void Default_Then_Is_Used_Only_When_No_Rule_Matches()
        {
            var dt = JsonNode.Parse(ChangedThen)!.AsObject();
            var ctx = new Dictionary<string, string?> { ["param"] = "RW1A_flow", ["dir"] = "-", ["severity_by_dir"] = "critical" };
            var facts = new Dictionary<string, object?> { ["sp_changed"] = false };

            var none = CbRuleEngine.Evaluate(Array.Empty<CbRule>(), dt, facts, ctx);
            Assert.Equal((null, "changed", "critical", "RW1A_flow มีการเปลี่ยนแปลง (-)", "none", false),
                (none.RuleCode, none.Status, none.Severity, none.Cause, none.CaseAction, none.Retry));

            var rules = new[] { R(1, "X", "{\"sp_changed\":true}", "{\"status\":\"rule\",\"case\":\"open\"}") };
            Assert.Equal("changed", CbRuleEngine.Evaluate(rules, dt, facts, ctx).Status);   // rule does not hold → default
            facts["sp_changed"] = true;
            Assert.Equal(("X", "rule"), (CbRuleEngine.Evaluate(rules, dt, facts, ctx).RuleCode, CbRuleEngine.Evaluate(rules, dt, facts, ctx).Status));

            Assert.Equal(CbRuleEngine.UnmatchedStatus, CbRuleEngine.Evaluate(Array.Empty<CbRule>(), null, facts, ctx).Status);
        }

        // ---------------------------------------------------------------- registry

        [Fact]
        public void Param_Without_Ruleset_Imports_And_Round_Trips()
        {
            var reg = new CbRegistryStore(_db, _cfgDir);
            var r = reg.Import(WithSelfParams(), false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));

            var p = reg.Load().Params.Single(x => x.Code == "RW1A_flow");
            Assert.Null(p.RulesetId);
            Assert.Contains("มีการเปลี่ยนแปลง", p.DefaultThenJson);

            var exported = JsonNode.Parse(reg.ExportJson())!["params"]!.AsArray().Single(x => x!["code"]!.GetValue<string>() == "RW1A_flow")!;
            Assert.Null(exported["ruleset"]);
            Assert.Equal("changed", exported["default_then"]!["status"]!.GetValue<string>());
            Assert.True(reg.Import(reg.ExportJson(), false).Ok); // export → import again unchanged
        }

        [Fact]
        public void Param_Without_Ruleset_And_Without_Default_Then_Is_Rejected()
        {
            var r = new CbRegistryStore(_db, _cfgDir).Import(WithSelfParams(defaultThen: false), false);
            Assert.False(r.Ok);
            Assert.Contains(r.Errors, e => e.Path.EndsWith(".default_then", StringComparison.Ordinal));
        }

        [Fact]
        public void Default_Then_Rejects_Retry()
        {
            var json = WithSelfParams().Replace("\"status\":\"changed\"", "\"retry\":true,\"status\":\"changed\"");
            Assert.False(new CbRegistryStore(_db, _cfgDir).Import(json, false).Ok);
        }

        // ---------------------------------------------------------------- checker end to end

        private sealed class Fake : HttpMessageHandler
        {
            public Func<HttpRequestMessage, (int, string)> Reply = _ => (404, "{}");
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct)
            {
                var (c, b) = Reply(r);
                return Task.FromResult(new HttpResponseMessage((HttpStatusCode)c) { Content = new StringContent(b, Encoding.UTF8, "application/json") });
            }
        }

        [Fact]
        public async Task Line_Without_Rules_Reports_The_Change_Immediately()
        {
            var reg = new CbRegistryStore(_db, _cfgDir);
            Assert.True(reg.Import(WithSelfParams(), false).Ok);
            var s = reg.Load();
            var rt = new CbRuntimeStore(_db, () => _now);
            rt.EnsureSchema();
            var ts = _now.ToOffset(Th).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            var fake = new Fake
            {
                Reply = r => r.RequestUri!.AbsolutePath.EndsWith("latest.php", StringComparison.Ordinal)
                    ? (200, "{\"tags\":[{\"short\":\"RW_2FT01A_AI01\",\"status\":\"active\",\"q\":192,\"silent\":false,\"last_ts\":\"" + ts + "\",\"value\":3.6}]}")
                    : (404, "{}"),
            };
            var ctx = new CbSourceContext { Http = new HttpClient(fake), Now = () => _now, Delay = (_, _) => Task.CompletedTask };
            var chk = new CbChecker(s, new CbInputBox(s, ctx), rt, () => _now);

            var (_, ev, _) = await chk.IngestAsync("RW1A_flow", "RW1A_flow_pv", new DetectorTrigger('-', T0, 15660, 12960, -50, 230), default);
            var created = rt.GetEvent(ev)!;
            Assert.Null(created.RulesetId);
            Assert.Null(created.RulesetVersion);
            Assert.Equal(T0, created.CheckDue);   // settle_sec 0

            await chk.CheckDueAsync(default);     // same minute, no SP read, no rule
            var e = rt.GetEvent(ev)!;
            Assert.Equal(("changed", "critical", "RW1A_flow มีการเปลี่ยนแปลง (-)", "none"), (e.Status, e.Severity, e.Cause, e.CaseAction));
            Assert.Null(e.RuleId);
            var f = JsonNode.Parse(e.FactsJson!)!.AsObject();
            Assert.Null(f["ruleset"]);
            Assert.Equal(12960, f["pv_now"]!.GetValue<double>(), 6);
        }

        // ---------------------------------------------------------------- migration of an existing data.db

        [Fact]
        public void Old_Not_Null_Ruleset_Columns_Are_Migrated_And_Rows_Kept()
        {
            // the schema as deployed before ruleset became optional (a checkout may have CRLF in the verbatim DDL)
            var oldReg = CbRegistryStore.Ddl.Replace("\r\n", "\n")
                .Replace("  ruleset_id          INTEGER REFERENCES cb_ruleset(id),", "  ruleset_id          INTEGER NOT NULL REFERENCES cb_ruleset(id),")
                .Replace("  default_then_json   TEXT,\n", "");
            var oldRt = CbRuntimeStore.Ddl.Replace("\r\n", "\n")
                .Replace("  ruleset_id      INTEGER REFERENCES cb_ruleset(id),\n  ruleset_version INTEGER,",
                         "  ruleset_id      INTEGER NOT NULL REFERENCES cb_ruleset(id),\n  ruleset_version INTEGER NOT NULL,");
            Assert.NotEqual(CbRegistryStore.Ddl.Replace("\r\n", "\n"), oldReg);
            Assert.NotEqual(CbRuntimeStore.Ddl.Replace("\r\n", "\n"), oldRt);

            using (var c = Conn())
            {
                Exec(c, oldReg + oldRt);
                Exec(c, @"
INSERT INTO cb_slot_type(id, code, kind, schema_file) VALUES (1, 'aq2_latest', 'value', 'x'), (2, 'fifo2', 'detector', 'x'), (3, 'log_only', 'sink', 'x');
INSERT INTO cb_source(id, code, slot_type_id, params_json) VALUES (1, 'SRC', 1, '{}');
INSERT INTO cb_equipment(id, code, name, kind) VALUES (1, 'LINE_A', 'A', 'line');
INSERT INTO cb_signal(id, code, equipment_id, source_id, role) VALUES (1, 'A_pv', 1, 1, 'pv');
INSERT INTO cb_detector(id, code, slot_type_id, params_json) VALUES (1, 'DET', 2, '{}');
INSERT INTO cb_ruleset(id, code, version) VALUES (7, 'RS', 3);
INSERT INTO cb_sink(id, code, slot_type_id, params_json) VALUES (1, 'SINK', 3, '{}');
INSERT INTO cb_param(id, code, scope, pv_signal_id, equipment_id, detector_id, ruleset_id, sink_id, merge_sec, enabled)
  VALUES (5, 'P', 'equipment', 1, 1, 1, 7, 1, 0, 1);
INSERT INTO ev_trigger(id, param_id, signal_id, equipment_id, detector_id, dir, t, before, at, z, sigma, created_at)
  VALUES (1, 5, 1, 1, 1, '-', 1, 10, 5, -4, 1, 1);
INSERT INTO ev_event(id, param_id, dir, t, ruleset_id, ruleset_version, created_at, updated_at) VALUES (9, 5, '-', 1, 7, 3, 1, 1);
INSERT INTO ev_event_trigger(event_id, trigger_id) VALUES (9, 1);
INSERT INTO ev_audit(ts, event_id, field, by) VALUES (1, 9, 'status', 'test');");
            }

            var rt = new CbRuntimeStore(_db, () => _now);
            rt.EnsureSchema();                 // migrates cb_param + ev_event
            rt.EnsureSchema();                 // idempotent

            using (var c = Conn())
            {
                Assert.False(NotNull(c, "cb_param", "ruleset_id"));
                Assert.False(NotNull(c, "ev_event", "ruleset_id"));
                Assert.False(NotNull(c, "ev_event", "ruleset_version"));
                Assert.Equal(7L, Scalar(c, "SELECT ruleset_id FROM cb_param WHERE id = 5"));
                Assert.Equal(1L, Scalar(c, "SELECT count(*) FROM pragma_table_info('cb_param') WHERE name = 'default_then_json'"));
                Assert.Equal(1L, Scalar(c, "SELECT count(*) FROM ev_audit WHERE event_id = 9"));
                Assert.Equal(1L, Scalar(c, "SELECT count(*) FROM sqlite_master WHERE name = 'ix_ev_event_param_t'")); // indexes back
                Assert.Equal(0L, Scalar(c, "SELECT count(*) FROM sqlite_master WHERE name LIKE '%__rebuild'"));
                Assert.Equal(0L, Scalar(c, "SELECT count(*) FROM pragma_foreign_key_check"));
                Assert.Throws<SqliteException>(() => Exec(c, "INSERT INTO ev_event(param_id, dir, t, created_at, updated_at) VALUES (999, '-', 1, 1, 1)")); // FK still on
            }
            var e = rt.GetEvent(9)!;
            Assert.Equal((7L, 3), (e.RulesetId!.Value, e.RulesetVersion!.Value));
            Assert.Null(new CbRegistryStore(_db, _cfgDir).Load().Params.Single().DefaultThenJson);
        }

        private SqliteConnection Conn()
        {
            var c = new SqliteConnection($"Data Source={_db};Foreign Keys=True;Pooling=False");
            c.Open();
            return c;
        }

        private static void Exec(SqliteConnection c, string sql)
        {
            using var cmd = c.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        private static object? Scalar(SqliteConnection c, string sql)
        {
            using var cmd = c.CreateCommand();
            cmd.CommandText = sql;
            return cmd.ExecuteScalar();
        }

        private static bool NotNull(SqliteConnection c, string table, string col)
            => Convert.ToInt64(Scalar(c, $"SELECT \"notnull\" FROM pragma_table_info('{table}') WHERE name = '{col}'"), CultureInfo.InvariantCulture) != 0;
    }
}
