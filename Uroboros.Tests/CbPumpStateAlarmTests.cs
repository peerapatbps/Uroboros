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
    // Pump on/off state from a group's active_on (was_active / is_active), rule then.title / playlist / hold_sec,
    // and the alarm_feed sink → CbAlarmBoard → alarm.eval payload. The rule texts here are test data, like the plant's.
    [Collection("CbAlarmBoard")]
    public sealed class CbPumpStateAlarmTests : IDisposable
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset T0 = new(2026, 11, 28, 13, 0, 0, Th);

        private const string Rules = @"[
 { ""ord"": 1, ""code"": ""STOPPED"", ""when"": { ""was_active"": true, ""is_active"": false }, ""enabled"": true,
   ""then"": { ""status"": ""stopped"", ""severity"": ""critical"", ""title"": ""{equipment_name} หยุดทำงาน"",
              ""playlist"": [""s_{group}_{position}"", ""s_pump_stopped""], ""case"": ""none"" } },
 { ""ord"": 2, ""code"": ""STROKE"", ""when"": { ""was_active"": true, ""is_active"": true }, ""enabled"": true,
   ""then"": { ""status"": ""stroke_changed"", ""severity"": ""warning"", ""title"": ""{equipment_name} มีการเปลี่ยนแปลง % stroke"",
              ""playlist"": [""s_{group}_{position}"", ""s_stroke_changed""], ""case"": ""none"" } },
 { ""ord"": 3, ""code"": ""STARTED"", ""when"": { ""was_active"": false, ""is_active"": true }, ""enabled"": true,
   ""then"": { ""status"": ""started"", ""severity"": ""info"", ""title"": ""{equipment_name} เริ่มทำงาน"", ""hold_sec"": 60,
              ""playlist"": [""s_{group}_{position}"", ""s_pump_started""], ""case"": ""none"" } }
]";

        private readonly string _db = Path.Combine(Path.GetTempPath(), "cb_pump_" + Guid.NewGuid().ToString("N") + ".db");
        private readonly string _cfgDir = Path.Combine(AppContext.BaseDirectory, "config");
        private readonly string _sample;
        private DateTimeOffset _now = T0;
        private double _pvA = 0;

        public CbPumpStateAlarmTests()
        {
            _sample = File.ReadAllText(Path.Combine(_cfgDir, "cb_config.json"));
            CbAlarmBoard.Clear();
        }

        public void Dispose()
        {
            CbAlarmBoard.Clear();
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        /// <summary>Sample config: CHEM_DOSE_1 gets active_on 1, a PUMP ruleset and one equipment param per pump → ALARM_FEED.</summary>
        private string Config(bool secondGroup = false)
        {
            var root = JsonNode.Parse(_sample)!.AsObject();
            var grp = root["groups"]!.AsArray().Single(g => g!["code"]!.GetValue<string>() == "CHEM_DOSE_1")!;
            grp["active_on"] = 1;
            if (secondGroup)
                root["groups"]!.AsArray().Add(JsonNode.Parse(@"{ ""code"": ""OTHER"", ""kind"": ""redundant"", ""aggregate"": ""sum"", ""active_on"": 5,
                    ""swap_window_sec"": 0, ""members"": [ { ""position"": ""X"", ""equipment"": ""CHEM_P1A"" } ] }"));
            root["rulesets"]!.AsArray().Add(new JsonObject { ["code"] = "PUMP", ["version"] = 1, ["rules"] = JsonNode.Parse(Rules) });
            foreach (var x in new[] { "A", "B", "C" })
                root["params"]!.AsArray().Add(new JsonObject
                {
                    ["code"] = $"P1{x}_stroke", ["scope"] = "equipment", ["pv_signal"] = $"CHEM_P1{x}_valve",
                    ["equipment"] = $"CHEM_P1{x}", ["detector"] = "FIFO2_STD", ["ruleset"] = "PUMP", ["sink"] = "ALARM_FEED",
                    ["default_then"] = JsonNode.Parse("{\"status\":\"no_alarm\",\"severity\":\"info\",\"case\":\"none\"}"),
                    ["settle"] = JsonNode.Parse("{\"settle_sec\":0}"), ["merge_sec"] = 60, ["enabled"] = true,
                });
            return root.ToJsonString();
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

        private (CbChecker Chk, CbRuntimeStore Rt) Build(bool secondGroup = false)
        {
            var reg = new CbRegistryStore(_db, _cfgDir);
            var r = reg.Import(Config(secondGroup), false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));
            var s = reg.Load();
            var rt = new CbRuntimeStore(_db, () => _now);
            rt.EnsureSchema();
            var fake = new Fake
            {
                Reply = req =>
                {
                    if (!req.RequestUri!.AbsolutePath.EndsWith("latest.php", StringComparison.Ordinal)) return (404, "{}");
                    var ts = _now.ToOffset(Th).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
                    return (200, "{\"tags\":[{\"short\":\"TBD_CHEM_P1A_VALVE\",\"status\":\"active\",\"q\":192,\"silent\":false,\"last_ts\":\"" + ts
                                 + "\",\"value\":" + _pvA.ToString(CultureInfo.InvariantCulture) + "}]}");
                },
            };
            var ctx = new CbSourceContext { Http = new HttpClient(fake), Now = () => _now, Delay = (_, _) => Task.CompletedTask };
            return (new CbChecker(s, new CbInputBox(s, ctx), rt, () => _now), rt);
        }

        private static async Task<CheckOutcome> Judge(CbChecker chk, double before, double at)
        {
            await chk.IngestAsync("P1A_stroke", "CHEM_P1A_valve", new DetectorTrigger(at < before ? '-' : '+', T0, before, at, -9, 1), default);
            return Assert.Single(await chk.CheckDueAsync(default));
        }

        [Theory]
        [InlineData(40, 0, "STOPPED", "critical", "หยุดทำงาน", "s_pump_stopped")]
        [InlineData(40, 30, "STROKE", "warning", "มีการเปลี่ยนแปลง % stroke", "s_stroke_changed")]
        [InlineData(0, 25, "STARTED", "info", "เริ่มทำงาน", "s_pump_started")]
        public async Task Pump_State_Picks_The_Rule_And_Fills_Title_And_Playlist(double before, double now, string rule, string sev,
                                                                                 string text, string clip)
        {
            _pvA = now;
            var (chk, rt) = Build();
            var o = await Judge(chk, before, now);

            Assert.Equal(rule, o.Verdict!.RuleCode);
            Assert.Equal(sev, o.Verdict.Severity);
            Assert.Equal("ปั๊มจ่ายสารเคมี A (ตัวอย่าง) " + text, o.Verdict.Title);
            Assert.Equal(new[] { "s_chem_dose_1_a", clip }, o.Verdict.Playlist);   // {group}_{position} lower-cased
            Assert.True(o.Verdict.Announces);

            var f = JsonNode.Parse(rt.GetEvent(o.EventId)!.FactsJson!)!.AsObject();
            Assert.Equal(before >= 1, f["was_active"]!.GetValue<bool>());
            Assert.Equal(now >= 1, f["is_active"]!.GetValue<bool>());
            Assert.Equal(o.Verdict.Title, f["title"]!.GetValue<string>());
        }

        [Theory]
        [InlineData(0, "STOPPED", "s_pump_stopped")]     // pump really idle (0): a fake 0 still says "stopped"
        [InlineData(25, "STROKE", "s_stroke_changed")]   // fake above active_on: "stroke changed", never "started"
        public async Task Test_Mode_Ignores_The_Real_Pump_State_And_Judges_The_Injected_Value(double fake, string rule, string clip)
        {
            CbTestOverlay.Reset();
            try
            {
                _pvA = 0.3;                                    // real PV: idle, would be default_then
                var (chk, rt) = Build();
                CbTestOverlay.Set("CHEM_P1A_valve", fake, 15, null, _now);
                var (_, ev, _) = await chk.IngestAsync("P1A_stroke", "CHEM_P1A_valve", new DetectorTrigger('-', T0, 0.3, fake, -9, 1), default);
                CbTestOverlay.MarkEvent(ev, _now);
                var o = Assert.Single(await chk.CheckDueAsync(default));
                Assert.Equal(rule, o.Verdict!.RuleCode);
                Assert.Equal(clip, o.Verdict.Playlist![1]);
                var e = rt.GetEvent(ev)!;
                Assert.Equal(fake, e.Pv);                       // judged on the injected value, not AQ2
                Assert.True(JsonNode.Parse(e.FactsJson!)!["test_mode"]!.GetValue<bool>());
            }
            finally { CbTestOverlay.Reset(); }
        }

        [Fact]
        public async Task Real_Event_Still_Uses_The_Real_State()
        {
            CbTestOverlay.Reset();
            _pvA = 0;
            var (chk, _) = Build();
            var o = await Judge(chk, 0.3, 0);                  // idle → idle, no fake: no alarm
            Assert.False(o.Verdict!.Announces);
        }

        [Fact]
        public async Task Idle_Pump_Noise_Is_Default_Then_Without_Alarm()
        {
            _pvA = 0.4;
            var (chk, _) = Build();
            var o = await Judge(chk, 0, 0.4);
            Assert.Null(o.Verdict!.RuleCode);
            Assert.Equal("no_alarm", o.Verdict.Status);
            Assert.False(o.Verdict.Announces);
        }

        [Fact]
        public async Task Equipment_In_Two_Active_Groups_Gets_No_State_And_Says_Why()
        {
            _pvA = 0;
            var (chk, rt) = Build(secondGroup: true);
            var o = await Judge(chk, 40, 0);
            Assert.Null(o.Verdict!.RuleCode);
            var f = JsonNode.Parse(rt.GetEvent(o.EventId)!.FactsJson!)!.AsObject();
            Assert.Null(f["was_active"]);
            Assert.Contains("2 groups with active_on", f["input_errors"]!.ToJsonString());
        }

        [Fact]
        public void Alarm_Feed_Sink_Raises_Replaces_And_Expires_Per_Param()
        {
            var clock = T0;
            var sink = (AlarmFeedSink)AlarmFeedSink.FromParams(JsonDocument.Parse("{\"zone\":\"CHEM\",\"hold_sec\":900,\"repeat\":2}").RootElement);
            var timed = new AlarmFeedSink(sink.Zone, sink.HoldSec, sink.Repeat, () => clock);
            var log = new NullLog();

            CbVerdict V(string title, string sev, int? hold = null)
                => new(1, "R", false, "s", null, null, sev, "none", Array.Empty<string>(), title, new[] { "s_a", "s_b" }, hold);
            CbSinkMessage M(long ev, CbVerdict? v, string kind = "verdict")
                => new(kind, "P1A_stroke", T0, "s", v?.Severity, "R", null, null, ev, null, "text", v, 12.5, "%");

            timed.Emit(M(1, V("x", "info"), kind: "trigger"), log);                         // only verdicts
            timed.Emit(M(2, new CbVerdict(1, "R", false, "s", null, null, "info", "none", Array.Empty<string>())), log); // nothing to say
            Assert.Empty(CbAlarmBoard.Active(clock));

            timed.Emit(M(3, V("ปั๊ม A มีการเปลี่ยนแปลง", "warning")), log);
            var a = Assert.Single(CbAlarmBoard.Active(clock));
            Assert.Equal(("cb:P1A_stroke:3", "cb", true, "warning", "CHEM", "warning", 2, 900, 12.5, "%"),
                (a.AlarmId, a.Kind, a.Active, a.Severity, a.Zone, a.Horn, a.Repeat, a.TtlSec, a.Value, a.Unit));
            Assert.Equal(new[] { "s_a", "s_b" }, a.Playlist);
            Assert.Equal("2026-11-28T13:00:00+07:00", a.Since);

            clock = T0.AddMinutes(5);
            timed.Emit(M(4, V("ปั๊ม A หยุดทำงาน", "critical", hold: 60)), log);           // same param → replaced, new id
            a = Assert.Single(CbAlarmBoard.Active(clock));
            Assert.Equal(("cb:P1A_stroke:4", "critical", 60), (a.AlarmId, a.Severity, a.TtlSec));
            Assert.Equal(40, Assert.Single(CbAlarmBoard.Active(clock.AddSeconds(20))).TtlSec);

            var v = CbAlarmBoard.Version;
            Assert.Empty(CbAlarmBoard.Active(clock.AddSeconds(60)));                        // hold over → cleared
            Assert.NotEqual(v, CbAlarmBoard.Version);
        }

        [Fact]
        public void Board_Items_Go_Into_The_Alarm_Payload_As_Json()
        {
            new AlarmFeedSink("", 900, 2, () => T0).Emit(new CbSinkMessage("verdict", "P1A_stroke", T0, "s", "critical", "R", null, null, 7, null, "t",
                new CbVerdict(1, "R", false, "s", null, null, "critical", "none", Array.Empty<string>(), "ปั๊มแพ็ค A หยุดทำงาน",
                    new[] { "s_cds1_pacl_a", "s_pump_stopped" }), double.NaN, "%"), new NullLog());

            var json = AlarmPublisher.BuildPayload(AlarmMode.SYNC, CbAlarmBoard.Active(T0), T0);
            var a = JsonNode.Parse(json)!["alarms"]!.AsArray().Single()!;
            Assert.Equal("ปั๊มแพ็ค A หยุดทำงาน", a["title"]!.GetValue<string>());
            Assert.Equal("ปั๊มแพ็ค A หยุดทำงาน", a["fallback_text"]!.GetValue<string>());
            Assert.Equal("s_cds1_pacl_a", a["playlist"]![0]!.GetValue<string>());
            Assert.Equal(0, a["value"]!.GetValue<double>());   // NaN PV must not break the payload
        }

        [Fact]
        public void Schema_Rejects_A_Non_String_Playlist_Entry()
        {
            var bad = Config().Replace("\"s_pump_stopped\"", "5");
            Assert.False(new CbRegistryStore(_db, _cfgDir).Import(bad, false).Ok);
        }

        [Fact]
        public void Test_Event_Alarm_Says_It_Is_A_Test_And_Leaves_When_The_Fake_Is_Cleared()
        {
            CbTestOverlay.Reset();
            try
            {
                var v = new CbVerdict(1, "STOPPED", false, "stopped", null, null, "critical", "none", Array.Empty<string>(),
                    "ปั๊มแพ็ค A หยุดทำงาน", new[] { "s_cds1_pacl_a", "s_pump_stopped" });
                var sink = new AlarmFeedSink("", 900, 2, () => T0);
                sink.Emit(new CbSinkMessage("verdict", "P1A_stroke", T0, "stopped", "critical", "STOPPED", null, null, 9, null, "t", v, 0, "%", Test: true), new NullLog());
                sink.Emit(new CbSinkMessage("verdict", "P1B_stroke", T0, "stopped", "critical", "STOPPED", null, null, 10, null, "t", v, 0, "%"), new NullLog());

                var test = CbAlarmBoard.Active(T0).Single(a => a.AlarmId == "cb:P1A_stroke:9");
                Assert.True(test.Test);
                Assert.Equal("[ทดสอบ] ปั๊มแพ็ค A หยุดทำงาน", test.Title);
                Assert.Equal(new[] { "s_test_notice", "s_cds1_pacl_a", "s_pump_stopped", "s_test_end" }, test.Playlist);
                Assert.Null(CbAlarmBoard.Active(T0).Single(a => a.AlarmId == "cb:P1B_stroke:10").Test);

                CbTestOverlay.Set("SIG", 1, 5, null, T0);
                Assert.Equal(1, CbTestOverlay.Clear("SIG"));
                Assert.Equal("cb:P1B_stroke:10", Assert.Single(CbAlarmBoard.Active(T0)).AlarmId);   // only the test alarm left
                Assert.Equal(new[] { "SIG" }, CbTestOverlay.TakeReleased());
                Assert.Empty(CbTestOverlay.TakeReleased());
            }
            finally { CbTestOverlay.Reset(); }
        }

        [Fact]
        public void Test_Api_Lists_Watched_Signals_Injects_And_Clears()
        {
            CbTestOverlay.Reset();
            try
            {
                var reg = new CbRegistryStore(_db, _cfgDir);
                Assert.True(reg.Import(Config(), false).Ok);
                var rt = new CbRuntimeStore(_db, () => _now);
                rt.EnsureSchema();
                var api = new CbApi(reg, rt, new CbMonitorBoard());
                JsonNode Call(string m, string path, string? body = null, Dictionary<string, string>? q = null, int status = 200)
                {
                    var r = api.Handle(m, path, q ?? new Dictionary<string, string>(), body);
                    Assert.True(r.Status == status, r.Body);
                    return JsonNode.Parse(r.Body)!;
                }

                var list = Call("GET", "/api/cb/test/signal");
                var a = list["signals"]!.AsArray().Single(x => x!["signal"]!.GetValue<string>() == "CHEM_P1A_valve")!;
                Assert.Equal("CHEM_DOSE_1", a["group"]!["code"]!.GetValue<string>());
                var p = a["params"]!.AsArray().Single(x => x!["code"]!.GetValue<string>() == "P1A_stroke")!;
                Assert.Equal(("PUMP", "alarm_feed", 2), (p["ruleset"]!.GetValue<string>(), p["sink_type"]!.GetValue<string>(), p["for_polls"]!.GetValue<int>()));

                Call("POST", "/api/cb/test/signal", "{\"signal\":\"NOPE\",\"value\":1}", status: 404);
                Call("POST", "/api/cb/test/signal", "{\"signal\":\"CHEM_P1A_valve\",\"value\":\"x\"}", status: 400);
                var inj = Call("POST", "/api/cb/test/signal", "{\"signal\":\"CHEM_P1A_valve\",\"value\":0,\"ttl_min\":5}");
                Assert.Equal("P1A_stroke", inj["params"]![0]!.GetValue<string>());
                Assert.Equal(0, Call("GET", "/api/cb/test/signal")["items"]![0]!["value"]!.GetValue<double>());
                Assert.Equal(1, Call("DELETE", "/api/cb/test/signal", q: new() { ["signal"] = "CHEM_P1A_valve" })["removed"]!.GetValue<int>());
                Assert.Empty(Call("GET", "/api/cb/test/signal")["items"]!.AsArray());
            }
            finally { CbTestOverlay.Reset(); }
        }

        private sealed class NullLog : ILogger
        {
            public void Info(string msg) { }
            public void Warn(string msg) { }
            public void Error(Exception ex, string msg) { }
        }
    }
}
