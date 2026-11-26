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
    public sealed class CbInputTests
    {
        private static readonly TimeSpan Th = TimeSpan.FromHours(7);
        private static readonly DateTimeOffset Now0 = new(2026, 11, 26, 6, 26, 0, Th);

        // ---------------------------------------------------------------- fakes

        private sealed class FakeHttp : HttpMessageHandler
        {
            public readonly List<(HttpMethod Method, string Url, string? Body)> Calls = new();
            public Func<HttpRequestMessage, (int Code, string Body)> Reply = _ => (404, "{\"error\":\"no route\"}");

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage req, CancellationToken ct)
            {
                var body = req.Content is null ? null : await req.Content.ReadAsStringAsync(ct);
                Calls.Add((req.Method, req.RequestUri!.AbsoluteUri, body)); // as sent on the wire (ToString() un-escapes)
                var (code, text) = Reply(req);
                return new HttpResponseMessage((HttpStatusCode)code) { Content = new StringContent(text, Encoding.UTF8, "application/json") };
            }
        }

        private sealed class Clock
        {
            public DateTimeOffset T = Now0;
        }

        private static (CbSourceContext Ctx, FakeHttp Http, Clock Clock) Ctx()
        {
            var http = new FakeHttp();
            var clock = new Clock();
            var ctx = new CbSourceContext
            {
                Http = new HttpClient(http),
                Now = () => clock.T,
                Delay = (_, _) => Task.CompletedTask,
            };
            return (ctx, http, clock);
        }

        private static JsonElement P(string json) => JsonDocument.Parse(json).RootElement.Clone();

        private static CbSignalRow Sig(string tag, double scale = 1, string code = "S")
            => new(1, code, null, 1, "pv", tag, null, scale, null);

        private const string LatestBody = @"{""now"":""2026-11-26 06:26:10"",""newest"":""2026-11-26 06:25:00"",""tags"":[
          {""short"":""RW_2FT01A_AI01"",""label"":""อัตราไหลน้ำดิบสาย A"",""station"":""RWS1"",""unit"":""m³/s"",""scale"":0.001,
           ""status"":""active"",""value"":4.354875,""raw"":4354.875,""q"":192,""last_ts"":""2026-11-26 06:25:00"",""silent"":false},
          {""short"":""STUCK_TAG"",""status"":""stuck"",""value"":1,""q"":192,""last_ts"":""2026-11-26 06:25:00"",""silent"":false},
          {""short"":""LOWQ"",""status"":""active"",""value"":1,""q"":0,""last_ts"":""2026-11-26 06:25:00"",""silent"":false},
          {""short"":""QUIET"",""status"":""active"",""value"":1,""q"":192,""last_ts"":""2026-11-26 04:00:00"",""silent"":true},
          {""short"":""2_7FT01_PV"",""status"":""active"",""value"":44162.328125,""q"":192,""last_ts"":""2026-11-26 06:25:00"",""silent"":false}
        ]}";

        private const string LatestParams = @"{""base_url"":""http://aq2.test/aquadat2/"",""path"":""api/latest.php"",""poll_sec"":60,
            ""utc_offset_min"":420,""accept_status"":[""active"",""idle""],""min_q"":192}";

        // ---------------------------------------------------------------- aq2_latest

        [Fact]
        public async Task Aq2Latest_Reads_Tag_With_Thai_Time_And_One_Call_Per_Poll()
        {
            var (ctx, http, clock) = Ctx();
            http.Reply = _ => (200, LatestBody);
            var src = new Aq2LatestSource("AQ2_LATEST", P(LatestParams), ctx);

            var a = await src.GetAsync(Sig("RW_2FT01A_AI01"), Now0, default);
            var b = await src.GetAsync(Sig("2_7FT01_PV"), Now0, default);
            Assert.Equal(4.354875, a!.Value);
            Assert.Equal(new DateTimeOffset(2026, 11, 26, 6, 25, 0, Th), a.T);
            Assert.Equal("active", a.Status);
            Assert.Equal(192, a.Quality);
            Assert.Equal(44162.328125, b!.Value);
            Assert.Single(http.Calls);
            Assert.Equal("http://aq2.test/aquadat2/api/latest.php", http.Calls[0].Url);

            clock.T = Now0.AddSeconds(59);
            await src.GetAsync(Sig("RW_2FT01A_AI01"), clock.T, default);
            Assert.Single(http.Calls);
            clock.T = Now0.AddSeconds(60);
            await src.GetAsync(Sig("RW_2FT01A_AI01"), clock.T, default);
            Assert.Equal(2, http.Calls.Count);
        }

        [Theory]
        [InlineData("STUCK_TAG", "status")]
        [InlineData("LOWQ", "q=")]
        [InlineData("QUIET", "silent")]
        [InlineData("NOT_THERE", "not in latest")]
        public async Task Aq2Latest_Rejects_By_Config_Filters(string tag, string why)
        {
            var (ctx, http, _) = Ctx();
            http.Reply = _ => (200, LatestBody);
            var src = new Aq2LatestSource("AQ2_LATEST", P(LatestParams), ctx);
            Assert.Null(await src.GetAsync(Sig(tag), Now0, default));
            Assert.Contains(why, src.LastError);
        }

        [Fact]
        public async Task Aq2Latest_Without_Filters_Accepts_Any_Status()
        {
            var (ctx, http, _) = Ctx();
            http.Reply = _ => (200, LatestBody);
            var src = new Aq2LatestSource("X", P(@"{""base_url"":""http://aq2.test"",""path"":""latest.php"",""poll_sec"":60}"), ctx);
            var p = await src.GetAsync(Sig("STUCK_TAG"), Now0, default);
            Assert.Equal("stuck", p!.Status);
            Assert.Equal(TimeSpan.Zero, p.T.Offset); // no utc_offset_min → UTC
        }

        [Fact]
        public async Task Aq2Latest_Error_Keeps_Last_Snapshot_And_Waits_PollSec()
        {
            var (ctx, http, clock) = Ctx();
            http.Reply = _ => (200, LatestBody);
            var src = new Aq2LatestSource("AQ2_LATEST", P(LatestParams), ctx);
            Assert.NotNull(await src.GetAsync(Sig("RW_2FT01A_AI01"), Now0, default));

            http.Reply = _ => (500, "{\"error\":\"db down\"}");
            clock.T = Now0.AddSeconds(61);
            var p = await src.GetAsync(Sig("RW_2FT01A_AI01"), clock.T, default);
            Assert.Equal(new DateTimeOffset(2026, 11, 26, 6, 25, 0, Th), p!.T); // old last_ts → detector sees no new point
            Assert.Contains("db down", src.LastError);
            Assert.Equal(2, http.Calls.Count);

            clock.T = Now0.AddSeconds(90);
            await src.GetAsync(Sig("RW_2FT01A_AI01"), clock.T, default);
            Assert.Equal(2, http.Calls.Count); // no retry storm inside poll_sec
        }

        // ---------------------------------------------------------------- aq2_series

        private const string SeriesParams = @"{""base_url"":""http://aq2.test/aquadat2/"",""path"":""api/series.php"",""seed_count"":30,
            ""range_hours"":6,""chunk_hours"":48,""expect_step"":""min"",""max_retries"":3,""utc_offset_min"":420}";

        private static string SeriesBody(DateTime from, int minutes, string step = "min", Func<int, string>? val = null)
        {
            var pts = Enumerable.Range(0, minutes).Select(i =>
                $"[\"{from.AddMinutes(i).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}\",{(val?.Invoke(i) ?? (100 + i).ToString(CultureInfo.InvariantCulture))}]");
            return $"{{\"tag\":\"T\",\"step\":\"{step}\",\"points\":[{string.Join(",", pts)}]}}";
        }

        private static Dictionary<string, string> Query(string url)
            => new Uri(url).Query.TrimStart('?').Split('&').Select(kv => kv.Split('='))
                .ToDictionary(a => a[0], a => Uri.UnescapeDataString(a[1]));

        [Fact]
        public async Task Aq2Series_Chunks_Long_Range_And_Encodes_Query_In_Plant_Time()
        {
            var (ctx, http, _) = Ctx();
            http.Reply = req =>
            {
                var q = Query(req.RequestUri!.ToString());
                var f = DateTime.ParseExact(q["from"], "yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
                return (200, SeriesBody(f, 3)); // 3 points per chunk; seam point repeated by next chunk start is fine
            };
            var src = new Aq2SeriesSource("AQ2_SERIES", P(SeriesParams), ctx);
            var from = new DateTimeOffset(2026, 11, 20, 0, 0, 0, Th);
            var pts = await src.GetSeriesAsync(Sig("RW 2FT01A&AI01"), from, from.AddHours(72), default);

            Assert.Equal(2, http.Calls.Count);
            var q0 = Query(http.Calls[0].Url);
            var q1 = Query(http.Calls[1].Url);
            Assert.Equal("RW 2FT01A&AI01", q0["tag"]);
            Assert.Equal("2026-11-20 00:00", q0["from"]);
            Assert.Equal("2026-11-22 00:00", q0["to"]);
            Assert.Equal("2026-11-22 00:00", q1["from"]);
            Assert.Equal("2026-11-23 00:00", q1["to"]);
            Assert.Contains("%20", http.Calls[0].Url);
            Assert.Equal(6, pts.Count);
            Assert.All(pts, p => Assert.Equal(Th, p.T.Offset));
            Assert.True(pts.Zip(pts.Skip(1)).All(x => x.First.T < x.Second.T));
        }

        [Fact]
        public async Task Aq2Series_Dedupes_Seam_And_Skips_Null_Values()
        {
            var (ctx, http, _) = Ctx();
            var body = @"{""step"":""min"",""points"":[[""2026-11-26 06:00:00"",1],[""2026-11-26 06:01:00"",null],
                         [""2026-11-26 06:02:00"",3],[""2026-11-26 06:02:00"",9],[""2026-11-26 06:01:30"",8]]}";
            http.Reply = _ => (200, body);
            var src = new Aq2SeriesSource("S", P(SeriesParams), ctx);
            var t = new DateTimeOffset(2026, 11, 26, 6, 0, 0, Th);
            var pts = await src.GetSeriesAsync(Sig("T"), t, t.AddMinutes(5), default);
            Assert.Equal(new[] { 1.0, 3.0 }, pts.Select(p => p.Value));
        }

        [Fact]
        public async Task Aq2Series_Rejects_Hourly_Step_When_Min_Expected()
        {
            var (ctx, http, _) = Ctx();
            http.Reply = _ => (200, SeriesBody(new DateTime(2026, 11, 26), 2, step: "hour"));
            var src = new Aq2SeriesSource("S", P(SeriesParams), ctx);
            await Assert.ThrowsAsync<InvalidDataException>(() => src.GetSeriesAsync(Sig("T"), Now0.AddHours(-1), Now0, default));
            Assert.Null(await src.GetAsync(Sig("T"), Now0, default));
            Assert.Contains("hour", src.LastError);
        }

        [Fact]
        public async Task Aq2Series_Retries_5xx_But_Not_404()
        {
            var (ctx, http, _) = Ctx();
            var n = 0;
            http.Reply = _ => ++n < 3 ? (500, "{\"error\":\"busy\"}") : (200, SeriesBody(new DateTime(2026, 11, 26, 6, 0, 0), 2));
            var src = new Aq2SeriesSource("S", P(SeriesParams), ctx);
            var pts = await src.GetSeriesAsync(Sig("T"), Now0.AddMinutes(-30), Now0, default);
            Assert.Equal(3, http.Calls.Count);
            Assert.Equal(2, pts.Count);

            var (ctx2, http2, _) = Ctx();
            http2.Reply = _ => (404, "{\"error\":\"unknown tag\"}");
            var src2 = new Aq2SeriesSource("S", P(SeriesParams), ctx2);
            var ex = await Assert.ThrowsAsync<HttpRequestException>(() => src2.GetSeriesAsync(Sig("NOPE"), Now0.AddMinutes(-30), Now0, default));
            Assert.Contains("unknown tag", ex.Message);
            Assert.Single(http2.Calls);
        }

        [Fact]
        public async Task Aq2Series_Seed_Is_Last_SeedCount_Points_Up_To_At()
        {
            var (ctx, http, _) = Ctx();
            var start = new DateTime(2026, 11, 26, 0, 26, 0);
            http.Reply = _ => (200, SeriesBody(start, 361)); // 00:26 … 06:26, one extra minute after 'at'
            var src = new Aq2SeriesSource("S", P(SeriesParams), ctx);
            var at = new DateTimeOffset(2026, 11, 26, 6, 25, 0, Th);
            var seed = await src.GetSeedAsync(Sig("T"), at, default);
            Assert.Equal(30, seed.Count);
            Assert.Equal(at, seed[^1].T);
            Assert.Equal(at.AddMinutes(-29), seed[0].T);
            var q = Query(http.Calls.Single().Url);
            Assert.Equal("2026-11-26 00:25", q["from"]);
            Assert.Equal("2026-11-26 06:26", q["to"]);
        }

        // ---------------------------------------------------------------- http

        [Fact]
        public async Task Http_Template_JsonPath_NumericString_And_Ts_Under_Thai_Culture()
        {
            var prev = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo("th-TH");
                var (ctx, http, clock) = Ctx();
                http.Reply = _ => (200, @"{""data"":{""items"":[{""sp"":""18500.5"",""at"":""2026-11-26 06:00:00""}]}}");
                var src = new HttpValueSource("SP", P(@"{""url"":""http://sp.test/api/sp?tag={tag}"",""json_path"":""$.data.items[0].sp"",
                    ""ts_json_path"":""$.data.items[0]['at']"",""poll_sec"":60,""utc_offset_min"":420}"), ctx);

                var p = await src.GetAsync(Sig("RW 1"), Now0, default);
                Assert.Equal(18500.5, p!.Value);
                Assert.Equal(new DateTimeOffset(2026, 11, 26, 6, 0, 0, Th), p.T);
                Assert.Equal("http://sp.test/api/sp?tag=RW%201", http.Calls[0].Url);

                await src.GetAsync(Sig("RW 1"), Now0, default);
                Assert.Single(http.Calls); // cached per tag within poll_sec
                await src.GetAsync(Sig("RW2"), Now0, default);
                Assert.Equal(2, http.Calls.Count);
            }
            finally { CultureInfo.CurrentCulture = prev; }
        }

        [Fact]
        public async Task Http_Post_Body_Escapes_Tag_And_Missing_Value_Is_Null()
        {
            var (ctx, http, clock) = Ctx();
            http.Reply = _ => (200, @"{""value"":null}");
            var src = new HttpValueSource("SP", P(@"{""url"":""http://sp.test/q"",""method"":""POST"",""json_path"":""$.value"",
                ""body_template"":""{\""tag\"":\""{tag}\""}"",""headers"":{""X-Key"":""abc""}}"), ctx);
            var p = await src.GetAsync(Sig("a\"b"), Now0, default);
            Assert.Null(p);
            Assert.Contains("not a number", src.LastError);
            Assert.Equal(HttpMethod.Post, http.Calls[0].Method);
            Assert.Equal("{\"tag\":\"a\\u0022b\"}", http.Calls[0].Body);
            Assert.Equal("a\"b", JsonDocument.Parse(http.Calls[0].Body!).RootElement.GetProperty("tag").GetString());
        }

        [Fact]
        public async Task Http_Without_Ts_Uses_Now_And_Error_Is_Reported()
        {
            var (ctx, http, clock) = Ctx();
            http.Reply = _ => (200, @"{""value"":12}");
            var src = new HttpValueSource("SP", P(@"{""url"":""http://sp.test/{tag}"",""json_path"":""$.value"",""poll_sec"":1}"), ctx);
            Assert.Equal(Now0, (await src.GetAsync(Sig("x"), Now0, default))!.T);

            http.Reply = _ => (503, "{\"error\":\"maintenance\"}");
            clock.T = Now0.AddSeconds(5);
            Assert.Null(await src.GetAsync(Sig("x"), clock.T, default));
            Assert.Contains("maintenance", src.LastError);
        }

        [Fact]
        public void JsonPath_Subset()
        {
            using var d = JsonDocument.Parse(@"{""a"":{""b c"":[10,{""d"":5}]}}");
            Assert.True(CbJsonPath.TrySelect(d.RootElement, "$.a['b c'][1].d", out var v));
            Assert.Equal(5, v.GetInt32());
            Assert.False(CbJsonPath.TrySelect(d.RootElement, "$.a['b c'][5]", out _));
            Assert.False(CbJsonPath.IsValid("$..a"));
            Assert.False(CbJsonPath.IsValid("a.b"));
            Assert.Throws<FormatException>(() => new HttpValueSource("X", P(@"{""url"":""http://x"",""json_path"":""$..v""}"), Ctx().Ctx));
        }

        // ---------------------------------------------------------------- const / sqlite

        [Fact]
        public async Task Const_Returns_Value_At_Poll_Time()
        {
            var (ctx, _, _) = Ctx();
            Assert.Equal(5.5, (await new ConstValueSource("C", P("{\"value\":5.5}"), ctx).GetAsync(Sig("x"), Now0, default))!.Value);
            Assert.Equal(7, (await new ConstValueSource("C", P("{\"value\":\"7\"}"), ctx).GetAsync(Sig("x"), Now0, default))!.Value);
            Assert.Null(await new ConstValueSource("C", P("{\"value\":null}"), ctx).GetAsync(Sig("x"), Now0, default));
            Assert.Throws<FormatException>(() => new ConstValueSource("C", P("{\"value\":\"abc\"}"), ctx));
        }

        [Fact]
        public async Task Sqlite_Binds_Tag_ReadOnly()
        {
            var db = Path.Combine(Path.GetTempPath(), "cb_in_" + Guid.NewGuid().ToString("N") + ".db");
            try
            {
                using (var c = new SqliteConnection($"Data Source={db};Pooling=False"))
                {
                    c.Open();
                    using var cmd = c.CreateCommand();
                    cmd.CommandText = @"CREATE TABLE metrics_current(param TEXT, value_real REAL, ts_utc TEXT);
                        INSERT INTO metrics_current VALUES ('rwp1_flowp1', 1234.5, '2026-11-26T06:20:00Z'), ('other', 1, '2026-11-26T06:20:00Z');";
                    cmd.ExecuteNonQuery();
                }
                var (ctx0, _, _) = Ctx();
                var ctx = new CbSourceContext { Now = ctx0.Now, DbPath = _ => db };
                var src = new SqliteValueSource("SQ", P(@"{""db"":""data"",""query"":""SELECT value_real, ts_utc FROM metrics_current WHERE param = $tag"",
                    ""value_column"":""value_real"",""ts_column"":""ts_utc""}"), ctx);
                var p = await src.GetAsync(Sig("rwp1_flowp1"), Now0, default);
                Assert.Equal(1234.5, p!.Value);
                Assert.Equal(new DateTimeOffset(2026, 11, 26, 6, 20, 0, TimeSpan.Zero), p.T);

                Assert.Null(await src.GetAsync(Sig("missing"), Now0, default));
                Assert.Equal("no row", src.LastError);

                var w = new SqliteValueSource("SQ", P(@"{""db"":""data"",""query"":""SELECT 1; DELETE FROM metrics_current""}"), ctx);
                await w.GetAsync(Sig("x"), Now0, default); // passes the SELECT pattern; the trailing DELETE must not write
                using var chk = new SqliteConnection($"Data Source={db};Pooling=False");
                chk.Open();
                using var cnt = chk.CreateCommand();
                cnt.CommandText = "SELECT COUNT(*) FROM metrics_current";
                Assert.Equal(2L, cnt.ExecuteScalar()); // read-only connection: the DELETE could not run
                Assert.Throws<FormatException>(() => new SqliteValueSource("SQ", P(@"{""db"":""data"",""query"":""DELETE FROM x""}"), ctx));
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                try { File.Delete(db); } catch { /* temp */ }
            }
        }

        // ---------------------------------------------------------------- box from registry

        private static string ConfigDir => Path.Combine(AppContext.BaseDirectory, "config");

        private static CbRegistrySnapshot LoadSample(out string db)
        {
            db = Path.Combine(Path.GetTempPath(), "cb_box_" + Guid.NewGuid().ToString("N") + ".db");
            var store = new CbRegistryStore(db, ConfigDir);
            var r = store.Import(File.ReadAllText(Path.Combine(ConfigDir, "cb_config.json")), false);
            Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));
            return store.Load();
        }

        [Fact]
        public async Task Box_Applies_Signal_Scale_And_Seeds_Detector_Through_SeedSource()
        {
            var snap = LoadSample(out var db);
            try
            {
                var (ctx, http, _) = Ctx();
                http.Reply = req =>
                {
                    var u = req.RequestUri!.ToString();
                    if (u.Contains("latest.php", StringComparison.Ordinal)) return (200, LatestBody);
                    if (u.Contains("series.php", StringComparison.Ordinal))
                        return (200, SeriesBody(new DateTime(2026, 11, 26, 0, 25, 0), 361, val: i => (4 + i % 3 * 0.01).ToString("R", CultureInfo.InvariantCulture)));
                    return (404, "{}");
                };
                var box = new CbInputBox(snap, ctx);

                // AQ2 gives m³/s; cb_signal RW1A_flow_pv scale 3600 → m³/h
                var p = await box.ReadAsync("RW1A_flow_pv", Now0, default);
                Assert.Equal(4.354875 * 3600, p!.Value, 9);
                Assert.StartsWith("http://172.16.198.197/aquadat2/api/latest.php", http.Calls[0].Url);

                var seed = await box.SeedAsync("RW1A_flow_pv", new DateTimeOffset(2026, 11, 26, 6, 25, 0, Th), default);
                Assert.Equal(30, seed.Count);
                Assert.All(seed, s => Assert.InRange(s.Value, 4 * 3600 - 1e-6, 4.02 * 3600 + 1e-6));

                // seed → fifo2 detector from the same registry → first live value steps in SYNC
                var det = CbDetectorFactory.CreateAll(snap)["FIFO2_STD"];
                var st = det.Seed(seed.Select(s => s.Value).ToArray(), seed[^1].T);
                var step = det.Step(st, p.T.AddMinutes(1), p.Value);
                Assert.Equal("SYNC", step.Sample!.Phase);

                // SP via http placeholder host → not reachable here → null, error reported
                http.Reply = _ => (502, "{\"error\":\"bad gateway\"}");
                Assert.Null(await box.ReadAsync("RW1_sp", Now0, default));
                Assert.Contains("bad gateway", box.LastError("RW1_sp"));

                // tolerance sources are not value sources
                Assert.Throws<KeyNotFoundException>(() => box.Source("SIGMA3"));
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                try { File.Delete(db); } catch { /* temp */ }
            }
        }

        [Fact]
        public void Registry_Rejects_Unknown_Or_Wrong_SeedSource()
        {
            var db = Path.Combine(Path.GetTempPath(), "cb_seed_" + Guid.NewGuid().ToString("N") + ".db");
            try
            {
                var store = new CbRegistryStore(db, ConfigDir);
                var sample = File.ReadAllText(Path.Combine(ConfigDir, "cb_config.json"));

                string With(string seedSource)
                {
                    var root = JsonNode.Parse(sample)!.AsObject();
                    root["sources"]!.AsArray()[0]!["params"]!["seed_source"] = seedSource;
                    return root.ToJsonString();
                }

                var r1 = store.Import(With("NOPE"), true);
                Assert.Contains(r1.Errors, e => e.Path == "$.sources[0].params.seed_source" && e.Message.Contains("NOPE"));
                var r2 = store.Import(With("SIGMA3"), true);
                Assert.Contains(r2.Errors, e => e.Path == "$.sources[0].params.seed_source" && e.Message.Contains("not a value source"));
                var r3 = store.Import(With("AQ2_LATEST"), true);
                Assert.Contains(r3.Errors, e => e.Path == "$.sources[0].params.seed_source");
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                try { File.Delete(db); } catch { /* temp */ }
            }
        }

        [Fact]
        public void Factory_Rejects_Unknown_Slot_Type()
        {
            Assert.Throws<NotSupportedException>(() => CbSourceFactory.Create("modbus", "X", "{}", new CbSourceContext()));
        }
    }
}
