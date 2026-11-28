using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

/// <summary>Real sqlite + real HTTP (loopback) — the parts that cannot be tried on-site tomorrow.</summary>
[Collection("CbAlarmBoard")] // publishes the payload, which also carries CbAlarmBoard (static)
public sealed class AlarmIntegrationTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "uro_alarm_" + Guid.NewGuid().ToString("N"));
    private string DataDb => Path.Combine(_dir, "data.db");
    private string HistDb => Path.Combine(_dir, "history.db");

    public AlarmIntegrationTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { Directory.Delete(_dir, true); } catch { }
    }

    private static string Ts(DateTimeOffset t)
        => t.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

    private void Exec(string db, string sql)
    {
        using var c = new SqliteConnection($"Data Source={db};");
        c.Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    // ------------------------------------------------------ sqlite sources

    [Fact]
    public void SqliteSource_Reads_Current_History_And_Lab()
    {
        var now = DateTimeOffset.UtcNow;

        // metrics_current via the production writer
        MetricsDb.UpsertCurrentBatch("DPS", new[] { ("AirP1", (string?)"6.81", (string?)null) }, now, DataDb);

        // history newest-first check: 3 rows
        MetricHistoryStore.EnsureDb(HistDb);
        for (var i = 0; i < 3; i++)
        {
            var t = now.AddSeconds(-30 * i);
            Exec(HistDb, $"INSERT INTO metric_history(stream,param,ts,value,src_ts) VALUES('RWP1','p1','{Ts(t)}',{100 + i},'{Ts(t.AddSeconds(-1))}')");
        }

        // lab: same schema as DailyLabImporter, duplicate (date,time) rows must collapse
        Exec(DataDb, @"CREATE TABLE IF NOT EXISTS lab_import_daily (
            id INTEGER PRIMARY KEY AUTOINCREMENT, sample_date TEXT NOT NULL, sample_time TEXT NOT NULL,
            configparam_id INTEGER NOT NULL, equipment_name TEXT, param_name TEXT, measure_th TEXT,
            value_real REAL, value_text TEXT)");
        Exec(DataDb, @"INSERT INTO lab_import_daily(sample_date,sample_time,configparam_id,value_real) VALUES
            ('2026-10-07','08:00',7,4.2),('2026-10-07','10:00',7,6.1),('2026-10-07','10:00',7,6.1),('2026-10-07','09:00',8,1.0)");

        var src = new SqliteAlarmDataSource(DataDb, HistDb);

        var cur = src.GetCurrent("dps", "AirP1");           // stream lookup is case-insensitive like the writer
        Assert.NotNull(cur);
        Assert.Equal(6.81, cur!.Value.Value, 3);
        Assert.NotNull(cur.Value.SrcTs);

        var h = src.GetHistory("RWP1", "p1", 10);
        Assert.Equal(3, h.Count);
        Assert.Equal(100, h[0].Value);                       // newest first
        Assert.True(h[0].Ts > h[2].Ts);

        var lab = src.GetLabSamples(7, 5);
        Assert.Equal(2, lab.Count);                          // duplicate collapsed
        Assert.Equal(6.1, lab[0].Value);                     // newest first (10:00)
        Assert.Equal(new DateTime(2026, 10, 7, 10, 0, 0), lab[0].SampleTime);

        Assert.Null(src.GetCurrent("DPS", "nope"));
        Assert.Empty(src.GetLabSamples(999, 5));
    }

    [Fact]
    public void SqliteSource_Is_Empty_Not_Throwing_When_Files_Missing()
    {
        var src = new SqliteAlarmDataSource(Path.Combine(_dir, "nope.db"), Path.Combine(_dir, "nope2.db"));
        Assert.Null(src.GetCurrent("A", "b"));
        Assert.Empty(src.GetHistory("A", "b", 5));
        Assert.Empty(src.GetLabSamples(1, 5));
    }

    [Fact]
    public void End_To_End_History_To_Anomaly_Alarm()
    {
        // 31 minutes of 30s samples written by the real sampler, then a step drop
        var now = DateTimeOffset.UtcNow;
        MetricHistoryStore.EnsureDb(HistDb);
        for (var i = 0; i < 31; i++)
        {
            var t = now.AddSeconds(-30 * i);
            var v = i == 0 ? 7500.0 : 15000.0;
            Exec(HistDb, $"INSERT INTO metric_history(stream,param,ts,value,src_ts) VALUES('RWP1','rwp1_flowp1','{Ts(t)}',{v},'{Ts(t.AddSeconds(-2))}')");
        }

        var cfg = new AlarmRulesConfig
        {
            Rules = { new AlarmRule { Id = "f", Type = "anomaly", Stream = "RWP1", Param = "rwp1_flowp1", K = 2, Window = 30, SigmaFloor = 50, Title = "t", Unit = "m3/h" } }
        };
        var ev = new AlarmEvaluator(new SqliteAlarmDataSource(DataDb, HistDb));

        var (ready, total) = ev.CountAnomalyReady(cfg, now);
        Assert.Equal((1, 1), (ready, total));

        var a = Assert.Single(ev.Evaluate(cfg, Array.Empty<LabRule>(), AlarmMode.SYNC, now));
        Assert.True(a.Active);
        Assert.Equal(7500, a.Value);
        Assert.Equal("n_7,p_phan,n_5,p_roi", string.Join(",", ClipResolver.NumberToClips(a.Value, 0)));
    }

    // ------------------------------------------------------------ HTTP sink

    private sealed class FakeBellBeast : IDisposable
    {
        private readonly HttpListener _l = new();
        private readonly CancellationTokenSource _cts = new();
        public int Port { get; }
        public List<(string Path, string Body)> Requests { get; } = new();
        public int DataStatusOnce { get; set; } = 200;   // status for the next /data call
        public int Joins;

        public FakeBellBeast()
        {
            var tcp = new TcpListener(IPAddress.Loopback, 0);
            tcp.Start();
            Port = ((IPEndPoint)tcp.LocalEndpoint).Port;
            tcp.Stop();
            _l.Prefixes.Add($"http://localhost:{Port}/");
            _l.Start();
            _ = Task.Run(Loop);
        }

        private async Task Loop()
        {
            while (!_cts.IsCancellationRequested)
            {
                HttpListenerContext c;
                try { c = await _l.GetContextAsync(); } catch { return; }

                string body;
                using (var sr = new StreamReader(c.Request.InputStream, Encoding.UTF8)) body = await sr.ReadToEndAsync();
                var path = c.Request.Url!.AbsolutePath;
                lock (Requests) Requests.Add((path, body));

                var status = 200;
                var reply = "{}";
                if (path == "/api/iot/room/join") { Interlocked.Increment(ref Joins); reply = $"{{\"key\":\"k{Joins}\"}}"; }
                else if (path == "/api/iot/room/data") { status = DataStatusOnce; DataStatusOnce = 200; }

                var bytes = Encoding.UTF8.GetBytes(reply);
                c.Response.StatusCode = status;
                c.Response.ContentType = "application/json";
                c.Response.ContentLength64 = bytes.Length;
                await c.Response.OutputStream.WriteAsync(bytes);
                c.Response.Close();
            }
        }

        public void Dispose() { _cts.Cancel(); try { _l.Stop(); _l.Close(); } catch { } }
    }

    private static async Task<(bool Ok, FakeBellBeast Server)> SendWith(FakeBellBeast bb, string payload, BellBeastAlarmSink? reuse = null)
    {
        var prev = Environment.GetEnvironmentVariable("BELLBEAST_URL");
        Environment.SetEnvironmentVariable("BELLBEAST_URL", $"http://localhost:{bb.Port}");
        try
        {
            var sink = reuse ?? new BellBeastAlarmSink();
            var ok = await sink.SendAsync(payload, new ConsoleLogger(), CancellationToken.None);
            return (ok, bb);
        }
        finally { Environment.SetEnvironmentVariable("BELLBEAST_URL", prev); }
    }

    [Fact]
    public async Task Sink_Joins_Then_Posts_Payload_Inside_Room_Data_Wrapper()
    {
        using var bb = new FakeBellBeast();
        var payload = AlarmPublisher.BuildPayload(AlarmMode.SYNC,
            new[] { new AlarmItem { AlarmId = "x", Active = true, FallbackText = "ปั๊มผิดปกติ" } }, DateTimeOffset.UtcNow);

        var (ok, _) = await SendWith(bb, payload);
        Assert.True(ok);

        var data = bb.Requests.Single(r => r.Path == "/api/iot/room/data");
        using var doc = JsonDocument.Parse(data.Body);
        Assert.Equal("k1", doc.RootElement.GetProperty("Key").GetString());
        Assert.Equal("SYNC", doc.RootElement.GetProperty("Data").GetProperty("alarm_mode").GetString());
        Assert.Equal("x", doc.RootElement.GetProperty("Data").GetProperty("alarms")[0].GetProperty("alarm_id").GetString());
        Assert.Contains(bb.Requests, r => r.Path == "/api/iot/room/poll");   // heartbeat
    }

    [Fact]
    public async Task Sink_Rejoins_When_Room_Key_Expired_404()
    {
        using var bb = new FakeBellBeast();
        var payload = AlarmPublisher.BuildPayload(AlarmMode.FSNL, Array.Empty<AlarmItem>(), DateTimeOffset.UtcNow);

        var prev = Environment.GetEnvironmentVariable("BELLBEAST_URL");
        Environment.SetEnvironmentVariable("BELLBEAST_URL", $"http://localhost:{bb.Port}");
        try
        {
            var sink = new BellBeastAlarmSink();
            Assert.True(await sink.SendAsync(payload, new ConsoleLogger(), CancellationToken.None));
            Assert.Equal(1, bb.Joins);

            bb.DataStatusOnce = 404;                       // server forgot our key
            Assert.True(await sink.SendAsync(payload, new ConsoleLogger(), CancellationToken.None));
            Assert.Equal(2, bb.Joins);                     // rejoined, and the retry succeeded
        }
        finally { Environment.SetEnvironmentVariable("BELLBEAST_URL", prev); }
    }

    [Fact]
    public async Task Sink_Returns_False_Without_Throwing_When_BellBeast_Is_Down()
    {
        var tcp = new TcpListener(IPAddress.Loopback, 0);
        tcp.Start();
        var port = ((IPEndPoint)tcp.LocalEndpoint).Port;
        tcp.Stop();                                        // nothing listens on this port

        var prev = Environment.GetEnvironmentVariable("BELLBEAST_URL");
        Environment.SetEnvironmentVariable("BELLBEAST_URL", $"http://localhost:{port}");
        try
        {
            var sink = new BellBeastAlarmSink();
            Assert.False(await sink.SendAsync("{}", new ConsoleLogger(), CancellationToken.None));
        }
        finally { Environment.SetEnvironmentVariable("BELLBEAST_URL", prev); }
    }
}
