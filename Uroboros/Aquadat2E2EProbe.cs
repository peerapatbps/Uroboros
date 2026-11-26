#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Uroboros;

/// <summary>
/// End-to-end run of every engine job that talks to aquadat2, using the REAL task classes:
///
///   Uroboros.exe --probe-aq2-e2e [aquadat,fws,operator,csv,sync] [--send]
///
///   aquadat  — AquadatQueryTask   (Aquadat.refresh: read narrow_v2 via AQ2_READ + CDS remark)
///   fws      — AquadatFwsQueryTask (AquadatFWS.refresh: read FWS_v2)
///   operator — OperatorQueryTask   (Operator.refresh: read operator_v1)
///   csv      — AqFastApiImpl.ProcessAsync (POST /api/process → CSV, 2-day range)
///   sync     — Program.SyncPendingAquadat2Async (write pending → PTransJsonUpdate).
///              Without --send it only reports what WOULD be written and never calls PROD.
///
/// Forces AQ2_READ=1 for this process. Everything writes to data.db in the CURRENT exe folder, so
/// run it from a COPY of bin/ (never the live engine folder). All aquadat2 calls share one AD login.
/// </summary>
public static class Aquadat2E2EProbe
{
    private sealed record Result(string Name, bool Ok, double Secs, string Detail);

    public static async Task<int> RunAsync(CancellationToken ct = default)
    {
        CalendarGuard.Ensure(_ => { });
        var args = Environment.GetCommandLineArgs();
        int idx = Array.FindIndex(args, a => a.Equals("--probe-aq2-e2e", StringComparison.OrdinalIgnoreCase));
        var sel = idx + 1 < args.Length && !args[idx + 1].StartsWith("--")
            ? args[idx + 1].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            : new[] { "aquadat", "fws", "operator", "csv", "sync" };
        bool send = args.Any(a => a.Equals("--send", StringComparison.OrdinalIgnoreCase));

        Environment.SetEnvironmentVariable("AQ2_READ", "1");
        var baseDir = AppContext.BaseDirectory;
        var dbPath = Path.Combine(baseDir, "data.db");
        Console.WriteLine($"=== aquadat2 E2E — folder {baseDir} — jobs {string.Join(",", sel)} — send={send} ===");

        var ctx = new EngineContext { Log = new ConsoleLogger(), Db = new NullDbService(), Clock = new SystemClock() };
        StageManager.Init(baseDir);
        if (StageManager.Current != 1) { Console.WriteLine($"  stage={StageManager.Current} → forcing 1 for the run"); StageManager.SetStage(1); }

        var results = new List<Result>();
        foreach (var job in sel)
        {
            ct.ThrowIfCancellationRequested();
            Console.WriteLine($"\n----- {job} -----");
            var sw = Stopwatch.StartNew();
            try
            {
                string detail = job.ToLowerInvariant() switch
                {
                    "aquadat" => await RunTaskAsync(new AquadatQueryTask(), ctx, dbPath,
                                    "AQ_readings_narrow_v2", "AQ_transaction_remark_detail", ct),
                    "fws" => await RunTaskAsync(new AquadatFwsQueryTask(), ctx, dbPath, "AQ_readings_FWS_v2", null, ct),
                    "operator" => await RunTaskAsync(new OperatorQueryTask(), ctx, dbPath, "AQ_readings_operator_v1", null, ct),
                    "csv" => await RunCsvAsync(ct),
                    "sync" => await RunSyncAsync(ctx, dbPath, send, ct),
                    _ => throw new ArgumentException("unknown job " + job),
                };
                results.Add(new Result(job, true, sw.Elapsed.TotalSeconds, detail));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"  !! {ex.GetType().Name}: {ex.Message}");
                results.Add(new Result(job, false, sw.Elapsed.TotalSeconds, ex.Message));
            }
        }

        Console.WriteLine("\n=== SUMMARY ===");
        foreach (var r in results)
            Console.WriteLine($"  {(r.Ok ? "PASS" : "FAIL"),-4} {r.Name,-9} {r.Secs,6:0.0}s  {r.Detail}");
        return results.All(r => r.Ok) ? 0 : 1;
    }

    private static async Task<string> RunTaskAsync(IEngineTask task, EngineContext ctx, string dbPath,
        string table, string? table2, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(task.Spec.Timeout ?? TimeSpan.FromMinutes(5));   // honour the task's own timeout like the scheduler does
        await task.ExecuteAsync(ctx, cts.Token).ConfigureAwait(false);

        DebugDump(dbPath, table);
        if (table2 != null) DebugDump(dbPath, table2);

        var s = Describe(dbPath, table);
        if (s.rows == 0) throw new InvalidOperationException($"{table} is empty after run");
        var d = $"{table}: {s.rows} rows, {s.cfgs} cfgs, ts {s.min}..{s.max}, types [{s.types}]  (timeout {(task.Spec.Timeout ?? TimeSpan.Zero).TotalSeconds:0}s)";
        if (table2 != null) d += $"; {table2}: {Describe(dbPath, table2).rows} rows";
        return d;
    }

    private static async Task<string> RunCsvAsync(CancellationToken ct)
    {
        // same config shape the web UI posts to /api/process
        var cfgs = JsonSerializer.Serialize(new[]
        {
            new Dictionary<string, string> { ["configID"] = "1",   ["plant"] = "MS", ["station"] = "RWS" },
            new Dictionary<string, string> { ["configID"] = "5",   ["plant"] = "MS", ["station"] = "RWS" },
            new Dictionary<string, string> { ["configID"] = "761", ["plant"] = "MS", ["station"] = "TPS" },
        });
        var end = DateTime.Today.AddDays(-1);
        var begin = end.AddDays(-1);
        var api = new AqFastApiImpl(new AquadatFastCli.AquadatFastQuery());
        var res = await api.ProcessAsync(new AqApiModule.ProcessRequest(
            begin.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), end.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            Token: "", RemoveOddHour: false, Opt: "", CsvFileName: "e2e.csv", ExternalConfigsJson: cfgs, User: "e2e"), ct)
            .ConfigureAwait(false);

        var text = System.Text.Encoding.UTF8.GetString(res.Bytes ?? Array.Empty<byte>());
        var lines = text.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Console.WriteLine("  csv head:");
        foreach (var l in lines.Take(8)) Console.WriteLine("    " + l.TrimEnd());
        var dataLines = lines.Count(l => l.StartsWith(begin.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)) ||
                                         l.StartsWith(end.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)));
        if (dataLines == 0) throw new InvalidOperationException("CSV has no data rows for the range");
        var nonZero = lines.Where(l => char.IsDigit(l.FirstOrDefault()))
                           .Count(l => l.Split(',').Skip(2).Any(c => c.Trim() is not ("" or "0")));
        return $"CSV {res.FileName}: {lines.Length} lines, {dataLines} data rows ({nonZero} with values), {begin:yyyy-MM-dd}..{end:yyyy-MM-dd}";
    }

    private static async Task<string> RunSyncAsync(EngineContext ctx, string dbPath, bool send, CancellationToken ct)
    {
        var pending = await AquadatFastCli.AQtable.CountPendingAsync(dbPath, ct).ConfigureAwait(false);
        if (!send)
        {
            var rows = await AquadatFastCli.AQtable.ReadPendingBatchAllTablesAsync(dbPath, 5, ct).ConfigureAwait(false);
            foreach (var r in rows)
                Console.WriteLine($"  would send: cfg={r.ConfigId} {r.TransType} {r.Ts} = {r.Value?.ToString(CultureInfo.InvariantCulture) ?? r.ValueText} ({r.TableSource})");
            // login/session check only — no write endpoint is called
            var s = await Aquadat2Session.GetSharedAsync(log: Console.WriteLine, ct: ct).ConfigureAwait(false)
                    ?? throw new InvalidOperationException("aquadat2 login failed");
            return $"DRY-RUN: {pending} pending rows (not sent; add --send to write PROD). session OK";
        }

        Environment.SetEnvironmentVariable("AQ2_WRITE", "1");
        StageManager.SetStage(2);
        await AquadatPingTask.SyncPendingAquadat2Async(ctx, ct).ConfigureAwait(false);
        var left = await AquadatFastCli.AQtable.CountPendingAsync(dbPath, ct).ConfigureAwait(false);
        if (left != 0 || StageManager.Current != 1)
            throw new InvalidOperationException($"sync incomplete: pending {pending}→{left}, stage={StageManager.Current}");
        return $"SENT: pending {pending}→0, stage 1";
    }

    /// <summary>Debug print: per-type counts and a few sample rows, so each job's output can be eyeballed.</summary>
    private static void DebugDump(string dbPath, string table)
    {
        using var c = new SqliteConnection($"Data Source={dbPath};Mode=ReadOnly");
        c.Open();
        Console.WriteLine($"  [debug] {table}");
        using var cmd = c.CreateCommand();
        if (table == "AQ_transaction_remark_detail")
        {
            cmd.CommandText = $"SELECT * FROM {table} LIMIT 12";
            using var r = cmd.ExecuteReader();
            while (r.Read())
                Console.WriteLine("    " + string.Join(" | ", Enumerable.Range(0, r.FieldCount).Select(i => $"{r.GetName(i)}={(r.IsDBNull(i) ? "" : r.GetValue(i))}")));
            return;
        }
        cmd.CommandText = $@"SELECT trans_type, plant_id, COUNT(*), COUNT(DISTINCT configID), MIN(ts), MAX(ts),
                                    SUM(value IS NULL AND value_text IS NOT NULL)
                             FROM {table} GROUP BY 1,2 ORDER BY 1";
        using (var r = cmd.ExecuteReader())
            while (r.Read())
                Console.WriteLine($"    type={r.GetString(0),-4} plant={r.GetInt64(1)} rows={r.GetInt64(2),-5} cfgs={r.GetInt64(3),-4} ts={r.GetString(4)}..{r.GetString(5)} text-values={r.GetInt64(6)}");
        // 3 sample rows per type: earliest 00:00 (carried 24:00), a mid-day row, the latest row
        cmd.CommandText = $@"SELECT trans_type, configID, ts, value, value_text FROM (
                               SELECT *, ROW_NUMBER() OVER (PARTITION BY trans_type ORDER BY configID, ts) rn,
                                         COUNT(*) OVER (PARTITION BY trans_type) n FROM {table})
                             WHERE rn IN (1, n/2, n) ORDER BY trans_type, rn";
        using (var r = cmd.ExecuteReader())
            while (r.Read())
                Console.WriteLine($"      sample {r.GetString(0),-4} cfg={r.GetInt64(1),-6} {r.GetString(2)} value={(r.IsDBNull(3) ? "" : r.GetDouble(3).ToString(CultureInfo.InvariantCulture))} text={(r.IsDBNull(4) ? "" : r.GetString(4))}");
    }

    private static (long rows, long cfgs, string min, string max, string types) Describe(string dbPath, string table)
    {
        using var c = new SqliteConnection($"Data Source={dbPath};Mode=ReadOnly");
        c.Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = table == "AQ_transaction_remark_detail"
            ? $"SELECT COUNT(*),0,'','','' FROM {table}"
            : $"SELECT COUNT(*), COUNT(DISTINCT configID), IFNULL(MIN(ts),''), IFNULL(MAX(ts),''), IFNULL(GROUP_CONCAT(DISTINCT trans_type),'') FROM {table}";
        using var r = cmd.ExecuteReader();
        r.Read();
        return (r.GetInt64(0), r.GetInt64(1), r.GetString(2), r.GetString(3), r.GetString(4));
    }
}
