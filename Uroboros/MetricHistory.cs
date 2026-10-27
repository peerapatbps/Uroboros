using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Uroboros;

// ==============================
// metric.history.sample
// Snapshot metrics_current (data.db) -> metric_history (history.db) every tick.
// Separate file so DB_upload (which snapshots data.db only) never carries it,
// and the main ingest tasks are untouched.
// ==============================
public static class MetricHistoryStore
{
    public const int DefaultRetentionDays = 90;

    // rw_level is a tank level, not a flow/threshold signal we alarm on.
    private static readonly HashSet<string> ExcludedParams =
        new(StringComparer.OrdinalIgnoreCase) { "rw_level" };

    private static DateTime _lastPruneUtc = DateTime.MinValue;

    public static string HistoryDbPath
        => Path.Combine(AppContext.BaseDirectory, "history.db");

    public static int RetentionDays
        => int.TryParse(Environment.GetEnvironmentVariable("URO_HISTORY_RETENTION_DAYS"), out var d) && d > 0
            ? d : DefaultRetentionDays;

    public static void EnsureDb(string historyDbPath)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(historyDbPath))!);

        using var conn = new SqliteConnection($"Data Source={historyDbPath};");
        conn.Open();
        Exec(conn, "PRAGMA journal_mode=WAL;");
        Exec(conn, "PRAGMA synchronous=NORMAL;");
        Exec(conn, "PRAGMA busy_timeout=3000;");
        Exec(conn, @"
CREATE TABLE IF NOT EXISTS metric_history (
  stream TEXT NOT NULL,
  param  TEXT NOT NULL,
  ts     TEXT NOT NULL,   -- sample time, UTC+7 'yyyy-MM-dd HH:mm:ss' (same convention as metrics_current)
  value  REAL NOT NULL,
  src_ts TEXT,            -- metrics_current.ts_utc at sample time; unchanged between samples = stale source
  PRIMARY KEY (stream, param, ts)
);
CREATE INDEX IF NOT EXISTS idx_metric_history_ts ON metric_history(ts);
");
    }

    /// <summary>Copy the current numeric rows of data.db into history.db. Returns rows written.</summary>
    public static int Sample(string dataDbPath, string historyDbPath, DateTimeOffset now)
    {
        if (!File.Exists(dataDbPath)) return 0;

        EnsureDb(historyDbPath);

        var rows = new List<(string Stream, string Param, double Value, string? SrcTs)>();
        try
        {
            using var src = new SqliteConnection($"Data Source={dataDbPath};Mode=ReadOnly;");
            src.Open();
            using var cmd = src.CreateCommand();
            cmd.CommandText = "SELECT stream, param, value_real, ts_utc FROM metrics_current WHERE value_real IS NOT NULL";
            using var rd = cmd.ExecuteReader();
            while (rd.Read())
            {
                var param = rd.GetString(1);
                if (ExcludedParams.Contains(param)) continue;
                rows.Add((rd.GetString(0), param, rd.GetDouble(2), rd.IsDBNull(3) ? null : rd.GetString(3)));
            }
        }
        catch (SqliteException)
        {
            // metrics_current not created yet (first start before any refresh task ran)
            return 0;
        }

        if (rows.Count == 0) return 0;

        var ts = now.ToOffset(TimeSpan.FromHours(7))
                    .ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        using var dst = new SqliteConnection($"Data Source={historyDbPath};");
        dst.Open();
        Exec(dst, "PRAGMA busy_timeout=3000;");
        using var tx = dst.BeginTransaction();
        using var ins = dst.CreateCommand();
        ins.Transaction = tx;
        ins.CommandText = @"
INSERT OR REPLACE INTO metric_history (stream, param, ts, value, src_ts)
VALUES ($s, $p, $ts, $v, $src);";
        var ps = ins.Parameters.Add("$s", SqliteType.Text);
        var pp = ins.Parameters.Add("$p", SqliteType.Text);
        var pts = ins.Parameters.Add("$ts", SqliteType.Text);
        var pv = ins.Parameters.Add("$v", SqliteType.Real);
        var psrc = ins.Parameters.Add("$src", SqliteType.Text);

        foreach (var r in rows)
        {
            ps.Value = r.Stream;
            pp.Value = r.Param;
            pts.Value = ts;
            pv.Value = r.Value;
            psrc.Value = (object?)r.SrcTs ?? DBNull.Value;
            ins.ExecuteNonQuery();
        }
        tx.Commit();
        return rows.Count;
    }

    /// <summary>Delete rows older than the retention window. Cheap, called at most hourly by the task.</summary>
    public static int Prune(string historyDbPath, DateTimeOffset now, int retentionDays)
    {
        var cutoff = now.ToOffset(TimeSpan.FromHours(7)).AddDays(-retentionDays)
                        .ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        using var conn = new SqliteConnection($"Data Source={historyDbPath};");
        conn.Open();
        Exec(conn, "PRAGMA busy_timeout=3000;");
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "DELETE FROM metric_history WHERE ts < $cutoff;";
        cmd.Parameters.AddWithValue("$cutoff", cutoff);
        return cmd.ExecuteNonQuery();
    }

    internal static bool PruneDue(DateTime utcNow)
    {
        if (utcNow - _lastPruneUtc < TimeSpan.FromHours(1)) return false;
        _lastPruneUtc = utcNow;
        return true;
    }

    private static void Exec(SqliteConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}

public sealed class MetricHistorySampleTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "metric.history.sample",
        Group: "HISTORY",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(20)
    );

    public Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        return Task.Run(() =>
        {
            var now = DateTimeOffset.UtcNow;
            var n = MetricHistoryStore.Sample(MetricsDb.DbPath, MetricHistoryStore.HistoryDbPath, now);

            if (MetricHistoryStore.PruneDue(DateTime.UtcNow))
            {
                var del = MetricHistoryStore.Prune(MetricHistoryStore.HistoryDbPath, now, MetricHistoryStore.RetentionDays);
                if (del > 0) ctx.Log.Info($"[HISTORY] pruned={del}");
            }

            ctx.Log.Info($"[HISTORY] sampled={n}");
        }, ct);
    }
}
