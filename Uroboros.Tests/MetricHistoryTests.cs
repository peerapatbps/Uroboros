using System;
using System.IO;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

public sealed class MetricHistoryTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "uro_hist_" + Guid.NewGuid().ToString("N"));
    private string DataDb => Path.Combine(_dir, "data.db");
    private string HistDb => Path.Combine(_dir, "history.db");

    public MetricHistoryTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { Directory.Delete(_dir, true); } catch { }
    }

    private void SeedCurrent()
    {
        MetricsDb.UpsertCurrentBatch("RWP1", new[]
        {
            ("rwp1_flowp1", (string?)"17244", (string?)null),
            ("rw_level",    (string?)"0.94",  (string?)null),
            ("note",        (string?)"abc",   (string?)null),   // non-numeric -> skipped
        }, path: DataDb);
    }

    private long Count(string sql)
    {
        using var c = new SqliteConnection($"Data Source={HistDb};");
        c.Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar());
    }

    [Fact]
    public void Sample_Copies_Numeric_Params_And_Excludes_rw_level()
    {
        SeedCurrent();
        var n = MetricHistoryStore.Sample(DataDb, HistDb, DateTimeOffset.UtcNow);

        Assert.Equal(1, n);
        Assert.Equal(1, Count("SELECT COUNT(*) FROM metric_history WHERE param='rwp1_flowp1' AND value=17244"));
        Assert.Equal(0, Count("SELECT COUNT(*) FROM metric_history WHERE param IN ('rw_level','note')"));
    }

    [Fact]
    public void Sample_Keeps_Source_Timestamp_To_Detect_Stale_Values()
    {
        SeedCurrent();
        MetricHistoryStore.Sample(DataDb, HistDb, DateTimeOffset.UtcNow);
        MetricHistoryStore.Sample(DataDb, HistDb, DateTimeOffset.UtcNow.AddSeconds(30));

        // two samples, source never refreshed -> same src_ts
        Assert.Equal(2, Count("SELECT COUNT(*) FROM metric_history"));
        Assert.Equal(1, Count("SELECT COUNT(DISTINCT src_ts) FROM metric_history"));
    }

    [Fact]
    public void Sample_Returns_Zero_When_DataDb_Missing_Or_Empty()
    {
        Assert.Equal(0, MetricHistoryStore.Sample(DataDb, HistDb, DateTimeOffset.UtcNow));

        MetricsDb.EnsureDb(DataDb); // table exists, no rows
        Assert.Equal(0, MetricHistoryStore.Sample(DataDb, HistDb, DateTimeOffset.UtcNow));
    }

    [Fact]
    public void Prune_Deletes_Only_Rows_Older_Than_Retention()
    {
        SeedCurrent();
        var now = DateTimeOffset.UtcNow;
        MetricHistoryStore.Sample(DataDb, HistDb, now.AddDays(-100));
        MetricHistoryStore.Sample(DataDb, HistDb, now);

        var deleted = MetricHistoryStore.Prune(HistDb, now, retentionDays: 90);

        Assert.Equal(1, deleted);
        Assert.Equal(1, Count("SELECT COUNT(*) FROM metric_history"));
    }

    [Fact]
    public void Task_Is_Registered_Shape()
    {
        var t = new MetricHistorySampleTask();
        Assert.Equal("metric.history.sample", t.Spec.Name);
    }
}
