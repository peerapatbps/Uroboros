using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

// Item 3 (stage-0 buffer): ping debounce ≥ 2 readings, and DB_download never replaces data.db holding pending rows.
public class StageDebounceAndDbGuardTests : IDisposable
{
    private readonly string _db = Path.Combine(Path.GetTempPath(), "guard_test_" + Guid.NewGuid().ToString("N") + ".db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        foreach (var s in new[] { "", "-wal", "-shm" }) try { File.Delete(_db + s); } catch { }
    }

    [Fact]
    public void Flapping_Ping_DoesNotChangeStage()
    {
        var d = new ReachabilityDebouncer(2);
        // stage 1 → readings 0,1,0,1 never commit "unreachable"
        foreach (var r in new[] { false, true, false, true, false, true })
            Assert.True(d.Observe(r, currentStage: 1));
    }

    [Fact]
    public void TwoInARow_Commits_BothDirections()
    {
        var d = new ReachabilityDebouncer(2);
        Assert.True(d.Observe(false, 1));          // 1st down: still reachable
        Assert.Equal(1, d.PendingCount);
        Assert.False(d.Observe(false, 1));         // 2nd down: committed → 1→0
        Assert.False(d.Observe(true, 0));          // 1st up: still down
        Assert.True(d.Observe(true, 0));           // 2nd up: committed → 0→1/2
        Assert.Equal(0, d.PendingCount);
    }

    [Fact]
    public void Seeds_From_Stage_Loaded_At_Start()
    {
        Assert.False(new ReachabilityDebouncer(2).Observe(false, currentStage: 0)); // stage 0 + down: no wait
        Assert.True(new ReachabilityDebouncer(2).Observe(true, currentStage: 2));   // stage 2 counts as reachable
        Assert.False(new ReachabilityDebouncer(2).Observe(true, currentStage: 0));  // stage 0 + up: needs a 2nd reading
    }

    private void MakeDb(int pendingNarrow, int pendingOp)
    {
        using var c = new SqliteConnection($"Data Source={_db};Pooling=False");
        c.Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE AQ_readings_narrow_v2 (ts TEXT, synced INTEGER NOT NULL DEFAULT 1);
            CREATE TABLE AQ_readings_operator_v1 (ts TEXT, synced INTEGER NOT NULL DEFAULT 1);
            INSERT INTO AQ_readings_narrow_v2 (ts) VALUES ('2026-12-01 08:00');
            """;
        for (int i = 0; i < pendingNarrow; i++) cmd.CommandText += "INSERT INTO AQ_readings_narrow_v2 VALUES ('x', 0);";
        for (int i = 0; i < pendingOp; i++) cmd.CommandText += "INSERT INTO AQ_readings_operator_v1 VALUES ('x', 0);";
        cmd.ExecuteNonQuery();
    }

    [Fact]
    public async Task DbDownload_Allowed_Only_Stage1_NoPending()
    {
        MakeDb(0, 0);
        Assert.Null(await DbDownloadTask.BlockReasonAsync(1, _db, default));
        Assert.Contains("stage=0", await DbDownloadTask.BlockReasonAsync(0, _db, default));
        Assert.Contains("stage=2", await DbDownloadTask.BlockReasonAsync(2, _db, default));
    }

    [Fact]
    public async Task DbDownload_Blocked_By_Pending_In_Either_Table()
    {
        MakeDb(0, 2);
        Assert.Contains("2 pending", await DbDownloadTask.BlockReasonAsync(1, _db, default));
        SqliteConnection.ClearAllPools();
        File.Delete(_db);
        MakeDb(1, 0);
        Assert.Contains("1 pending", await DbDownloadTask.BlockReasonAsync(1, _db, default));
    }

    [Fact]
    public async Task DbDownload_Allowed_When_No_DataDb_Or_No_Buffer_Table()
    {
        Assert.Null(await DbDownloadTask.BlockReasonAsync(1, _db, default)); // file missing
        using (var c = new SqliteConnection($"Data Source={_db};Pooling=False")) { c.Open(); }
        Assert.Null(await DbDownloadTask.BlockReasonAsync(1, _db, default)); // empty db, no tables
    }
}
