using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;
using AQtable = Uroboros.AquadatFastCli.AQtable;

/// <summary>
/// /api/operator/data failed with "no such table: AQ_readings_operator_v1" when data.db had no operator
/// table (fresh / swapped by DB_download before Operator.refresh created it). Reads must tolerate that,
/// and EnsureOperatorTable must create it on demand.
/// </summary>
public sealed class OperatorTableTests : IDisposable
{
    private readonly string _db = Path.Combine(Path.GetTempPath(), $"optable_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { File.Delete(_db); } catch { }
    }

    private void Exec(string sql)
    {
        using var c = new SqliteConnection($"Data Source={_db}");
        c.Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private void CreateNarrowWithRow() => Exec(@"
CREATE TABLE AQ_readings_narrow_v2(ts TEXT, configID INTEGER, value REAL, value_text TEXT);
INSERT INTO AQ_readings_narrow_v2 VALUES ('2026-10-02 08:00:00', 101, 1.5, NULL);");

    private async Task<bool> OperatorTableExists()
    {
        await using var c = new SqliteConnection($"Data Source={_db}");
        await c.OpenAsync();
        return await AQtable.TableExistsAsync(c, AQtable.OperatorTable);
    }

    [Fact]
    public async Task ReadOperatorData_Without_OperatorTable_Returns_Narrow_Rows()
    {
        CreateNarrowWithRow();

        var rows = await AQtable.ReadOperatorDataAsync(_db, new[] { 101 });

        Assert.Single(rows);
        Assert.Equal(101, rows[0].ConfigId);
    }

    [Fact]
    public async Task ReadOperatorData_With_No_Tables_Returns_Empty()
    {
        Exec("CREATE TABLE unrelated(x INTEGER);");
        var rows = await AQtable.ReadOperatorDataAsync(_db, new[] { 101 });
        Assert.Empty(rows);
    }

    [Fact]
    public async Task EnsureOperatorTable_Creates_Table_And_Is_Idempotent()
    {
        CreateNarrowWithRow();
        Assert.False(await OperatorTableExists());

        AQtable.EnsureOperatorTable(_db);
        AQtable.EnsureOperatorTable(_db);

        Assert.True(await OperatorTableExists());
        Exec("INSERT INTO AQ_readings_operator_v1(ts, plant_id, configID, value) VALUES ('2026-10-02 09:00:00', 1, 101, 2.5);");

        var rows = await AQtable.ReadOperatorDataAsync(_db, new[] { 101 });
        Assert.Equal(2, rows.Count);
    }
}
