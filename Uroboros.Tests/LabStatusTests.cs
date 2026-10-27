using Microsoft.Data.Sqlite;
using Xunit;

/// <summary>
/// LAB zone3 status dots: latest non-null value per parameter, by sampling cadence
/// (CW/FW every 4 h at 01,05,09,...; TW every 2 h at odd hours), falling back up to
/// 6 slots (the zone4 chart span). Previously it only matched the exact current 4 h slot,
/// so all 16 dots went blank until that slot's lab results were imported.
/// </summary>
public sealed class LabStatusTests : IDisposable
{
    private readonly SqliteConnection _conn = new("Data Source=:memory:");

    private static readonly Dictionary<int, string> Map = new()
    {
        [1002] = "CW1 T",
        [1005] = "FW1 T",
        [1046] = "TW1 CL",
    };

    public LabStatusTests()
    {
        _conn.Open();
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = @"
CREATE TABLE lab_import_daily (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sample_date TEXT NOT NULL, sample_time TEXT NOT NULL, configparam_id INTEGER NOT NULL,
    equipment_name TEXT NULL, param_name TEXT NULL, measure_th TEXT NULL,
    value_real REAL NULL, value_text TEXT NULL)";
        cmd.ExecuteNonQuery();
    }

    public void Dispose() => _conn.Dispose();

    private void Add(int cfg, string ts, double? v)
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = "INSERT INTO lab_import_daily(sample_date,sample_time,configparam_id,value_real,value_text) VALUES ($d,$t,$c,$r,$x)";
        var p = ts.Split(' ');
        cmd.Parameters.AddWithValue("$d", p[0]);
        cmd.Parameters.AddWithValue("$t", p[1]);
        cmd.Parameters.AddWithValue("$c", cfg);
        cmd.Parameters.AddWithValue("$r", (object?)v ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$x", (object?)v?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? DBNull.Value);
        cmd.ExecuteNonQuery();
    }

    private Dictionary<string, LabSummaryModule.LabStatusItemDto> Run(string now) =>
        LabSummaryModule.QueryStatusItems(_conn, Map, DateTime.Parse(now, System.Globalization.CultureInfo.InvariantCulture))
            .ToDictionary(x => x.key);

    [Fact]
    public void At_noon_uses_0900_for_CW_FW_and_1100_for_TW()
    {
        Add(1002, "2026-10-03 05:00", 3.0);
        Add(1002, "2026-10-03 09:00", 3.5);
        Add(1005, "2026-10-03 09:00", 0.4);
        Add(1046, "2026-10-03 09:00", 1.30);
        Add(1046, "2026-10-03 11:00", 1.20);
        Add(1046, "2026-10-03 13:00", 9.99); // future slot must be ignored

        var r = Run("2026-10-03 12:00");

        Assert.Equal("2026-10-03 09:00", r["CW1 T"].ts_local);
        Assert.Equal(3.5, r["CW1 T"].value_real);
        Assert.Equal("2026-10-03 09:00", r["FW1 T"].ts_local);
        Assert.Equal("2026-10-03 11:00", r["TW1 CL"].ts_local);
        Assert.Equal(1.20, r["TW1 CL"].value_real);
    }

    [Fact]
    public void Current_slot_not_imported_yet_falls_back_to_previous_non_null()
    {
        // deploy repro 2026-10-03 09:40: data only up to 07:00
        Add(1002, "2026-10-03 05:00", 3.0);
        Add(1002, "2026-10-03 09:00", null); // row exists but empty
        Add(1046, "2026-10-03 05:00", 1.27);
        Add(1046, "2026-10-03 07:00", 1.27);

        var r = Run("2026-10-03 09:40");

        Assert.True(r["CW1 T"].active);
        Assert.Equal("2026-10-03 05:00", r["CW1 T"].ts_local);
        Assert.True(r["TW1 CL"].active);
        Assert.Equal("2026-10-03 07:00", r["TW1 CL"].ts_local);
        Assert.False(r["FW1 T"].active); // no data at all → black
    }

    [Fact]
    public void Older_than_six_slots_is_no_data()
    {
        Add(1002, "2026-10-02 09:00", 3.0); // 6th CW slot back from 09:00 = 2026-10-02 13:00
        Add(1046, "2026-10-02 23:00", 1.2); // 6th TW slot back from 09:00 = 2026-10-02 23:00 (kept)
        Add(1005, "2026-10-02 13:00", 0.5); // oldest CW/FW slot still allowed

        var r = Run("2026-10-03 09:40");

        Assert.False(r["CW1 T"].active);
        Assert.True(r["TW1 CL"].active);
        Assert.True(r["FW1 T"].active);
    }

    [Fact]
    public void Just_after_midnight_uses_previous_day_slots()
    {
        Add(1002, "2026-10-02 21:00", 3.0);
        Add(1046, "2026-10-02 23:00", 1.1);

        var r = Run("2026-10-03 00:30");

        Assert.Equal("2026-10-02 21:00", r["CW1 T"].ts_local);
        Assert.Equal("2026-10-02 23:00", r["TW1 CL"].ts_local);
    }
}
