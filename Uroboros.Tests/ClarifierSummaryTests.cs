using System.Globalization;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Xunit;

/// <summary>
/// /api/clarifier/summary payload built from lab_import_daily — values from LAB sheet LM25691014 (14-10-2569).
/// </summary>
public sealed class ClarifierSummaryTests : IDisposable
{
    private readonly SqliteConnection _conn = new("Data Source=:memory:");
    private const string Day = "2026-10-14";

    public ClarifierSummaryTests()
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

    private void Add(int cfg, string time, double? real, string? text = null, string date = Day)
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = "INSERT INTO lab_import_daily(sample_date,sample_time,configparam_id,value_real,value_text) VALUES ($d,$t,$c,$r,$x)";
        cmd.Parameters.AddWithValue("$d", date);
        cmd.Parameters.AddWithValue("$t", time);
        cmd.Parameters.AddWithValue("$c", cfg);
        cmd.Parameters.AddWithValue("$r", (object?)real ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$x", (object?)text ?? (object?)real?.ToString(CultureInfo.InvariantCulture) ?? DBNull.Value);
        cmd.ExecuteNonQuery();
    }

    private void AddSeries(int cfg, params double?[] values)
    {
        for (var i = 0; i < values.Length; i++)
            Add(cfg, ClarifierSummaryModule.CwTimes[i], values[i]);
    }

    private void SeedOct14()
    {
        string[] rwTimes = { "01:00", "03:00", "05:00", "07:00", "09:00", "11:00", "13:00", "15:00", "17:00", "19:00", "21:00", "23:00" };
        double[] rwTurb = { 52.6, 51.4, 53.7, 50.4, 70.8, 73, 69.7, 71.1, 65.4, 68.5, 60.1, 65.3 };
        for (var i = 0; i < rwTimes.Length; i++) Add(887, rwTimes[i], rwTurb[i]);
        Add(888, "09:00", 7.67); Add(888, "21:00", 7.55);
        Add(889, "21:00", 102);
        Add(893, "09:00", 2.78);
        Add(8503, "21:00", 28.5);
        Add(ClarifierSummaryModule.RwTss, "05:00", 46.6);

        // jar test: PACl column K..P, alum not run that day (blank cells → no value)
        double[] paclDose = { 4, 6, 8, 10, 12, 14 }, paclTurb = { 3.6, 2.6, 2.1, 1.6, 1.7, 1.4 };
        int[] doseIds = { 8045, 8050, 8055, 8060, 8065, 8070 }, turbIds = { 8046, 8051, 8056, 8061, 8066, 8071 };
        for (var i = 0; i < 6; i++) { Add(doseIds[i], "09:00", paclDose[i]); Add(turbIds[i], "09:00", paclTurb[i]); }
        Add(954, "09:00", 8); // alum jar dose header exists, but no turbidity
        Add(ClarifierSummaryModule.JarPaclTime, "09:00", 6, "06.00");
        Add(8075, "09:00", null, "4 - 6");
        Add(99998, "09:00", null, "-");

        double[] pacl = { 15.399, 15.685, 16.718, 18.892 }, pre = { 2.06, 2.098, 1.776, 1.8 };
        for (var i = 0; i < 4; i++)
        {
            Add(ClarifierSummaryModule.DosePacl[i], "09:00", pacl[i]);
            Add(ClarifierSummaryModule.DosePreCl[i], "09:00", pre[i]);
        }

        // phase 4 (the bad one) in full, phase 1 combined only
        AddSeries(1032, 5.5, 6.1, 4.8, 4.5, 6.0, 5.5);
        AddSeries(1033, 7.06, 7.02, 7.07, 7.00, 7.05, 7.07);
        AddSeries(1034, 88, 89, 87, 86, 89, 89);
        AddSeries(1035, 4.9, 6.4, 4.7, 5.2, 8.1, 5.1);
        AddSeries(1036, 7.10, 7.05, 7.11, 7.10, 7.03, 7.11);
        AddSeries(1037, 88, 89, 85, 84, 89, 90);
        AddSeries(1038, 4.8, 5.4, 3.4, 3.4, 6.7, 5.3);
        Add(1039, "09:00", 1.08);
        AddSeries(1040, 0.08, 0.15, 0.05, 0, 0.09, 0.29);
        AddSeries(1041, 0.52, 0.71, 0.34, 0.64, 0.62, 0.52);
        AddSeries(1002, 3.8, 3.7, 2.4, 3.4, 3.7, 4.0);
    }

    [Fact]
    public void Builds_card_payload_from_one_lab_day()
    {
        SeedOct14();

        var s = ClarifierSummaryModule.Build(_conn)!;

        Assert.Equal("14-10-2569", s.ReportDate);
        Assert.Equal("21:00", s.SampledAt);

        Assert.Equal(12, s.Rw.Turb.Count);
        Assert.Equal(new object[] { "23:00", 65.3 }, s.Rw.Turb[^1]);
        Assert.Equal(7.55, s.Rw.Ph);            // latest of the day, not 09:00
        Assert.Equal(102, s.Rw.Alk);
        Assert.Equal(46.6, s.Rw.Tss);
        Assert.Equal(2.78, s.Rw.Oc);

        Assert.Equal("PACl", s.Jar.Coagulant);
        Assert.Equal("06:00", s.Jar.Time);
        Assert.Equal(new double?[] { 3.6, 2.6, 2.1, 1.6, 1.7, 1.4 }, s.Jar.Turb);
        Assert.Equal((4.0, 6.0), (s.Jar.RecMin!.Value, s.Jar.RecMax!.Value));

        Assert.Equal("PACl", s.Dose.Coagulant);
        Assert.Equal(18.892, s.Dose.Phases[3]);
        Assert.Equal(1.8, s.Dose.PreCl[3]);

        var p4 = s.Phases[3];
        Assert.Equal(4, p4.Phase);
        Assert.Equal(8.1, p4.CwB[4]);
        Assert.Equal(5.3, p4.Cw[5]);
        Assert.Equal(0.29, p4.ResCl[5]);
        Assert.Equal(1.08, p4.Oc);

        var p2 = s.Phases[1];
        Assert.All(p2.Cw, x => Assert.Null(x));   // no rows → nulls, arrays stay aligned with Times
        Assert.Equal(6, p2.Times.Length);
    }

    [Fact]
    public void Serializes_with_the_camelCase_names_ClarifierView_js_reads()
    {
        SeedOct14();
        var json = JsonSerializer.Serialize(ClarifierSummaryModule.Build(_conn), new JsonSerializerOptions(JsonSerializerDefaults.Web));
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.Equal("14-10-2569", root.GetProperty("reportDate").GetString());
        Assert.Equal(65.3, root.GetProperty("rw").GetProperty("turb")[11][1].GetDouble());
        Assert.Equal(4, root.GetProperty("jar").GetProperty("recMin").GetDouble());
        Assert.Equal(8.1, root.GetProperty("phases")[3].GetProperty("cwB")[4].GetDouble());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("phases")[1].GetProperty("cw")[0].ValueKind);
    }

    [Fact]
    public void Uses_latest_day_with_CW_turbidity_unless_a_date_is_given()
    {
        Add(1002, "09:00", 3.1, date: "2026-10-13");
        Add(1002, "01:00", 2.9, date: "2026-10-14");
        Add(887, "03:00", 55, date: "2026-10-15");   // RW only: today's CW not imported yet

        Assert.Equal("14-10-2569", ClarifierSummaryModule.Build(_conn)!.ReportDate);
        Assert.Equal("09:00", ClarifierSummaryModule.Build(_conn, "2026-10-13")!.SampledAt);
        Assert.Null(ClarifierSummaryModule.Build(_conn, "2026-10-15"));
    }

    [Fact]
    public void Falls_back_to_alum_when_only_the_alum_jar_was_run()
    {
        Add(1002, "01:00", 3.0);
        Add(954, "09:00", 10); Add(955, "09:00", 2.2);
        Add(ClarifierSummaryModule.JarAlumTime, "09:00", 5, "05.00");
        Add(99998, "09:00", null, "20 - 24");
        Add(ClarifierSummaryModule.DoseAlum[0], "09:00", 22);

        var s = ClarifierSummaryModule.Build(_conn)!;

        Assert.Equal("Alum", s.Jar.Coagulant);
        Assert.Equal("05:00", s.Jar.Time);
        Assert.Equal((20.0, 24.0), (s.Jar.RecMin!.Value, s.Jar.RecMax!.Value));
        Assert.Equal("Alum", s.Dose.Coagulant);
        Assert.Equal(22, s.Dose.Phases[0]);
    }

    [Theory]
    [InlineData("4 - 6", 4.0, 6.0)]
    [InlineData("12", 12.0, 12.0)]
    [InlineData("2.5-3.5", 2.5, 3.5)]
    [InlineData("-", null, null)]
    [InlineData(null, null, null)]
    public void ParseRange_reads_the_recommended_dose_cell(string? text, double? min, double? max)
    {
        Assert.Equal((min, max), ClarifierSummaryModule.ParseRange(text));
    }

    [Theory]
    [InlineData("06.00", null, "06:00")]
    [InlineData("6:30", null, "06:30")]
    [InlineData(null, 5.0, "05:00")]
    [InlineData("x", 25.0, null)]
    public void ParseClock_handles_text_and_numeric_sheet_times(string? text, double? real, string? expected)
    {
        Assert.Equal(expected, ClarifierSummaryModule.ParseClock(text, real));
    }
}
