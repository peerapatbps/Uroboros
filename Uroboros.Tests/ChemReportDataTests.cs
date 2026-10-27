using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using ClosedXML.Excel;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

public sealed class ChemReportDataTests : IDisposable
{
    private readonly string _db = Path.Combine(Path.GetTempPath(), $"chem_report_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { File.Delete(_db); } catch { }
    }

    // ------------------------------------------------------------- fixture

    private void CreateDb(bool withSidecar = true)
    {
        using var c = new SqliteConnection($"Data Source={_db};Pooling=False");
        c.Open();
        Exec(c, @"
CREATE TABLE PRODUCT (CODE TEXT, NAME TEXT);
CREATE TABLE COMPANY (CODE TEXT, NAME TEXT);
CREATE TABLE CARTYPE (CODE TEXT, NAME TEXT);
CREATE TABLE WDATA (STAT TEXT, TRUCK TEXT, CARTYPE TEXT, COMPANY TEXT, PRODUCT TEXT, DAYIN TEXT, TMIN TEXT, W1 REAL,
                    DAYOUT TEXT, TMOUT TEXT, W2 REAL, TICKET1 TEXT, TICKET2 TEXT);
INSERT INTO PRODUCT VALUES ('03','PACl'),('02','ทั่วไป');
INSERT INTO COMPANY VALUES ('05','สยามเอเซีย');
INSERT INTO CARTYPE VALUES ('1','ชั่งรับ');");
        if (withSidecar)
            Exec(c, @"
CREATE TABLE SIDECAR_UNLOAD (ID TEXT PRIMARY KEY, TICKET1 TEXT, TICKET2 TEXT, PLATE TEXT, CHEMICAL TEXT, PRODUCT TEXT, SOURCE TEXT,
  WEIGH_IN_AT TEXT, W1 REAL, WEIGH_OUT_AT TEXT, W2 REAL, NET_KG REAL, SG REAL, TEMP_C REAL, BILL_BOOK TEXT, BILL_NO TEXT,
  IS_COMPLETE INTEGER, VERSION INTEGER, CREATED_AT TEXT, CREATED_BY TEXT, UPDATED_AT TEXT, UPDATED_BY TEXT, SYNCED INTEGER);
CREATE TABLE SIDECAR_FILL (UNLOAD_ID TEXT NOT NULL, SEQ INTEGER, TANK TEXT, LEVEL_BEFORE REAL, LEVEL_AFTER REAL, AFTER_AT TEXT);");
    }

    private void AddTrip(string day, string time, string ticket, string truck, double w1, double w2,
                         string product = "03", (string tank, double? before, double? after)[]? fills = null, double sg = 1.2)
    {
        using var c = new SqliteConnection($"Data Source={_db};Pooling=False");
        c.Open();
        Exec(c, $"INSERT INTO WDATA VALUES ('2','{truck}','1','05','{product}','{day}','{time}',{w1},'{day}','{time}',{w2},'{ticket}','x');");
        if (fills == null) return;
        var id = "u" + ticket;
        Exec(c, $"INSERT INTO SIDECAR_UNLOAD (ID,TICKET1,PLATE,CHEMICAL,PRODUCT,SG,TEMP_C,BILL_BOOK,BILL_NO,NET_KG) " +
                $"VALUES ('{id}','{ticket}','{truck}','PACL','{product}',{sg},30,'-','69342',{w1 - w2});");
        int seq = 0;
        foreach (var (tank, before, after) in fills)
            Exec(c, $"INSERT INTO SIDECAR_FILL VALUES ('{id}',{++seq},'{tank}',{Sql(before)},{Sql(after)},'');");
    }

    private static string Sql(double? v) => v?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "NULL";

    private static void Exec(SqliteConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private List<ChemTrip> Load(string d1 = "2026-10-12", string d2 = "2026-10-12")
        => ChemReportData.Load(_db, Ymd(d1), Ymd(d2), "DAYIN", null, null);

    // invariant: this machine's culture is th-TH (Buddhist calendar)
    private static DateTime Ymd(string s)
        => DateTime.ParseExact(s, "yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);

    // ------------------------------------------------------------- allocation

    [Fact]
    public void TwoTanks_SplitByLevelDelta_AcrossSides()
    {
        CreateDb();
        AddTrip("2026-10-12", "13:32:06", "14888", "82-3150", 24920, 10315,
            fills: new (string, double?, double?)[] { ("PACL A", 17.5, 22.3), ("PACL C", 16.5, 25.0) });

        var t = Assert.Single(Load());
        Assert.True(t.HasSidecar);
        Assert.Equal("PACL", t.Chemical);
        Assert.Equal("13:32", t.TimeIn);
        Assert.Equal(2, t.Fills.Count);
        Assert.Equal("AB", t.Fills[0].Side);
        Assert.Equal("CD", t.Fills[1].Side);
        // 14.605 t × 4.8/13.3 , × 8.5/13.3
        Assert.Equal(5.271, t.Fills[0].Tonnes, 3);
        Assert.Equal(9.334, t.Fills[1].Tonnes, 3);
        Assert.All(t.Fills, f => Assert.False(f.Estimated));
        Assert.Equal(14.605 / 1.2, t.VolumeM3!.Value, 6);
    }

    [Fact]
    public void IncompleteLevels_EqualSplit_Estimated()
    {
        CreateDb();
        AddTrip("2026-10-12", "08:00:00", "1", "55-0703", 24000, 10000,
            fills: new (string, double?, double?)[] { ("PACL B", 10, null), ("PACL D", 5, 15) });

        var t = Assert.Single(Load());
        Assert.All(t.Fills, f => { Assert.True(f.Estimated); Assert.Equal(7.0, f.Tonnes, 3); });
    }

    [Fact]
    public void Wash_NegativeNet_SplitByLevelDrop()
    {
        CreateDb();
        AddTrip("2026-10-12", "08:00:00", "1", "55-0703", 10000, 12000,
            fills: new (string, double?, double?)[] { ("PACL A", 10, 8) });

        var t = Assert.Single(Load());
        Assert.True(t.IsWash);
        Assert.Equal(-2.0, t.Fills[0].Tonnes, 3);
    }

    [Fact]
    public void Summary_PerSide_AndUnassigned()
    {
        CreateDb();
        AddTrip("2026-10-12", "06:00:00", "1", "T1", 24000, 10000, fills: new (string, double?, double?)[] { ("PACL A", 10, 20) });
        AddTrip("2026-10-12", "07:00:00", "2", "T2", 24000, 10000, fills: new (string, double?, double?)[] { ("PACL B", 10, 15), ("PACL D", 10, 15) });
        AddTrip("2026-10-12", "08:00:00", "3", "T3", 20000, 10000);                       // no sidecar record
        AddTrip("2026-10-12", "09:00:00", "4", "T4", 20000, 10000, product: "02");        // ทั่วไป → not a coagulant

        var trips = Load();
        Assert.Equal(4, trips.Count);
        var sum = ChemReportData.Summarize(trips);

        var ab = sum.Single(s => s.Side == "AB");
        var cd = sum.Single(s => s.Side == "CD");
        var none = sum.Single(s => s.Side == "");
        Assert.Equal((2, 21.0), (ab.Trips, ab.Tonnes));
        Assert.Equal((1, 7.0), (cd.Trips, cd.Tonnes));
        Assert.Equal((1, 10.0), (none.Trips, none.Tonnes));
        Assert.Equal(3, sum.Count);
    }

    [Fact]
    public void OldDbWithoutSidecarTables_StillLoads()
    {
        CreateDb(withSidecar: false);
        AddTrip("2026-10-12", "06:00:00", "1", "T1", 24000, 10000);
        var t = Assert.Single(Load());
        Assert.False(t.HasSidecar);
        Assert.Equal("PACL", t.Chemical);   // from product code
        Assert.Empty(t.Fills);
    }

    [Fact]
    public void PreSidecarDb_WithoutTicketColumn_StillLoads()
    {
        using (var c = new SqliteConnection($"Data Source={_db};Pooling=False"))
        {
            c.Open();
            Exec(c, @"
CREATE TABLE PRODUCT (CODE TEXT, NAME TEXT); CREATE TABLE COMPANY (CODE TEXT, NAME TEXT); CREATE TABLE CARTYPE (CODE TEXT, NAME TEXT);
CREATE TABLE WDATA (STAT TEXT, TRUCK TEXT, CARTYPE TEXT, COMPANY TEXT, PRODUCT TEXT, DAYIN TEXT, TMIN TEXT, W1 REAL, DAYOUT TEXT, TMOUT TEXT, W2 REAL);
INSERT INTO WDATA VALUES ('2','T1','1','05','03','2026-10-12','06:00:00',24000,'2026-10-12','07:00:00',10000);");
        }
        var t = Assert.Single(Load());
        Assert.Equal(14000, t.NetKg);
        Assert.False(t.HasSidecar);
    }

    [Fact]
    public void MediaChemDb_NewerThanPointerSnapshot_Wins()
    {
        var baseDir = Path.Combine(Path.GetTempPath(), $"uro_media_{Guid.NewGuid():N}");
        var media = Path.Combine(baseDir, "media");
        Directory.CreateDirectory(media);
        try
        {
            var snap = Path.Combine(media, "chem_20260612_233511.db");
            var plain = Path.Combine(media, "chem.db");
            File.WriteAllText(snap, "");
            File.WriteAllText(plain, "");
            File.WriteAllText(Path.Combine(media, "chem.current.txt"), "chem_20260612_233511.db");

            File.SetLastWriteTimeUtc(snap, new DateTime(2026, 6, 12, 0, 0, 0, DateTimeKind.Utc));
            File.SetLastWriteTimeUtc(plain, new DateTime(2026, 10, 12, 0, 0, 0, DateTimeKind.Utc));
            Assert.Equal(plain, LookupHandlers.ResolveMediaChemDb(baseDir));

            // snapshot ใหม่กว่า (ดาวน์โหลดจาก Drive) → ใช้ตาม pointer
            File.SetLastWriteTimeUtc(snap, new DateTime(2026, 10, 13, 0, 0, 0, DateTimeKind.Utc));
            Assert.Equal(snap, LookupHandlers.ResolveMediaChemDb(baseDir));
        }
        finally { try { Directory.Delete(baseDir, true); } catch { } }
    }

    // ------------------------------------------------------------- F-29 export

    private static string Template => ChemF29Export.TemplatePath(AppContext.BaseDirectory);

    [Fact]
    public void F29_SheetPerDay_InsertsRows_ContinuationRowsOnlyTankColumns()
    {
        CreateDb();
        // day 1: 13 trucks, one of them fills 2 tanks → 14 lines (> 12 template rows)
        for (int i = 0; i < 13; i++)
        {
            var fills = i == 0
                ? new (string, double?, double?)[] { ("PACL A", 17.5, 22.3), ("PACL C", 16.5, 25.0) }
                : new (string, double?, double?)[] { ("PACL B", 10, 20) };
            AddTrip("2026-10-11", $"{6 + i:00}:00:00", $"1{i:00}", $"T{i}", 24000, 10000, fills: fills);
        }
        AddTrip("2026-10-12", "06:00:00", "200", "X1", 24000, 10000, fills: new (string, double?, double?)[] { ("PACL D", 5, 15) });

        var bytes = ChemF29Export.Build(Template, Load("2026-10-11", "2026-10-12"));
        using var wb = new XLWorkbook(new MemoryStream(bytes));

        Assert.Equal(new[] { "2026-10-11 PACL", "2026-10-12 PACL" }, wb.Worksheets.Select(w => w.Name).ToArray());

        var ws = wb.Worksheet("2026-10-11 PACL");
        Assert.Contains("(PACl) เฟส 1-4", ws.Cell("B1").GetString());
        Assert.Equal("วันที่ 11 เดือน ตุลาคม พ.ศ. 2569", ws.Cell("B2").GetString());

        // first truck: row 6 full, row 7 only tank columns
        Assert.Equal(1, ws.Cell("B6").GetValue<int>());
        Assert.Equal("A", ws.Cell("H6").GetString());
        Assert.Equal("C", ws.Cell("H7").GetString());
        Assert.True(ws.Cell("B7").IsEmpty());
        Assert.True(ws.Cell("M7").IsEmpty());
        Assert.Equal(25.0, ws.Cell("J7").GetValue<double>());
        Assert.Equal(2, ws.Cell("B8").GetValue<int>());

        // 14 lines → 2 rows inserted → summary moved 18 → 20, column O sums to net
        Assert.StartsWith("สรุป  ส่งรวม จำนวน 13 เที่ยว", ws.Cell("B20").GetString());
        Assert.Contains("น้ำหนักรวม 182.000 ตัน", ws.Cell("B20").GetString());
        double oSum = Enumerable.Range(6, 14).Sum(r => ws.Cell(r, "O").GetValue<double>());
        Assert.Equal(182.0, oSum, 3);
        // truck 0: 14 t split A 4.8 / C 8.5 m³ → 5.053 / 8.947; 12 trucks × 14 t into B
        Assert.Equal("A+B (เฟส 1-2): 173.053 ตัน (13 เที่ยว)", ws.Cell("C23").GetString());
        Assert.Equal("C+D (เฟส 3-4): 8.947 ตัน (1 เที่ยว)", ws.Cell("C24").GetString());
        Assert.Equal("หมายเหตุ", ws.Cell("B22").GetString());
    }

    /// <summary>
    /// Opt-in: CHEM_REPORT_SAMPLE_DB = a real chem.db (opened read-only), CHEM_REPORT_SAMPLE_DAY = yyyy-MM-dd,
    /// writes F-29 xlsx next to the test output (or CHEM_REPORT_SAMPLE_OUT) for eyeballing.
    /// </summary>
    [Fact]
    public void F29_LiveSample_OptIn()
    {
        var db = Environment.GetEnvironmentVariable("CHEM_REPORT_SAMPLE_DB");
        if (string.IsNullOrWhiteSpace(db) || !File.Exists(db)) return;
        var day = Environment.GetEnvironmentVariable("CHEM_REPORT_SAMPLE_DAY") ?? "2026-10-12";
        var outPath = Environment.GetEnvironmentVariable("CHEM_REPORT_SAMPLE_OUT")
                      ?? Path.Combine(AppContext.BaseDirectory, $"F-29_sample_{day}.xlsx");

        var trips = ChemReportData.Load(db, Ymd(day), Ymd(day), "DAYIN", null, null);
        Assert.NotEmpty(trips);
        File.WriteAllBytes(outPath, ChemF29Export.Build(Template, trips));
    }

    [Fact]
    public void F29_NoCoagulantRows_Throws()
    {
        CreateDb();
        AddTrip("2026-10-12", "06:00:00", "1", "T1", 24000, 10000, product: "02");
        Assert.Throws<InvalidOperationException>(() => ChemF29Export.Build(Template, Load()));
    }
}
