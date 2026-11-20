#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    /// <summary>การเติมถัง 1 ถังของรถ 1 เที่ยว (จาก SIDECAR_FILL) + ตันที่ปันส่วนเข้าถังนี้</summary>
    public sealed class ChemFill
    {
        public string Tank { get; set; } = "";
        /// <summary>"AB" (เฟส 1-2) / "CD" (เฟส 3-4) / "" ไม่ทราบ</summary>
        public string Side { get; set; } = "";
        public double? LevelBefore { get; set; }
        public double? LevelAfter { get; set; }
        /// <summary>ตันที่ปันส่วน (มีเครื่องหมาย: ลบ = ล้างถัง)</summary>
        public double Tonnes { get; set; }
        /// <summary>ระดับถังไม่ครบ → ปันเท่ากันทุกถัง (เหมือน TruckSidecar Interpolation)</summary>
        public bool Estimated { get; set; }
        /// <summary>เวลาที่พนักงานกดบันทึกระดับหลังเติม (SIDECAR_FILL.AFTER_AT, yyyy-MM-dd HH:mm:ss) — "" = ไม่มี</summary>
        public string AfterAt { get; set; } = "";
    }

    /// <summary>รถ 1 เที่ยว: WDATA + SIDECAR_UNLOAD (ถ้ามี)</summary>
    public sealed class ChemTrip
    {
        public string Date { get; set; } = "";       // yyyy-MM-dd (ตาม dateField)
        public string TimeIn { get; set; } = "";     // HH:mm
        public string Ticket1 { get; set; } = "";
        public string Truck { get; set; } = "";
        public string ProductCode { get; set; } = "";
        public string ProductName { get; set; } = "";
        public string CompanyName { get; set; } = "";
        public string TypeName { get; set; } = "";
        public double W1 { get; set; }
        public double W2 { get; set; }
        public double NetKg => W1 - W2;
        /// <summary>
        /// เวลาเติมเสร็จจริง (yyyy-MM-dd HH:mm:ss) = เวลาชั่งออก: SIDECAR_UNLOAD.WEIGH_OUT_AT ถ้ามี ไม่งั้น WDATA.DAYOUT+TMOUT
        /// — ฐานการคาดการณ์ระดับถังเหมือน TruckSidecar RecordStore.LatestAfterReadings (ไม่ใช้เวลากดบันทึก เพราะอาจกรอกย้อนหลัง)
        /// </summary>
        public string DoneAt { get; set; } = "";

        public bool HasSidecar { get; set; }
        /// <summary>ALUM / PACL (จาก sidecar หรือรหัสสินค้า) — ว่าง = ไม่ใช่สารช่วยตกตะกอน</summary>
        public string Chemical { get; set; } = "";
        public double? Sg { get; set; }
        public double? TempC { get; set; }
        public string BillBook { get; set; } = "";
        public string BillNo { get; set; } = "";
        public bool IsWash { get; set; }
        public List<ChemFill> Fills { get; } = new();

        /// <summary>ปริมาตร ลบ.ม. = |สุทธิ| ÷ ถ.พ. ÷ 1000</summary>
        public double? VolumeM3 => Sg is > 0 ? Math.Abs(NetKg) / Sg.Value / 1000.0 : null;
    }

    /// <summary>ยอดรวมของสาร × ฝั่งถัง</summary>
    public sealed record ChemSideTotal(string Chemical, string Side, int Trips, double Tonnes, bool Estimated);

    public static class ChemReportData
    {
        // WDATA.PRODUCT → สาร (เหมือน productMap ใน TruckSidecar config.json)
        private static readonly Dictionary<string, string> ProductChemical = new(StringComparer.OrdinalIgnoreCase)
        {
            ["01"] = "ALUM",
            ["03"] = "PACL",
        };

        /// <summary>ถัง A/B จ่ายเฟส 1-2, ถัง C/D จ่ายเฟส 3-4</summary>
        public static string SideOf(string tank)
        {
            var last = (tank ?? "").Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries).LastOrDefault() ?? "";
            return last.ToUpperInvariant() switch
            {
                "A" or "B" => "AB",
                "C" or "D" => "CD",
                _ => "",
            };
        }

        public static string SideLabel(string side) => side switch
        {
            "AB" => "A+B (เฟส 1-2)",
            "CD" => "C+D (เฟส 3-4)",
            _ => "ไม่ระบุถัง",
        };

        public static List<ChemTrip> Load(string dbPath, DateTime start, DateTime end, string dateField,
                                          string? productCode, string? companyCode)
        {
            if (dateField != "DAYIN" && dateField != "DAYOUT") dateField = "DAYIN";

            using var conn = SqliteUtil.OpenReadOnly(dbPath);
            // chem.db รุ่นเก่า (ก่อน sidecar) ไม่มี WDATA.TICKET1 / ตาราง SIDECAR_* → แสดงแค่ข้อมูลชั่ง
            bool hasTicket = SqliteUtil.ColumnExists(conn, "WDATA", "TICKET1");
            bool hasSidecar = hasTicket && SqliteUtil.TableExists(conn, "SIDECAR_UNLOAD");
            bool hasFill = hasSidecar && SqliteUtil.TableExists(conn, "SIDECAR_FILL");
            bool hasKind = hasSidecar && SqliteUtil.ColumnExists(conn, "SIDECAR_UNLOAD", "KIND");
            bool hasAfterAt = hasFill && SqliteUtil.ColumnExists(conn, "SIDECAR_FILL", "AFTER_AT");

            var sql =
                "SELECT \n" +
                $"  w.{dateField} AS d, w.TMIN, {(hasTicket ? "w.TICKET1" : "NULL")} AS TICKET1,\n" +
                "  w.PRODUCT AS ProductCode, p.NAME AS ProductName,\n" +
                "  co.NAME AS CompanyName,\n" +
                "  w.TRUCK,\n" +
                "  ct.NAME AS CartypeName,\n" +
                "  w.W1, w.W2, w.DAYOUT AS DOUT, w.TMOUT" +
                (hasSidecar
                    ? ",\n  u.ID AS UID, u.CHEMICAL, u.SG, u.TEMP_C, u.BILL_BOOK, u.BILL_NO, u.WEIGH_OUT_AT" + (hasKind ? ", u.KIND" : ", NULL AS KIND") + "\n"
                    : "\n") +
                "FROM WDATA AS w\n" +
                "LEFT JOIN CARTYPE AS ct ON w.CARTYPE = ct.CODE\n" +
                "LEFT JOIN COMPANY AS co ON w.COMPANY = co.CODE\n" +
                "LEFT JOIN PRODUCT AS p ON w.PRODUCT = p.CODE\n" +
                (hasSidecar ? "LEFT JOIN SIDECAR_UNLOAD AS u ON u.TICKET1 = w.TICKET1\n" : "") +
                "WHERE w.STAT = $stat\n" +
                $"  AND w.{dateField} BETWEEN $d1 AND $d2\n";

            if (!string.IsNullOrWhiteSpace(productCode)) sql += "  AND w.PRODUCT = $prod\n";
            if (!string.IsNullOrWhiteSpace(companyCode)) sql += "  AND w.COMPANY = $comp\n";
            sql += $"ORDER BY w.{dateField} ASC, w.TMIN ASC;";

            var trips = new List<ChemTrip>();
            var byUnload = new Dictionary<string, ChemTrip>(StringComparer.OrdinalIgnoreCase);

            using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = sql;
                cmd.Parameters.AddWithValue("$stat", "2");
                cmd.Parameters.AddWithValue("$d1", start.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
                cmd.Parameters.AddWithValue("$d2", end.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
                if (!string.IsNullOrWhiteSpace(productCode)) cmd.Parameters.AddWithValue("$prod", productCode);
                if (!string.IsNullOrWhiteSpace(companyCode)) cmd.Parameters.AddWithValue("$comp", companyCode);

                using var rdr = cmd.ExecuteReader();
                while (rdr.Read())
                {
                    var t = new ChemTrip
                    {
                        Date = Str(rdr["d"]),
                        TimeIn = HhMm(Str(rdr["TMIN"])),
                        Ticket1 = Str(rdr["TICKET1"]),
                        Truck = Str(rdr["TRUCK"]),
                        ProductCode = Str(rdr["ProductCode"]),
                        ProductName = Str(rdr["ProductName"]),
                        CompanyName = Str(rdr["CompanyName"]),
                        TypeName = Str(rdr["CartypeName"]),
                        W1 = Num(rdr["W1"]) ?? 0,
                        W2 = Num(rdr["W2"]) ?? 0,
                    };
                    var dOut = Str(rdr["DOUT"]);
                    var tOut = Str(rdr["TMOUT"]);
                    if (dOut.Length > 0 && tOut.Length > 0) t.DoneAt = $"{dOut} {(tOut.Length == 5 ? tOut + ":00" : tOut)}";

                    var uid = hasSidecar ? Str(rdr["UID"]) : "";
                    if (uid.Length > 0)
                    {
                        t.HasSidecar = true;
                        t.Chemical = Str(rdr["CHEMICAL"]).ToUpperInvariant();
                        t.Sg = Num(rdr["SG"]);
                        t.TempC = Num(rdr["TEMP_C"]);
                        t.BillBook = Str(rdr["BILL_BOOK"]);
                        t.BillNo = Str(rdr["BILL_NO"]);
                        var wOut = Str(rdr["WEIGH_OUT_AT"]);
                        if (wOut.Length > 0) t.DoneAt = wOut;
                        var kind = Str(rdr["KIND"]);
                        t.IsWash = kind.Length > 0 ? kind.Equals("wash", StringComparison.OrdinalIgnoreCase) : t.NetKg < 0;
                        byUnload[uid] = t;
                    }
                    if (t.Chemical.Length == 0 && ProductChemical.TryGetValue(t.ProductCode, out var chem))
                        t.Chemical = chem;

                    trips.Add(t);
                }
            }

            if (hasFill && byUnload.Count > 0)
            {
                using var cmd = conn.CreateCommand();
                var names = new List<string>();
                int i = 0;
                foreach (var id in byUnload.Keys)
                {
                    var n = "$u" + (i++).ToString(CultureInfo.InvariantCulture);
                    names.Add(n);
                    cmd.Parameters.AddWithValue(n, id);
                }
                cmd.CommandText =
                    $"SELECT UNLOAD_ID, TANK, LEVEL_BEFORE, LEVEL_AFTER, {(hasAfterAt ? "AFTER_AT" : "NULL")} AS AFTER_AT FROM SIDECAR_FILL " +
                    $"WHERE UNLOAD_ID IN ({string.Join(",", names)}) ORDER BY UNLOAD_ID, SEQ;";

                using var rdr = cmd.ExecuteReader();
                while (rdr.Read())
                {
                    if (!byUnload.TryGetValue(Str(rdr["UNLOAD_ID"]), out var t)) continue;
                    var tank = Str(rdr["TANK"]);
                    t.Fills.Add(new ChemFill
                    {
                        Tank = tank,
                        Side = SideOf(tank),
                        LevelBefore = Num(rdr["LEVEL_BEFORE"]),
                        LevelAfter = Num(rdr["LEVEL_AFTER"]),
                        AfterAt = Str(rdr["AFTER_AT"]),
                    });
                }
            }

            foreach (var t in trips) Allocate(t);
            return trips;
        }

        /// <summary>
        /// ปันน้ำหนักสุทธิเข้าแต่ละถัง — เหมือน TruckSidecar Interpolation.Allocate:
        /// ตามปริมาตรที่เปลี่ยน (รับ: หลัง − ก่อน, ล้างถัง: ก่อน − หลัง);
        /// ระดับไม่ครบ / ปริมาตรรวมไม่บวก → ปันเท่ากันทุกถังและติดธง Estimated
        /// </summary>
        public static void Allocate(ChemTrip t)
        {
            if (t.Fills.Count == 0) return;
            double netTonnes = t.NetKg / 1000.0;

            double Vol(ChemFill f) => t.IsWash
                ? (f.LevelBefore ?? 0) - (f.LevelAfter ?? 0)
                : (f.LevelAfter ?? 0) - (f.LevelBefore ?? 0);

            bool complete = t.Fills.All(f => f.LevelBefore != null && f.LevelAfter != null);
            double totalVol = t.Fills.Select(Vol).Where(v => v > 0).Sum();

            foreach (var f in t.Fills)
            {
                if (complete && totalVol > 0)
                {
                    var v = Vol(f);
                    f.Tonnes = v > 0 ? Math.Round(netTonnes * v / totalVol, 3) : 0;
                    f.Estimated = false;
                }
                else
                {
                    f.Tonnes = Math.Round(netTonnes / t.Fills.Count, 3);
                    f.Estimated = true;
                }
            }
        }

        /// <summary>ยอดรวมตามสาร × ฝั่ง (AB/CD) — รถที่ไม่มีบันทึกถังรวมไว้ที่ฝั่ง ""</summary>
        public static List<ChemSideTotal> Summarize(IEnumerable<ChemTrip> trips)
        {
            var parts = new List<(string Chem, string Side, ChemTrip Trip, double Tonnes, bool Est)>();
            foreach (var t in trips.Where(x => x.Chemical.Length > 0))
            {
                if (t.Fills.Count == 0)
                    parts.Add((t.Chemical, "", t, t.NetKg / 1000.0, false));
                else
                    foreach (var f in t.Fills)
                        parts.Add((t.Chemical, f.Side, t, f.Tonnes, f.Estimated));
            }

            return parts
                .GroupBy(p => (p.Chem, p.Side))
                .Select(g => new ChemSideTotal(
                    g.Key.Chem, g.Key.Side,
                    g.Select(p => p.Trip).Distinct().Count(),
                    Math.Round(g.Sum(p => p.Tonnes), 3),
                    g.Any(p => p.Est)))
                .OrderBy(x => x.Chemical, StringComparer.OrdinalIgnoreCase)
                .ThenBy(x => x.Side.Length == 0 ? "ZZ" : x.Side, StringComparer.Ordinal)
                .ToList();
        }

        private static string Str(object? v) => v == null || v == DBNull.Value ? "" : (v.ToString() ?? "").Trim();

        private static double? Num(object? v)
        {
            if (v == null || v == DBNull.Value) return null;
            if (v is double d) return d;
            if (v is long l) return l;
            if (double.TryParse(v.ToString(), NumberStyles.Any, CultureInfo.InvariantCulture, out var x)) return x;
            return null;
        }

        private static string HhMm(string s) => s.Length >= 5 ? s.Substring(0, 5) : s;
    }
}
