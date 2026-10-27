#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using ClosedXML.Excel;

namespace Uroboros
{
    /// <summary>
    /// F-MS-HACCP-กผจ-29 REV04 "ใบตรวจรับและนำส่งสารช่วยตกตะกอน" — 1 sheet ต่อ วัน × สาร
    /// แถวข้อมูลเริ่มแถว 6 (แม่แบบมี 12 แถว ถึงแถว 17; เกินจะแทรกแถวเพิ่ม), สรุปที่ B18, หมายเหตุแถว 20
    /// รถเติมหลายถัง = 1 แถวต่อถัง ไม่ merge: แถวแรกมีข้อมูลรถครบ แถวถัดไปเติมเฉพาะ ถัง/ระดับ/ตันที่ปันส่วน
    /// </summary>
    public static class ChemF29Export
    {
        public const string TemplateRelativePath = "templates/F-29_REV04.xlsx";

        private const int FirstDataRow = 6;
        private const int TemplateDataRows = 12;   // แถว 6..17
        private const int SummaryRow = 18;         // B18 (เลื่อนลงถ้าแทรกแถว)
        private const int NoteRow = 20;

        private static readonly string[] ThaiMonths =
        {
            "มกราคม", "กุมภาพันธ์", "มีนาคม", "เมษายน", "พฤษภาคม", "มิถุนายน",
            "กรกฎาคม", "สิงหาคม", "กันยายน", "ตุลาคม", "พฤศจิกายน", "ธันวาคม",
        };

        public static string TemplatePath(string baseDir) => Path.Combine(baseDir, TemplateRelativePath);

        public static byte[] Build(string templatePath, IReadOnlyList<ChemTrip> trips)
        {
            if (!File.Exists(templatePath))
                throw new FileNotFoundException("F-29 template not found.", templatePath);

            using var wb = new XLWorkbook(templatePath);
            var tpl = wb.Worksheet(1);

            var groups = trips
                .Where(t => t.Chemical.Length > 0)
                .GroupBy(t => (t.Date, t.Chemical))
                .OrderBy(g => g.Key.Date, StringComparer.Ordinal)
                .ThenBy(g => g.Key.Chemical, StringComparer.Ordinal)
                .ToList();

            if (groups.Count == 0)
                throw new InvalidOperationException("ไม่มีข้อมูลรับสารช่วยตกตะกอน (ALUM/PACL) ในช่วงวันที่ที่เลือก");

            foreach (var g in groups)
            {
                var ws = tpl.CopyTo(SheetName(g.Key.Date, g.Key.Chemical));
                FillSheet(ws, g.Key.Date, g.ToList());
            }

            tpl.Delete();
            wb.Worksheet(1).SetTabActive();

            using var ms = new MemoryStream();
            wb.SaveAs(ms);
            return ms.ToArray();
        }

        private static void FillSheet(IXLWorksheet ws, string date, List<ChemTrip> trips)
        {
            var productName = trips.Select(t => t.ProductName).FirstOrDefault(n => n.Length > 0) ?? trips[0].Chemical;

            ws.Cell("B1").Value = $"ใบตรวจรับและนำส่งสารช่วยตกตะกอน ({productName}) เฟส 1-4";
            ws.Cell("B2").Value = ThaiDateLine(date);

            int lines = trips.Sum(t => Math.Max(1, t.Fills.Count));
            int extra = Math.Max(0, lines - TemplateDataRows);
            if (extra > 0)
            {
                var last = ws.Row(FirstDataRow + TemplateDataRows - 1);
                last.InsertRowsBelow(extra);
                for (int i = 1; i <= extra; i++)
                    ws.Row(FirstDataRow + TemplateDataRows - 1 + i).Height = last.Height;
            }

            int r = FirstDataRow;
            int no = 0;
            foreach (var t in trips)
            {
                no++;
                // ข้อมูลรถ (แถวแรกเท่านั้น)
                ws.Cell(r, "B").Value = no;
                ws.Cell(r, "C").Value = t.TimeIn;
                ws.Cell(r, "D").Value = t.Truck;
                SetNum(ws.Cell(r, "E"), t.Sg, "0.00");
                SetNum(ws.Cell(r, "F"), t.TempC, "0.0");
                SetNum(ws.Cell(r, "G"), t.VolumeM3, "0.00");
                ws.Cell(r, "K").Value = t.BillBook == "-" ? "" : t.BillBook;
                ws.Cell(r, "L").Value = t.BillNo;
                SetNum(ws.Cell(r, "M"), t.W1 / 1000.0, "0.000");
                SetNum(ws.Cell(r, "N"), t.W2 / 1000.0, "0.000");

                if (t.Fills.Count == 0)
                {
                    SetNum(ws.Cell(r, "O"), t.NetKg / 1000.0, "0.000");
                    r++;
                    continue;
                }

                // ข้อมูลต่อถัง (ทุกแถว)
                foreach (var f in t.Fills)
                {
                    ws.Cell(r, "H").Value = TankLetter(f.Tank) + (t.IsWash ? " (ล้าง)" : "");
                    SetNum(ws.Cell(r, "I"), f.LevelBefore, "0.0");
                    SetNum(ws.Cell(r, "J"), f.LevelAfter, "0.0");
                    var o = ws.Cell(r, "O");
                    SetNum(o, f.Tonnes, "0.000");
                    if (f.Estimated)
                        o.CreateComment().AddText("ประมาณการ: ระดับถังไม่ครบ ปันน้ำหนักเท่ากันทุกถัง");
                    r++;
                }
            }

            // สรุป
            var tripsWithChem = trips.Count;
            double totalVol = trips.Sum(t => t.VolumeM3 ?? 0);
            double totalTon = trips.Sum(t => t.NetKg) / 1000.0;
            int summaryRow = SummaryRow + extra;
            ws.Cell(summaryRow, "B").Value =
                $"สรุป  ส่งรวม จำนวน {tripsWithChem} เที่ยว   ปริมาณสารช่วยตกตะกอนรวม {totalVol:0.00}  ลูกบาศก์เมตร   น้ำหนักรวม {totalTon:0.000} ตัน";

            // หมายเหตุ: 1 บรรทัดต่อฝั่งถัง บนเส้นประใต้ป้าย (ข้อความยาวจะถูกตัดที่ cell merge H:J)
            var notes = ChemReportData.Summarize(trips)
                .Select(s => $"{ChemReportData.SideLabel(s.Side)}: {(s.Estimated ? "≈" : "")}{s.Tonnes:0.000} ตัน ({s.Trips} เที่ยว)")
                .ToList();
            if (trips.Any(t => t.Fills.Any(f => f.Estimated))) notes.Add("≈ = ประมาณการ (ระดับถังไม่ครบ ปันเท่ากันทุกถัง)");
            var noTank = trips.Where(t => t.Fills.Count == 0).Select(t => t.Truck).ToList();
            if (noTank.Count > 0) notes.Add("ไม่มีบันทึกถัง: " + string.Join(", ", noTank));

            for (int i = 0; i < notes.Count; i++)
            {
                var c = ws.Cell(NoteRow + extra + 1 + i, "C");
                c.Value = notes[i];
                c.Style.Alignment.WrapText = false;
                c.Style.Alignment.Horizontal = XLAlignmentHorizontalValues.Left;
            }
        }

        private static void SetNum(IXLCell cell, double? v, string fmt)
        {
            if (v is not { } x) { cell.Value = Blank.Value; return; }
            cell.Value = x;
            cell.Style.NumberFormat.Format = fmt;
        }

        private static string TankLetter(string tank)
            => (tank ?? "").Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries).LastOrDefault() ?? "";

        internal static string ThaiDateLine(string ymd)
        {
            if (!DateTime.TryParseExact(ymd, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var d))
                return $"วันที่ {ymd}";
            return $"วันที่ {d.Day} เดือน {ThaiMonths[d.Month - 1]} พ.ศ. {d.Year + 543}";
        }

        private static string SheetName(string date, string chem)
        {
            var name = $"{date} {chem}";
            foreach (var ch in new[] { ':', '\\', '/', '?', '*', '[', ']' }) name = name.Replace(ch, '_');
            return name.Length > 31 ? name.Substring(0, 31) : name;
        }
    }
}
