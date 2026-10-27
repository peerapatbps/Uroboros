using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

/// <summary>
/// GET /api/clarifier/summary[?date=yyyy-MM-dd] — BellBeast MHxViewer "Clarifier" card.
/// One LAB day (lab_import_daily, filled by DailyLabImporter from the daily LAB sheet):
/// RW load, coagulant dose vs jar test, and per phase CW A/B/combined turbidity, pH, alkalinity,
/// Res Cl2, OC and FW turbidity. Without ?date it uses the latest day that has CW turbidity.
/// Payload contract is mirrored in BellBeast wwwroot/js/ClarifierView.js.
/// </summary>
public static class ClarifierSummaryModule
{
    // CW/FW are sampled every 4 h (lab_mapping fixed_series 01:00 / 240 min)
    internal static readonly string[] CwTimes = { "01:00", "05:00", "09:00", "13:00", "17:00", "21:00" };

    // RW (2-hourly)
    private const int RwTurb = 887, RwPh = 888, RwAlk = 889, RwOc = 893, RwTemp = 8503;

    // synthetic ids added to config_/lab_mapping.json for cells that had no Aquadat config id
    internal const int RwTss = 99901;           // M21  (TSS of RW, sampled at M20 time)
    internal const int JarAlumTime = 99902;     // C23  ("05.00")
    internal const int JarPaclTime = 99903;     // J23  ("06.00")
    internal static readonly int[] DoseAlum = { 99911, 99912, 99913, 99914 };   // X4..AA4  daily dosage in plant, phase 1..4
    internal static readonly int[] DosePacl = { 99921, 99922, 99923, 99924 };   // X5..AA5
    internal static readonly int[] DosePreCl = { 99941, 99942, 99943, 99944 };  // X7..AA7

    // jar test columns 1..6
    private static readonly int[] JarAlumDose = { 954, 959, 964, 969, 974, 979 };
    private static readonly int[] JarAlumTurb = { 955, 960, 965, 970, 975, 980 };
    private static readonly int[] JarPaclDose = { 8045, 8050, 8055, 8060, 8065, 8070 };
    private static readonly int[] JarPaclTurb = { 8046, 8051, 8056, 8061, 8066, 8071 };
    private const int RecPacl12 = 8075, RecPacl34 = 8076, RecAlum12 = 99998, RecAlum34 = 99999;

    internal sealed record PhaseIds(int Phase, int CwATurb, int CwAPh, int CwAAlk, int CwBTurb, int CwBPh, int CwBAlk,
        int CwTurb, int CwOc, int CwResCl, int FwTurb);

    internal static readonly PhaseIds[] Phases =
    {
        new(1,  996,  997,  998,  999, 1000, 1001, 1002, 1003, 1004, 1005),
        new(2, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 1015, 1016, 1017),
        new(3, 1020, 1021, 1022, 1023, 1024, 1025, 1026, 1027, 1028, 1029),
        new(4, 1032, 1033, 1034, 1035, 1036, 1037, 1038, 1039, 1040, 1041),
    };

    // ---------- DTOs (serialized camelCase) ----------
    public sealed record ClarifierSummary(string ReportDate, string? SampledAt, RwDto Rw, DoseDto Dose, JarDto Jar, List<PhaseDto> Phases);
    public sealed record RwDto(List<object[]> Turb, double? Tss, double? Temp, double? Ph, double? Alk, double? Oc);
    public sealed record DoseDto(string Coagulant, double?[] Phases, double?[] PreCl);
    public sealed record JarDto(string? Time, string Coagulant, double?[] Doses, double?[] Turb, double? RecMin, double? RecMax);
    public sealed record PhaseDto(int Phase, string[] Times, double?[] CwA, double?[] CwB, double?[] Cw,
        double?[] PhA, double?[] PhB, double?[] AlkA, double?[] AlkB, double?[] ResCl, double?[] Fw, double? Oc);

    public static async Task HandleGetAsync(HttpListenerContext hc)
    {
        try
        {
            var dateArg = hc.Request.QueryString["date"];
            if (!string.IsNullOrWhiteSpace(dateArg) &&
                !DateTime.TryParseExact(dateArg.Trim(), "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out _))
            {
                await WriteJsonAsync(hc, 400, new { ok = false, error = "date must be yyyy-MM-dd" }).ConfigureAwait(false);
                return;
            }

            var dbPath = Path.Combine(AppContext.BaseDirectory, "data.db");
            using var conn = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = dbPath,
                Mode = SqliteOpenMode.ReadOnly,
                Cache = SqliteCacheMode.Shared
            }.ToString());
            conn.Open();

            var summary = Build(conn, dateArg?.Trim());
            if (summary is null)
            {
                await WriteJsonAsync(hc, 404, new { ok = false, error = "no CW lab data" }).ConfigureAwait(false);
                return;
            }

            await WriteJsonAsync(hc, 200, new { ok = true, data = summary }).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await WriteJsonAsync(hc, 500, new { ok = false, error = ex.Message }).ConfigureAwait(false);
        }
    }

    /// <summary>Builds the card payload for one LAB day; null when that day has no CW turbidity.</summary>
    internal static ClarifierSummary? Build(SqliteConnection conn, string? date = null)
    {
        var day = string.IsNullOrWhiteSpace(date) ? LatestCwDate(conn) : date;
        if (day is null) return null;

        var v = LoadDay(conn, day);
        double? Real(int cfg, string time) => v.TryGetValue((cfg, time), out var x) ? x.Real : null;
        string? Text(int cfg, string time) => v.TryGetValue((cfg, time), out var x) ? x.Text : null;
        double? Latest(int cfg) => v.Where(kv => kv.Key.Cfg == cfg && kv.Value.Real.HasValue)
            .OrderBy(kv => kv.Key.Time, StringComparer.Ordinal).Select(kv => kv.Value.Real).LastOrDefault();
        double? Any(int cfg) => Latest(cfg);
        double?[] Series(int cfg) => CwTimes.Select(t => Real(cfg, t)).ToArray();

        if (Phases.All(p => Series(p.CwTurb).All(x => x is null))) return null;

        var sampledAt = CwTimes.LastOrDefault(t => Phases.Any(p => Real(p.CwTurb, t).HasValue));

        // RW
        var rwTurb = v.Where(kv => kv.Key.Cfg == RwTurb && kv.Value.Real.HasValue)
            .OrderBy(kv => kv.Key.Time, StringComparer.Ordinal)
            .Select(kv => new object[] { kv.Key.Time, kv.Value.Real!.Value })
            .ToList();
        var rw = new RwDto(rwTurb, Any(RwTss), Latest(RwTemp), Latest(RwPh), Latest(RwAlk), Latest(RwOc));

        // jar: PACl when the PACl jar has results, else alum
        var paclJar = JarPaclTurb.Any(c => Any(c).HasValue);
        var alumJar = JarAlumTurb.Any(c => Any(c).HasValue);
        var usePacl = paclJar || !alumJar;
        var coag = usePacl ? "PACl" : "Alum";
        var (recMin, recMax) = ParseRange(FirstText(v, usePacl ? RecPacl12 : RecAlum12) ?? FirstText(v, usePacl ? RecPacl34 : RecAlum34));
        var jar = new JarDto(
            ParseClock(FirstText(v, usePacl ? JarPaclTime : JarAlumTime), Any(usePacl ? JarPaclTime : JarAlumTime)),
            coag,
            (usePacl ? JarPaclDose : JarAlumDose).Select(Any).ToArray(),
            (usePacl ? JarPaclTurb : JarAlumTurb).Select(Any).ToArray(),
            recMin, recMax);

        // plant dose follows the jar coagulant; fall back to whichever was actually dosed
        var dosePacl = DosePacl.Select(Any).ToArray();
        var doseAlum = DoseAlum.Select(Any).ToArray();
        var useDosePacl = usePacl ? dosePacl.Any(x => x.HasValue) || !doseAlum.Any(x => x.HasValue)
                                  : !doseAlum.Any(x => x.HasValue) && dosePacl.Any(x => x.HasValue);
        var dose = new DoseDto(useDosePacl ? "PACl" : "Alum", useDosePacl ? dosePacl : doseAlum, DosePreCl.Select(Any).ToArray());

        var phases = Phases.Select(p => new PhaseDto(
            p.Phase, CwTimes,
            Series(p.CwATurb), Series(p.CwBTurb), Series(p.CwTurb),
            Series(p.CwAPh), Series(p.CwBPh), Series(p.CwAAlk), Series(p.CwBAlk),
            Series(p.CwResCl), Series(p.FwTurb), Latest(p.CwOc))).ToList();

        return new ClarifierSummary(ToThaiDate(day), sampledAt, rw, dose, jar, phases);
    }

    // ---------- helpers ----------
    private sealed record Cell(double? Real, string? Text);

    private static IEnumerable<int> AllIds() =>
        new[] { RwTurb, RwPh, RwAlk, RwOc, RwTemp, RwTss, JarAlumTime, JarPaclTime, RecPacl12, RecPacl34, RecAlum12, RecAlum34 }
            .Concat(DoseAlum).Concat(DosePacl).Concat(DosePreCl)
            .Concat(JarAlumDose).Concat(JarAlumTurb).Concat(JarPaclDose).Concat(JarPaclTurb)
            .Concat(Phases.SelectMany(p => new[] { p.CwATurb, p.CwAPh, p.CwAAlk, p.CwBTurb, p.CwBPh, p.CwBAlk, p.CwTurb, p.CwOc, p.CwResCl, p.FwTurb }));

    private static string? LatestCwDate(SqliteConnection conn)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = $@"
SELECT MAX(sample_date) FROM lab_import_daily
WHERE configparam_id IN ({string.Join(",", Phases.Select(p => p.CwTurb))})
  AND value_real IS NOT NULL";
        var r = cmd.ExecuteScalar();
        return r is null or DBNull ? null : Convert.ToString(r, CultureInfo.InvariantCulture);
    }

    private static Dictionary<(int Cfg, string Time), Cell> LoadDay(SqliteConnection conn, string day)
    {
        var map = new Dictionary<(int, string), Cell>();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = $@"
SELECT configparam_id, sample_time, value_real, value_text
FROM lab_import_daily
WHERE sample_date = $d
  AND configparam_id IN ({string.Join(",", AllIds().Distinct())})
ORDER BY id";
        cmd.Parameters.AddWithValue("$d", day);

        using var rd = cmd.ExecuteReader();
        while (rd.Read())
        {
            var real = rd.IsDBNull(2) ? (double?)null : rd.GetDouble(2);
            var text = rd.IsDBNull(3) ? null : rd.GetString(3).Trim();
            if (real is null && string.IsNullOrEmpty(text)) continue;
            map[(rd.GetInt32(0), rd.GetString(1))] = new Cell(real, text);   // later import wins
        }
        return map;
    }

    private static string? FirstText(Dictionary<(int Cfg, string Time), Cell> v, int cfg) =>
        v.Where(kv => kv.Key.Cfg == cfg && !string.IsNullOrWhiteSpace(kv.Value.Text))
            .Select(kv => kv.Value.Text).FirstOrDefault();

    /// <summary>"4 - 6" → (4, 6); "5" → (5, 5); "-" / blank → (null, null).</summary>
    internal static (double? Min, double? Max) ParseRange(string? text)
    {
        if (string.IsNullOrWhiteSpace(text)) return (null, null);
        var nums = Regex.Matches(text, @"\d+(?:\.\d+)?")
            .Select(m => double.Parse(m.Value, CultureInfo.InvariantCulture)).ToList();
        if (nums.Count == 0) return (null, null);
        return (nums.Min(), nums.Max());
    }

    /// <summary>Sheet times are typed "06.00" (text) or 6 (number) → "06:00".</summary>
    internal static string? ParseClock(string? text, double? real)
    {
        if (!string.IsNullOrWhiteSpace(text))
        {
            var m = Regex.Match(text, @"^\s*(\d{1,2})[.:](\d{2})\s*$");
            if (m.Success)
                return $"{int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture):00}:{m.Groups[2].Value}";
        }
        if (real is >= 0 and < 24)
        {
            var h = (int)Math.Floor(real.Value);
            var min = (int)Math.Round((real.Value - h) * 100);   // 6.30 typed as a number = 06:30
            if (min is >= 0 and < 60) return $"{h:00}:{min:00}";
        }
        return null;
    }

    /// <summary>"2026-10-14" → "14-10-2569" (Buddhist era, as on the LAB sheet).</summary>
    internal static string ToThaiDate(string isoDate) =>
        DateTime.TryParseExact(isoDate, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var d)
            ? $"{d:dd-MM}-{d.Year + 543}"
            : isoDate;

    private static async Task WriteJsonAsync(HttpListenerContext hc, int statusCode, object payload)
    {
        hc.Response.StatusCode = statusCode;
        hc.Response.ContentType = "application/json; charset=utf-8";
        hc.Response.Headers["Cache-Control"] = "no-store";

        var bytes = JsonSerializer.SerializeToUtf8Bytes(payload, new JsonSerializerOptions(JsonSerializerDefaults.Web));
        hc.Response.ContentLength64 = bytes.Length;
        await hc.Response.OutputStream.WriteAsync(bytes, 0, bytes.Length).ConfigureAwait(false);
        hc.Response.OutputStream.Close();
    }
}
