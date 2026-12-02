using System.Globalization;
using Uroboros;
using Xunit;
using PendingRow = Uroboros.AquadatFastCli.AQtable.PendingRow;

// Item 5: strings that leave Uroboros (to LabVenture / AquaDAT) stay ISO + "." decimal even if the
// machine culture is th-TH with the Buddhist calendar (พ.ศ.) or uses "," as decimal separator.
public class CultureInvariantOutputTests
{
    private static T Under<T>(string culture, Func<T> f)
    {
        var (c, u) = (CultureInfo.CurrentCulture, CultureInfo.CurrentUICulture);
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.CurrentUICulture = new CultureInfo(culture); // th-TH default = Buddhist
            return f();
        }
        finally { CultureInfo.CurrentCulture = c; CultureInfo.CurrentUICulture = u; }
    }

    [Fact]
    public void AlarmReason_SampleTime_IsGregorian_UnderThaiCalendar()
    {
        var s = Under("th-TH", () => AlarmEvaluator.SampleReason(new DateTime(2026, 12, 2, 8, 5, 0)));
        Assert.Equal("sample 2026-12-02 08:05", s);
    }

    [Fact]
    public void PendingWrite_Number_UsesDot_AndConfigParamId_SlotTime()
    {
        var row = new PendingRow { ConfigId = 1234, TransType = "OP", Ts = "2026-12-02 08:00:00", Value = 1234.5 };
        var part = Under("de-DE", () => AquadatFastCli.AQtable.PendingInputPart(row));
        Assert.Equal("{date:\"2026-12-02\",configparam_id:1234,time:\"08:00\",value:\"1234.5\",trans_type:\"OP\",flag_value:\"0\"}", part);
        Assert.Contains("value:\"1234.5\"", Under("th-TH", () => AquadatFastCli.AQtable.PendingInputPart(row)));
    }

    [Fact]
    public void PendingWrite_Text_IsEscaped()
    {
        var row = new PendingRow { ConfigId = 7, TransType = "OP", Ts = "2026-12-02 10:00", ValueText = "ขุ่น \"มาก\" \\ x" };
        var part = AquadatFastCli.AQtable.PendingInputPart(row);
        var lit = part.Split("value:")[1].Split(",trans_type")[0];
        Assert.Equal("ขุ่น \"มาก\" \\ x", System.Text.Json.JsonSerializer.Deserialize<string>(lit));
        Assert.Contains("value:null", AquadatFastCli.AQtable.PendingInputPart(new PendingRow { ConfigId = 7, TransType = "OP", Ts = "2026-12-02 10:00" }));
    }
}
