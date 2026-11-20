using System;
using System.Globalization;
using Uroboros;
using Xunit;

// Ensure() changes process-wide culture defaults → run alone, restore afterwards
[Collection("CultureSensitive")]
public sealed class CalendarGuardTests
{
    private static readonly DateTime Sample = new(2026, 10, 30, 13, 45, 0);

    [Fact]
    public void ThTH_Default_Calendar_Is_Buddhist()
    {
        var th = CultureInfo.GetCultureInfo("th-TH");
        Assert.False(CalendarGuard.IsGregorian(th));
        Assert.Equal("2569-10-30", Sample.ToString("yyyy-MM-dd", th));
    }

    [Fact]
    public void WithGregorian_ThTH_Prints_CE_Year_And_Keeps_Culture()
    {
        var th = CultureInfo.GetCultureInfo("th-TH");
        var fixedTh = CalendarGuard.WithGregorian(th);
        Assert.True(CalendarGuard.IsGregorian(fixedTh));
        Assert.Equal("th-TH", fixedTh.Name);
        Assert.Equal("2026-10-30", Sample.ToString("yyyy-MM-dd", fixedTh));
        Assert.Equal(th.NumberFormat.NumberDecimalSeparator, fixedTh.NumberFormat.NumberDecimalSeparator);
    }

    [Fact]
    public void WithGregorian_Gregorian_Culture_Is_Unchanged()
    {
        var en = CultureInfo.GetCultureInfo("en-US");
        Assert.Same(en, CalendarGuard.WithGregorian(en));
    }

    [Fact]
    public void Ensure_On_Buddhist_Machine_Switches_Process_To_CE()
    {
        var oldCur = CultureInfo.CurrentCulture; var oldUi = CultureInfo.CurrentUICulture;
        var oldDef = CultureInfo.DefaultThreadCurrentCulture; var oldDefUi = CultureInfo.DefaultThreadCurrentUICulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo("th-TH");   // like a Windows machine set to พ.ศ.
            CultureInfo.CurrentUICulture = new CultureInfo("th-TH");
            string? logged = null;

            var r = CalendarGuard.Ensure(m => logged ??= m);

            Assert.True(r.Changed);
            Assert.Equal("ThaiBuddhistCalendar", r.CalendarBefore);
            Assert.Equal("GregorianCalendar", r.CalendarAfter);
            Assert.Equal(DateTime.UtcNow.Year, r.YearSample);
            Assert.Equal("2026-10-30", Sample.ToString("yyyy-MM-dd"));
            Assert.Equal("2026-10-30", $"{Sample:yyyy-MM-dd}");
            Assert.True(CalendarGuard.IsGregorian(CultureInfo.DefaultThreadCurrentCulture!));
            Assert.Contains("switched", logged);
            // Code that wants พ.ศ. on purpose still gets it
            Assert.Equal("2569", Sample.ToString("yyyy", CultureInfo.GetCultureInfo("th-TH")));
        }
        finally
        {
            CultureInfo.CurrentCulture = oldCur; CultureInfo.CurrentUICulture = oldUi;
            CultureInfo.DefaultThreadCurrentCulture = oldDef; CultureInfo.DefaultThreadCurrentUICulture = oldDefUi;
        }
    }

    [Fact]
    public void Ensure_On_CE_Machine_Changes_Nothing()
    {
        var oldCur = CultureInfo.CurrentCulture; var oldUi = CultureInfo.CurrentUICulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo("en-US");
            CultureInfo.CurrentUICulture = new CultureInfo("en-US");
            var r = CalendarGuard.Ensure();
            Assert.False(r.Changed);
            Assert.Equal("en-US", CultureInfo.CurrentCulture.Name);
        }
        finally { CultureInfo.CurrentCulture = oldCur; CultureInfo.CurrentUICulture = oldUi; }
    }
}
