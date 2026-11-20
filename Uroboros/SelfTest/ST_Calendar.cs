using System.Globalization;

namespace Uroboros.SelfTest;

/// <summary>Runtime check: the running process formats dates in ค.ศ. even if the machine is set to พ.ศ. (see <see cref="CalendarGuard"/>).</summary>
internal static class ST_Calendar
{
    public static IEnumerable<SelfTestCase> Run()
    {
        yield return SelfTestRunner.Run("Calendar | process culture uses Gregorian (ค.ศ.)", () =>
        {
            SelfTestRunner.AssertEqual(true, CalendarGuard.IsGregorian(CultureInfo.CurrentCulture),
                $"culture={CultureInfo.CurrentCulture.Name} calendar={CultureInfo.CurrentCulture.Calendar.GetType().Name}");
        });

        yield return SelfTestRunner.Run("Calendar | ToString(\"yyyy\") prints the CE year", () =>
        {
            var now = DateTime.UtcNow;
            SelfTestRunner.AssertEqual(now.Year.ToString(CultureInfo.InvariantCulture), now.ToString("yyyy"),
                $"guard={CalendarGuard.Last}");
        });
    }
}
