using System;
using System.Globalization;
using System.Threading;

namespace Uroboros
{
    /// <summary>
    /// The deploy machine may be set to the Thai Buddhist calendar (พ.ศ.) in Windows region settings.
    /// .NET then formats dates with the current culture as 2569-10-30 instead of 2026-10-30
    /// (e.g. DateTime.ToString("yyyy-MM-dd") without a culture, or $"{dt:yyyy-MM-dd}"),
    /// which breaks AquaDAT / LabVenture / SQLite date strings.
    ///
    /// Ensure() runs first thing in Main: it checks the calendar of the current culture and, when it is
    /// not Gregorian (ค.ศ.), switches the whole process to the same culture with the Gregorian calendar.
    /// Numbers, decimal separators and month/day names stay as the machine has them; only the calendar changes.
    /// Code that needs Thai dates on purpose (พ.ศ.) keeps using CultureInfo.GetCultureInfo("th-TH") explicitly,
    /// which is not affected.
    /// </summary>
    public static class CalendarGuard
    {
        public sealed record Result(string Culture, string CalendarBefore, string CalendarAfter, bool Changed, int YearSample);

        /// <summary>Last result of Ensure() (null before it ran) — for logs / admin pages.</summary>
        public static Result? Last { get; private set; }

        public static bool IsGregorian(CultureInfo c) => c.DateTimeFormat.Calendar is GregorianCalendar;

        /// <summary>Same culture with the Gregorian calendar; falls back to InvariantCulture if the culture has no Gregorian option.</summary>
        public static CultureInfo WithGregorian(CultureInfo source)
        {
            if (IsGregorian(source)) return source;
            var c = (CultureInfo)source.Clone();
            foreach (var cal in c.OptionalCalendars)
            {
                if (cal is GregorianCalendar g)
                {
                    c.DateTimeFormat.Calendar = g;
                    return c;
                }
            }
            return CultureInfo.InvariantCulture;
        }

        /// <summary>Check the process culture and force the Gregorian calendar (ค.ศ.) if needed. Safe to call more than once.</summary>
        public static Result Ensure(Action<string>? log = null)
        {
            var cur = CultureInfo.CurrentCulture;
            var before = cur.DateTimeFormat.Calendar.GetType().Name;
            var changed = false;

            if (!IsGregorian(cur))
            {
                var fixedCulture = WithGregorian(cur);
                CultureInfo.DefaultThreadCurrentCulture = fixedCulture;
                CultureInfo.CurrentCulture = fixedCulture;
                changed = true;
            }

            var ui = CultureInfo.CurrentUICulture;
            if (!IsGregorian(ui))
            {
                var fixedUi = WithGregorian(ui);
                CultureInfo.DefaultThreadCurrentUICulture = fixedUi;
                CultureInfo.CurrentUICulture = fixedUi;
                changed = true;
            }

            var after = CultureInfo.CurrentCulture.DateTimeFormat.Calendar.GetType().Name;
            // Year as the current culture would print it — must be the Gregorian year now
            var sample = int.Parse(DateTime.UtcNow.ToString("yyyy"), CultureInfo.InvariantCulture);
            var r = new Result(CultureInfo.CurrentCulture.Name, before, after, changed, sample);
            Last = r;

            if (changed)
                log?.Invoke($"[CALENDAR] machine culture {r.Culture} used {before} (พ.ศ.) → switched process to {after} (ค.ศ.), year now prints as {sample}");
            else
                log?.Invoke($"[CALENDAR] culture {r.Culture} calendar {after} (ค.ศ.) — OK, year {sample}");

            if (sample != DateTime.UtcNow.Year)
                log?.Invoke($"[CALENDAR] WARNING: year still prints as {sample}, expected {DateTime.UtcNow.Year} — use CultureInfo.InvariantCulture for date strings");

            return r;
        }
    }
}
